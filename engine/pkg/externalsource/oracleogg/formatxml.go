// Copyright 2026 TenSafe, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package oracleogg

import (
	"encoding/xml"
	"fmt"
	"strings"
)

// Operation is a GoldenGate row operation.
type Operation string

// Operations emitted by FORMATXML.
const (
	OpInsert Operation = "insert"
	OpUpdate Operation = "update"
	OpDelete Operation = "delete"
)

// Column is one column value of a row image.
type Column struct {
	Name  string
	Value string
	Null  bool
	Key   bool
}

// Mutation is one row change. Updates carry a before image only when the
// Extract emits it (GETUPDATEBEFORES).
type Mutation struct {
	SourceTable string
	Operation   Operation
	Before      []Column
	After       []Column
}

// Transaction is one committed source transaction.
type Transaction struct {
	// Timestamp is the GoldenGate commit timestamp.
	Timestamp string
	// CommitSCN and TransactionID come from the optional TMSCSN and TMSTXID
	// tokens of a primary Extract.
	CommitSCN     string
	TransactionID string
	Mutations     []Mutation
}

const rootElement = "OracleGoldenGateFormatXML"

type rawUpdate struct {
	Table   string      `xml:"table,attr"`
	Type    string      `xml:"type,attr"`
	Image   string      `xml:"image,attr"`
	Columns []rawColumn `xml:"columns>column"`
	Tokens  []rawToken  `xml:"tokens>token"`
}

type rawToken struct {
	Name  string `xml:"name,attr"`
	Value string `xml:",chardata"`
}

type rawColumn struct {
	Name   string `xml:"name,attr"`
	Key    string `xml:"key,attr"`
	Status string `xml:"status,attr"`
	Value  string `xml:",chardata"`
}

func decodeUpdate(element []byte) (rawUpdate, error) {
	var u rawUpdate
	if err := xml.Unmarshal(element, &u); err != nil {
		return rawUpdate{}, fmt.Errorf("decode dbupdate: %w", err)
	}
	return u, nil
}

// buildTransaction validates the dbupdate elements of one transaction: an
// update before image must be followed by its after image, and identity
// tokens must be present on every image of a tokenized transaction and agree.
func buildTransaction(timestamp string, updates []rawUpdate) (Transaction, error) {
	tx := Transaction{Timestamp: strings.TrimSpace(timestamp)}
	tokenized := false
	for i := 0; i < len(updates); i++ {
		current := updates[i]
		scn, xid, err := identityTokens(current.Tokens)
		if err != nil {
			return Transaction{}, err
		}
		table, err := canonicalTable(current.Table)
		if err != nil {
			return Transaction{}, err
		}
		columns, err := normalizeColumns(current.Columns)
		if err != nil {
			return Transaction{}, fmt.Errorf("%s: %w", table, err)
		}
		switch op := Operation(strings.ToLower(strings.TrimSpace(current.Type))); op {
		case OpInsert:
			tx.Mutations = append(tx.Mutations, Mutation{SourceTable: table, Operation: OpInsert, After: columns})
		case OpDelete:
			tx.Mutations = append(tx.Mutations, Mutation{SourceTable: table, Operation: OpDelete, Before: columns})
		case OpUpdate:
			if !strings.EqualFold(strings.TrimSpace(current.Image), "before") {
				tx.Mutations = append(tx.Mutations, Mutation{SourceTable: table, Operation: OpUpdate, After: columns})
				break
			}
			if i+1 >= len(updates) {
				return Transaction{}, fmt.Errorf("%s: update before image has no after image", table)
			}
			next := updates[i+1]
			nextTable, err := canonicalTable(next.Table)
			if err != nil || nextTable != table || !strings.EqualFold(strings.TrimSpace(next.Type), string(OpUpdate)) ||
				strings.TrimSpace(next.Image) != "" {
				return Transaction{}, fmt.Errorf("%s: update before image is not followed by its after image", table)
			}
			nextSCN, nextXID, err := identityTokens(next.Tokens)
			if err != nil || (scn != "" && nextSCN != "" && scn != nextSCN) || (xid != "" && nextXID != "" && xid != nextXID) {
				return Transaction{}, fmt.Errorf("%s: update images have invalid or conflicting identity tokens", table)
			}
			if nextSCN != "" {
				scn = nextSCN
			}
			if nextXID != "" {
				xid = nextXID
			}
			after, err := normalizeColumns(next.Columns)
			if err != nil {
				return Transaction{}, fmt.Errorf("%s: %w", table, err)
			}
			tx.Mutations = append(tx.Mutations, Mutation{SourceTable: table, Operation: OpUpdate, Before: columns, After: after})
			i++
		default:
			return Transaction{}, fmt.Errorf("%s: unsupported GoldenGate operation %q", table, current.Type)
		}
		if scn != "" {
			tokenized = true
			if tx.CommitSCN != "" && tx.CommitSCN != scn {
				return Transaction{}, fmt.Errorf("transaction has conflicting TMSCSN tokens")
			}
			tx.CommitSCN = scn
		}
		if xid != "" {
			if tx.TransactionID != "" && tx.TransactionID != xid {
				return Transaction{}, fmt.Errorf("transaction has conflicting TMSTXID tokens")
			}
			tx.TransactionID = xid
		}
	}
	if len(tx.Mutations) == 0 {
		return Transaction{}, fmt.Errorf("transaction contains no row changes")
	}
	if tokenized {
		for _, u := range updates {
			if strings.EqualFold(strings.TrimSpace(u.Image), "before") {
				continue
			}
			scn, xid, err := identityTokens(u.Tokens)
			if err != nil || scn != tx.CommitSCN || xid != tx.TransactionID {
				return Transaction{}, fmt.Errorf("transaction has missing or conflicting identity tokens")
			}
		}
	}
	return tx, nil
}

func identityTokens(tokens []rawToken) (scn, xid string, err error) {
	for _, t := range tokens {
		switch name := strings.TrimSpace(t.Name); {
		case strings.EqualFold(name, "TMSCSN"):
			if scn != "" {
				return "", "", fmt.Errorf("row change has duplicate TMSCSN tokens")
			}
			if scn = strings.TrimSpace(t.Value); scn == "" {
				return "", "", fmt.Errorf("row change has an empty TMSCSN token")
			}
		case strings.EqualFold(name, "TMSTXID"):
			if xid != "" {
				return "", "", fmt.Errorf("row change has duplicate TMSTXID tokens")
			}
			if xid = strings.TrimSpace(t.Value); xid == "" || len(xid) > 128 || strings.ContainsAny(xid, " \t\r\n") {
				return "", "", fmt.Errorf("row change has an invalid TMSTXID token")
			}
		}
	}
	if xid != "" && scn == "" {
		return "", "", fmt.Errorf("row change has TMSTXID without TMSCSN")
	}
	return scn, xid, nil
}

func canonicalTable(value string) (string, error) {
	parts := strings.Split(strings.TrimSpace(value), ".")
	if len(parts) != 2 && len(parts) != 3 {
		return "", fmt.Errorf("source table %q must be SCHEMA.TABLE or CATALOG.SCHEMA.TABLE", value)
	}
	for _, p := range parts {
		if strings.TrimSpace(p) == "" {
			return "", fmt.Errorf("source table %q contains an empty identifier", value)
		}
	}
	return strings.ToUpper(strings.Join(parts, ".")), nil
}

func normalizeColumns(raw []rawColumn) ([]Column, error) {
	if len(raw) == 0 {
		return nil, fmt.Errorf("row image contains no columns")
	}
	columns := make([]Column, 0, len(raw))
	seen := make(map[string]struct{}, len(raw))
	for _, c := range raw {
		name := strings.ToUpper(strings.TrimSpace(c.Name))
		if name == "" {
			return nil, fmt.Errorf("row image contains an unnamed column")
		}
		if _, ok := seen[name]; ok {
			return nil, fmt.Errorf("row image contains duplicate column %s", name)
		}
		seen[name] = struct{}{}
		status := strings.ToLower(strings.TrimSpace(c.Status))
		if status != "" && status != "null" {
			return nil, fmt.Errorf("column %s has unsupported status %q", name, c.Status)
		}
		columns = append(columns, Column{
			Name:  name,
			Value: c.Value,
			Null:  status == "null",
			Key:   strings.EqualFold(strings.TrimSpace(c.Key), "true"),
		})
	}
	return columns, nil
}
