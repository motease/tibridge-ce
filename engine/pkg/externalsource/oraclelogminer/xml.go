// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0 (the "License").

package oraclelogminer

import (
	"fmt"
	"strings"
)

func isXMLType(typ string) bool {
	typ = strings.ToUpper(strings.TrimSpace(typ))
	return typ == "XMLTYPE" || typ == "SYS.XMLTYPE"
}

// XML DOC BEGIN supplies the scalar before image; XML DOC WRITE contains
// potentially huge payloads which the contents query deliberately never fetches.
// XML-only changes must reach the same commit/readback path as ordinary LOBs.
func (a *assembler) xmlOperation(r minedRow) error {
	table := strings.ToUpper(r.Owner + "." + strings.TrimSpace(r.Table))
	if _, tracked := a.tracked[table]; !tracked {
		// Dictionaryless continuation records may omit both object and row.
		// Only the current document of this exact transaction can name them.
		if a.nodict != nil && r.DataObj == 0 && strings.TrimSpace(r.Table) == "" && r.Op != opXMLBegin && a.open[r.XID] != nil && a.open[r.XID].xml != "" {
			table = a.open[r.XID].xml
			r.Owner, r.Table, _ = strings.Cut(table, ".")
		} else {
			if a.nodict != nil && r.DataObj == 0 && strings.TrimSpace(r.Table) == "" {
				for _, lt := range a.lobs {
					if lt.mode != lobSkip && len(lt.xmlColumns) > 0 {
						return errUndecodable(fmt.Sprintf("XML operation %d has no proven table or document identity at SCN %d", r.Op, r.SCN))
					}
				}
			}
			return nil
		}
	}
	lt := a.lobs[table]
	if lt == nil {
		return errUndecodable(fmt.Sprintf("XML operation on %s without LOB metadata at SCN %d", table, r.SCN))
	}
	if lt.mode == lobSkip || !lt.hasXML || r.Rollback {
		return nil // A committed row read sees the result of partial rollback.
	}
	t := a.txn(r.XID, r.SCN)
	if r.Op == opXMLBegin {
		if t.xml != "" {
			return errUndecodable(fmt.Sprintf("XML document on %s interrupted at SCN %d", t.xml, r.SCN))
		}
		var err error
		if a.nodict != nil {
			err = a.lobOperation(r)
		} else {
			err = a.change(r)
		}
		if err != nil {
			return err
		}
		t.xml = table
		if t.xmlStart == 0 {
			t.xmlStart = r.SCN
		}
		return nil
	}
	if t.xml != table {
		// Missing BEGIN cannot authorize a checkpoint. Re-mine from the
		// transaction start, exactly as for a missing LOB locator.
		return a.undecoded(r, table)
	}
	if a.nodict != nil {
		if err := a.lobOperation(r); err != nil {
			return err
		}
	}
	if r.Op == opXMLEnd {
		t.xml = ""
	}
	return nil
}

// Oracle can put an alias before SET or WHERE in the SQL_REDO of XML changes.
// Only the declared alias can qualify columns.
func (p *redoParser) tableAlias(clause string) error {
	if p.keywords(clause) {
		return nil
	}
	p.space()
	if p.peek() == '"' {
		var err error
		p.alias, err = p.identifier()
		if err != nil {
			return err
		}
	} else {
		start := p.pos
		for !p.eof() && isWordByte(p.peek()) {
			p.pos++
		}
		p.alias = p.s[start:p.pos]
	}
	if p.alias == "" || !p.keywords(clause) {
		return p.errorf("expected %s or table alias followed by %s", clause, clause)
	}
	return nil
}

func (p *redoParser) columnIdentifier() (string, error) {
	if p.alias != "" {
		start := p.pos
		p.space()
		alias := ""
		if p.peek() == '"' {
			alias, _ = p.identifier()
		} else {
			i := p.pos
			for !p.eof() && isWordByte(p.peek()) {
				p.pos++
			}
			alias = p.s[i:p.pos]
		}
		p.space()
		if p.peek() == '.' {
			if alias != p.alias {
				return "", p.errorf("unexpected column qualifier")
			}
			p.pos++
		} else {
			p.pos = start
		}
	}
	return p.identifier()
}

// Consume the documented XMLType(:1) or XMLType('...') form without retaining
// or interpreting the XML body. Its value is never used as a redo row image.
func (p *redoParser) xmlValue() (string, bool, error) {
	if err := p.expect('('); err != nil {
		return "", false, err
	}
	p.space()
	switch p.peek() {
	case ':':
		p.pos++
		start := p.pos
		for !p.eof() && p.peek() >= '0' && p.peek() <= '9' {
			p.pos++
		}
		if start == p.pos {
			return "", false, p.errorf("expected XML bind index")
		}
	case '\'':
		p.pos++
		for {
			if p.eof() {
				return "", false, p.errorf("unterminated XML literal")
			}
			c := p.peek()
			p.pos++
			if c != '\'' {
				continue
			}
			if p.peek() == '\'' {
				p.pos++
				continue
			}
			break
		}
	default:
		return "", false, p.errorf("unsupported XML value")
	}
	if err := p.expect(')'); err != nil {
		return "", false, err
	}
	return "", false, errLOBValue
}
