// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"bufio"
	"io"
	"maps"
	"os"
	"regexp"
	"strconv"
)

// These are repair write attempts, independent of ordinary CDC log counters.
type SCNWriteCounters struct {
	Written int64            `json:"written"`
	Deleted int64            `json:"deleted"`
	Objects map[string]int64 `json:"objects,omitempty"`
}

func cloneSCNWriteCounters(value *SCNWriteCounters) *SCNWriteCounters {
	if value == nil {
		return nil
	}
	copy := *value
	copy.Objects = maps.Clone(value.Objects)
	return &copy
}

func (c *SCNWriteCounters) add(value SCNWriteCounters) {
	c.Written += value.Written
	c.Deleted += value.Deleted
	if c.Objects == nil {
		c.Objects = map[string]int64{}
	}
	for object, rows := range value.Objects {
		c.Objects[object] += rows
	}
}

var scnProgressCounters = regexp.MustCompile(`^oracle-diff: progress phase=(\S+) .* written=([0-9]+) deleted=([0-9]+)$`)
var scnObjectCounters = regexp.MustCompile(`^(.+?) -> .+: REPAIRED .*: wrote ([0-9]+) rows, deleted [0-9]+ rows`)

// Progress counters are cumulative within a library pass. Count a finished
// pass once, retaining partial writes when a worker exits before finishing.
func readSCNWriteCounters(reader io.Reader) SCNWriteCounters {
	var total, pending SCNWriteCounters
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 4096), 1<<20)
	for scanner.Scan() {
		line := scanner.Text()
		if match := scnProgressCounters.FindStringSubmatch(line); match != nil {
			written, _ := strconv.ParseInt(match[2], 10, 64)
			deleted, _ := strconv.ParseInt(match[3], 10, 64)
			if written < pending.Written || deleted < pending.Deleted {
				total.add(pending)
			}
			pending = SCNWriteCounters{Written: written, Deleted: deleted}
			if match[1] == "finished" {
				total.add(pending)
				pending = SCNWriteCounters{}
			}
		}
		if match := scnObjectCounters.FindStringSubmatch(line); match != nil {
			rows, _ := strconv.ParseInt(match[2], 10, 64)
			total.add(SCNWriteCounters{Objects: map[string]int64{match[1]: rows}})
		}
	}
	total.add(pending)
	return total
}

func (r *runner) scnWriteCounters(t Task) *SCNWriteCounters {
	if t.SCNSync != nil && t.SCNSync.Counters != nil {
		return cloneSCNWriteCounters(t.SCNSync.Counters)
	}
	result := &SCNWriteCounters{}
	// Migrate the first Web release, which recorded receipts and repair logs
	// but not counters. New task scopes start at zero, even if old logs remain.
	if t.SCNSync == nil || t.SCNSync.LastSuccessAt == "" {
		return result
	}
	for _, kind := range kinds(t) {
		if file, err := os.Open(r.store.path(t.ID, "scn-"+kind+".log")); err == nil {
			result.add(readSCNWriteCounters(file))
			file.Close()
		}
	}
	return result
}
