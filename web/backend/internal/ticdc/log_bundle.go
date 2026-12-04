// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"archive/zip"
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"
)

// LogBundleOptions bound a task log download. Zero values include everything.
type LogBundleOptions struct {
	// MaxBytes bounds the log bytes taken, newest first.
	MaxBytes int64
	// Since drops log records (and rotated files) older than it.
	Since time.Time
}

// Task files that hold no credentials and help diagnosis. Passwords live in
// *.pwd files, which are never read here.
var logBundleSupportFiles = map[string]bool{
	"tables.json": true, "views.json": true, "table-objects.json": true, "view-objects.json": true,
	"table-object-retries.json": true, "view-object-retries.json": true,
	"table-write-counters.json": true, "view-write-counters.json": true,
	"preflight.json": true, "view-key-check.json": true,
}

// ticdc --log-file names its rotated files like lumberjack does:
// table-2026-10-13T07-02-00.000.log, optionally gzip-compressed.
var logBundleLogFile = regexp.MustCompile(`^[A-Za-z0-9_.-]+\.log(\.gz)?$`)

var logRecordTimestamp = regexp.MustCompile(`^\[(\d{4}/\d\d/\d\d \d\d:\d\d:\d\d\.\d{3} [+-]\d\d:\d\d)\]`)

type logBundleFile struct {
	name     string
	size     int64
	modified time.Time
}

// WriteLogBundle streams a zip of the task's logs, rotated logs, object
// state, mapping files, redacted task configuration and engine versions.
// Every text entry passes through RedactPublicText with the task secrets.
func (c *Controller) WriteLogBundle(ctx context.Context, id string, w io.Writer, options LogBundleOptions) error {
	t, ok := c.store.get(id)
	if !ok {
		return os.ErrNotExist
	}
	secrets := taskSecrets(c.store, id)
	dir := c.store.path(id, "")
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	var logs, support []logBundleFile
	for _, entry := range entries {
		if !entry.Type().IsRegular() {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			continue
		}
		file := logBundleFile{name: entry.Name(), size: info.Size(), modified: info.ModTime()}
		switch {
		case strings.HasSuffix(file.name, ".pwd"):
		case logBundleLogFile.MatchString(file.name):
			logs = append(logs, file)
		case logBundleSupportFiles[file.name] || strings.HasSuffix(file.name, "-resources.json"):
			support = append(support, file)
		}
	}
	// Rejected rows are durable task data, exported as streamed log records.
	rowRoot := filepath.Join(dir, "row-errors")
	rowDirs, _ := os.ReadDir(rowRoot)
	for _, child := range rowDirs {
		if !child.IsDir() {
			continue
		}
		entries, _ := os.ReadDir(filepath.Join(rowRoot, child.Name()))
		for _, entry := range entries {
			name := entry.Name()
			if name != "rows.jsonl" && name != "summary.json" && !(strings.HasPrefix(name, "rows-") && strings.HasSuffix(name, ".jsonl")) {
				continue
			}
			rel := filepath.Join("row-errors", child.Name(), name)
			info, err := os.Lstat(filepath.Join(dir, rel))
			if err != nil || !info.Mode().IsRegular() {
				continue
			}
			logs = append(logs, logBundleFile{name: rel, size: info.Size(), modified: info.ModTime()})
		}
	}
	// Newest first, so a size bound keeps the latest records.
	sort.Slice(logs, func(i, j int) bool { return logs[i].modified.After(logs[j].modified) })
	archive := zip.NewWriter(w)
	prefix := "ticdc-task-" + id + "/"
	var manifest strings.Builder
	fmt.Fprintf(&manifest, "task: %s\nengine: %s\nstate: %s\ngenerated_at: %s\n", id, t.Engine, t.State, time.Now().Format(time.RFC3339))
	if options.MaxBytes > 0 {
		fmt.Fprintf(&manifest, "max_bytes: %d (newest logs first)\n", options.MaxBytes)
	}
	if !options.Since.IsZero() {
		fmt.Fprintf(&manifest, "since: %s\n", options.Since.Format(time.RFC3339))
	}
	manifest.WriteString("\nfiles:\n")
	remaining := options.MaxBytes
	for _, file := range logs {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !options.Since.IsZero() && file.modified.Before(options.Since) {
			fmt.Fprintf(&manifest, "  skipped %s (older than since)\n", file.name)
			continue
		}
		limit := int64(0)
		if options.MaxBytes > 0 {
			if remaining <= 0 {
				fmt.Fprintf(&manifest, "  skipped %s (size limit)\n", file.name)
				continue
			}
			limit = remaining
		}
		name := filepath.ToSlash(strings.TrimSuffix(file.name, ".gz"))
		writer, err := archive.CreateHeader(&zip.FileHeader{Name: prefix + "logs/" + name, Method: zip.Deflate, Modified: file.modified})
		if err != nil {
			return err
		}
		read, truncated, err := copyRedactedLog(filepath.Join(dir, file.name), writer, limit, options.Since, secrets)
		if err != nil {
			fmt.Fprintf(&manifest, "  logs/%s: read failed: %s\n", name, RedactPublicText(err.Error(), secrets...))
			continue
		}
		remaining -= read
		note := ""
		if truncated {
			note = " (newest part only)"
		}
		fmt.Fprintf(&manifest, "  logs/%s%s\n", name, note)
	}
	for _, file := range support {
		data, err := os.ReadFile(filepath.Join(dir, file.name))
		if err != nil {
			continue
		}
		if err := writeBundleText(archive, prefix+"state/"+file.name, file.modified, RedactPublicText(string(data), secrets...)); err != nil {
			return err
		}
		fmt.Fprintf(&manifest, "  state/%s\n", file.name)
	}
	t.Source.Password, t.Target.Password = "", ""
	config, _ := json.MarshalIndent(t, "", "  ")
	if err := writeBundleText(archive, prefix+"task.json", time.Now(), RedactPublicText(string(config), secrets...)); err != nil {
		return err
	}
	manifest.WriteString("  task.json (passwords removed)\n")
	if err := writeBundleText(archive, prefix+"version.txt", time.Now(), RedactPublicText(c.engineVersions(ctx), secrets...)); err != nil {
		return err
	}
	manifest.WriteString("  version.txt\n")
	if err := writeBundleText(archive, prefix+"MANIFEST.txt", time.Now(), manifest.String()); err != nil {
		return err
	}
	return archive.Close()
}

func writeBundleText(archive *zip.Writer, name string, modified time.Time, text string) error {
	writer, err := archive.CreateHeader(&zip.FileHeader{Name: name, Method: zip.Deflate, Modified: modified})
	if err != nil {
		return err
	}
	_, err = io.WriteString(writer, text)
	return err
}

// copyRedactedLog copies a log, or its last limit bytes, record by record,
// dropping records before since. It returns the source bytes it read.
func copyRedactedLog(path string, w io.Writer, limit int64, since time.Time, secrets []string) (int64, bool, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, false, err
	}
	defer f.Close()
	var source io.Reader = f
	truncated := false
	if strings.HasSuffix(path, ".gz") {
		gz, err := gzip.NewReader(f)
		if err != nil {
			return 0, false, err
		}
		defer gz.Close()
		// A compressed file cannot be read from its end; take its head.
		source = gz
		if limit > 0 {
			source = io.LimitReader(gz, limit)
		}
	} else if limit > 0 {
		if info, err := f.Stat(); err == nil && info.Size() > limit {
			if _, err := f.Seek(-limit, io.SeekEnd); err != nil {
				return 0, false, err
			}
			truncated = true
		}
		source = io.LimitReader(f, limit)
	}
	reader := bufio.NewReaderSize(source, 64<<10)
	var read int64
	if truncated {
		// Start at a complete record.
		skipped, _ := reader.ReadString('\n')
		read += int64(len(skipped))
	}
	keep := since.IsZero()
	for {
		line, err := reader.ReadString('\n')
		read += int64(len(line))
		if line != "" {
			if !since.IsZero() {
				// Continuation lines follow the decision of their record.
				if match := logRecordTimestamp.FindStringSubmatch(line); len(match) == 2 {
					if at, parseErr := time.Parse("2006/01/02 15:04:05.000 -07:00", match[1]); parseErr == nil {
						keep = !at.Before(since)
					}
				}
			}
			if keep {
				if _, writeErr := io.WriteString(w, RedactPublicText(line, secrets...)); writeErr != nil {
					return read, truncated, writeErr
				}
			}
		}
		if err == io.EOF {
			return read, truncated, nil
		}
		if err != nil {
			return read, truncated, err
		}
	}
}

// engineVersions returns the "version" output of the sync programs.
func (c *Controller) engineVersions(ctx context.Context) string {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	var b strings.Builder
	programs := []string{c.runner.cdc}
	if source, err := sourceExecutable(c.runner.cdc); err == nil && source != c.runner.cdc {
		programs = append(programs, source)
	}
	for _, program := range programs {
		output, err := exec.CommandContext(ctx, program, "version").CombinedOutput()
		fmt.Fprintf(&b, "$ %s version\n", filepath.Base(program))
		if err != nil {
			fmt.Fprintf(&b, "(failed: %s)\n", err)
		}
		b.Write(output)
		b.WriteString("\n")
	}
	return b.String()
}
