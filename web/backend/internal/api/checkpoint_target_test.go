// Copyright 2026 TenSafe, Inc.

package api

import (
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Task creation uses a real MySQL connector to check the target checkpoint
// table. Give each API test its own loopback endpoint instead of relying on an
// installed TiDB instance or replacing the process-wide mysql driver.
func checkpointTestTarget(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var probed atomic.Bool
	var workers sync.WaitGroup
	t.Cleanup(func() {
		listener.Close()
		workers.Wait()
		if !probed.Load() {
			t.Error("no checkpoint table probe reached the test target")
		}
	})
	workers.Add(1)
	go func() {
		defer workers.Done()
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			workers.Add(1)
			go func() {
				defer workers.Done()
				defer conn.Close()
				_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
				serveCheckpointTestTarget(conn, &probed)
			}()
		}
	}()
	return listener.Addr().String()
}

func serveCheckpointTestTarget(conn net.Conn, probed *atomic.Bool) {
	// MySQL 4.1 packet framing. The login response is discarded.
	send := func(seq byte, data string) bool {
		_, err := io.WriteString(conn, string([]byte{byte(len(data)), 0, 0, seq})+data)
		return err == nil
	}
	read := func() []byte {
		var header [4]byte
		if _, err := io.ReadFull(conn, header[:]); err != nil || header[2] != 0 {
			return nil
		}
		body := make([]byte, int(header[0])+int(header[1])<<8)
		if _, err := io.ReadFull(conn, body); err != nil {
			return nil
		}
		return body
	}
	const greeting = "\x0a5.7.25-TiDB-test\x00\x01\x00\x00\x0012345678\x00" +
		"\x01\x82\x21\x02\x00\x08\x00\x15" + // protocol 4.1, secure connection, plugin auth
		"\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00" +
		"abcdefghijkl\x00mysql_native_password\x00"
	const ok = "\x00\x00\x00\x02\x00\x00\x00"
	if !send(0, greeting) || len(read()) == 0 || !send(2, ok) {
		return
	}
	for {
		cmd := read()
		if len(cmd) == 0 || cmd[0] == 0x01 {
			return
		} // quit
		switch {
		case cmd[0] == 0x0e, cmd[0] == 0x03 && string(cmd[1:]) == "SET time_zone='+00:00'":
			if !send(1, ok) {
				return
			} // ping or UTC session setup
		case cmd[0] == 0x03 && strings.EqualFold(string(cmd[1:]), "SELECT 1 FROM tidb_cdc.external_source_checkpoint LIMIT 0"):
			// A single integer column, no rows. Never simulate a saved position.
			const field = "\x03def\x00\x00\x00\x011\x00\x0c\x3f\x00\x01\x00\x00\x00\x03\x00\x00\x00\x00\x00"
			const eof = "\xfe\x00\x00\x02\x00"
			probed.Store(true)
			if !send(1, "\x01") || !send(2, field) || !send(3, eof) || !send(4, eof) {
				return
			}
		default:
			// Keep monitoring queries unavailable so statistics must come from
			// the persisted logs in the identity round-trip test.
			if !send(1, "\xff\x76\x04#42000unsupported test query") {
				return
			}
		}
	}
}
