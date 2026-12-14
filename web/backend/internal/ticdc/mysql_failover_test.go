// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/go-sql-driver/mysql"
)

func TestMySQLTrackedMetadataPreflight(t *testing.T) {
	missing := &mysql.MySQLError{Number: 1193, Message: "Unknown system variable 'binlog_row_metadata'"}
	for _, tc := range []struct {
		version, metadata string
		failover, ok      bool
		err               error
	}{
		{"5.7.26-log", "", false, true, missing},
		{"5.7.26-log", "", true, false, missing},
		{"8.0.45", "", false, false, missing},
		{"8.0.45", "MINIMAL", false, false, nil},
		{"8.0.45", "FULL", true, true, nil},
	} {
		if got := mysqlBinlogRowMetadataResult(tc.version, tc.failover, tc.metadata, tc.err); got.OK != tc.ok {
			t.Fatalf("%+v: %+v", tc, got)
		}
	}
}

func TestMySQLMetadataFailureStopsRetry(t *testing.T) {
	for _, tag := range []string{"CDC", "增量捕获"} {
		reason := fmt.Sprintf("[%s:ErrExternalSourceInvalidConfig]external source invalid config: --mysql-consistent-snapshot requires MySQL FULL row metadata", tag)
		for _, output := range []string{reason, fmt.Sprintf(`[ERROR] ["mysql 同步组件 exited with error"] [error=%q]`, reason)} {
			if got := taskCorrectionFromLog(output); got != reason {
				t.Fatalf("expected metadata error, got %q", got)
			}
			if got := taskCorrectionFromLog(output + "\n" + workerLaunchMarker + "\nconnection reset"); got != "" {
				t.Fatalf("stale metadata error: %q", got)
			}
		}
	}
}

func TestMySQLFailoverConfigReachesWorker(t *testing.T) {
	const primary = "51b3923a-bef0-11ea-b3de-0242ac130004"
	const replica = "84b3923a-bef0-11ea-b3de-0242ac130004"
	store := newTestStore(t)
	task, err := store.create(newTestTask("mysql_failover"))
	if err != nil {
		t.Fatal(err)
	}
	controller := &Controller{runner: newRunner(store, "cdc-source")}
	if _, err := controller.UpdateMySQLFailover(task.ID, MySQLFailoverConfig{ServerUUIDs: primary + "," + primary}); err == nil {
		t.Fatal("duplicate instances were accepted")
	}
	task, err = controller.UpdateMySQLFailover(task.ID, MySQLFailoverConfig{ServerUUIDs: strings.ToUpper(primary) + ", " + replica})
	if err != nil {
		t.Fatal(err)
	}
	if task.MySQLFailoverServerUUIDs != primary+","+replica {
		t.Fatalf("unexpected saved UUIDs: %q", task.MySQLFailoverServerUUIDs)
	}
	cmd, err := controller.runner.command(task, "table", "sync")
	if err != nil {
		t.Fatal(err)
	}
	for flag, want := range map[string]string{
		"--mysql-failover-server-uuids": task.MySQLFailoverServerUUIDs,
		"--mysql-gtid-state-dir":        store.path(task.ID, "mysql-gtid-table"),
	} {
		i := slices.Index(cmd.Args, flag)
		if i < 0 || i+1 >= len(cmd.Args) || cmd.Args[i+1] != want {
			t.Fatalf("missing worker argument %s %s", flag, want)
		}
	}
}
