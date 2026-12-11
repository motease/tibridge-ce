// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"slices"
	"strings"
	"testing"
)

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
