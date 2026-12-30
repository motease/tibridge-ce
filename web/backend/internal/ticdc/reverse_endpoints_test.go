// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
)

func TestReverseEndpoints(t *testing.T) {
	pd := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/pd/api/v1/cluster" {
			http.NotFound(w, r)
			return
		}
		fmt.Fprint(w, `{"id":1234567890123456789}`)
	}))
	defer pd.Close()
	var hits atomic.Int32
	cdc := func(group string, upstream uint64, health int) string {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/v2/status":
				hits.Add(1)
				fmt.Fprintf(w, `{"version":"v8.5.4","cluster_id":%q,"upstream_id":%d}`, group, upstream)
			case "/api/v2/health":
				w.WriteHeader(health)
			default:
				http.NotFound(w, r)
			}
		}))
		t.Cleanup(s.Close)
		return s.URL
	}
	const cluster = 1234567890123456789
	good := cdc("primary", cluster, 200)
	other := cdc("second", cluster, 200)
	bad := cdc("primary", cluster+1, 200)
	legacy := cdc("old", 0, 200)
	down := cdc("primary", cluster, 503)
	for _, tc := range []struct {
		name    string
		members []string
		want    string
		calls   int32
	}{
		{"deduplicate", []string{good, good, bad, down, legacy}, good, 4},
		{"ambiguous", []string{good, other}, "", 2},
		{"manual", []string{down, bad, legacy}, "", 3},
		{"none", nil, "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hits.Store(0)
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			columns := []string{"INSTANCE", "STATUS_ADDRESS"}
			mock.ExpectQuery("CLUSTER_INFO WHERE TYPE='pd'").WillReturnRows(sqlmock.NewRows(columns).AddRow(pd.URL, pd.URL))
			rows := sqlmock.NewRows(columns)
			for _, addr := range tc.members {
				rows.AddRow(addr, addr)
			}
			mock.ExpectQuery("CLUSTER_INFO WHERE TYPE='ticdc'").WillReturnRows(rows)
			got, err := discoverReverseEndpoints(t.Context(), db)
			if err != nil || got.PD != pd.URL || got.CDC != tc.want || hits.Load() != tc.calls {
				t.Fatalf("discovery=%+v probes=%d err=%v", got, hits.Load(), err)
			}
			if err = mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
