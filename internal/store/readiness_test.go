package store

import (
	"context"
	"testing"
	"time"

	"github.com/killbane1232/muninn/internal/model"
)

func TestDirectoryReadiness(t *testing.T) {
	for backend, open := range map[string]func(*testing.T) *dbStore{driverSQLite: newTestSQLiteStore, driverPostgres: newTestPostgresStore} {
		t.Run(backend, func(t *testing.T) {
			ctx := t.Context()
			st := open(t)
			st.db.SetMaxOpenConns(1)
			if err := st.Upsert(ctx, model.RegisterRequest{ID: "holder", Login: "alice", TTLSeconds: 120}); err != nil {
				t.Fatal(err)
			}
			before, err := st.Get(ctx, "holder")
			if err != nil {
				t.Fatal(err)
			}
			if err := st.Ready(ctx); err != nil {
				t.Fatal(err)
			}
			after, err := st.Get(ctx, "holder")
			if err != nil || after != before {
				t.Fatalf("probe mutated registration: %+v, %v", after, err)
			}

			// Pinging still succeeds in this mode, registrations would fail.
			readOnly, writable := "PRAGMA query_only = ON", "PRAGMA query_only = OFF"
			if backend == driverPostgres {
				readOnly, writable = "SET default_transaction_read_only = on", "RESET default_transaction_read_only"
			}
			if _, err := st.db.Exec(readOnly); err != nil {
				t.Fatal(err)
			}
			if err := st.db.PingContext(ctx); err != nil {
				t.Fatal(err)
			}
			if err := st.Ready(ctx); err == nil {
				t.Fatal("read-only store reported ready")
			}
			if _, err := st.db.Exec(writable); err != nil {
				t.Fatal(err)
			}

			// SQLite reserves the writer at Begin. Hold the equivalent lock
			// on PostgreSQL, then make sure the readiness deadline is honored.
			st.db.SetMaxOpenConns(2)
			tx, err := st.db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			if backend == driverPostgres {
				if _, err := tx.Exec("LOCK TABLE peers IN ACCESS EXCLUSIVE MODE"); err != nil {
					t.Fatal(err)
				}
			}
			limited, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
			defer cancel()
			start := time.Now()
			if err := st.Ready(limited); err == nil || time.Since(start) > time.Second {
				t.Fatalf("blocked probe returned %v after %v", err, time.Since(start))
			}
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
			if err := st.Ready(ctx); err != nil {
				t.Fatalf("not ready after unlock: %v", err)
			}
			if _, err := st.db.Exec("DROP TABLE chunks"); err != nil {
				t.Fatal(err)
			}
			if err := st.Ready(ctx); err == nil {
				t.Fatal("missing chunk directory reported ready")
			}
			if err := st.Close(); err != nil {
				t.Fatal(err)
			}
			if err := st.Ready(ctx); err == nil {
				t.Fatal("closed database reported ready")
			}
		})
	}
}
