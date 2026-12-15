package store

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	"github.com/killbane1232/muninn/internal/model"
)

func TestSQLiteConnectionOptions(t *testing.T) {
	for _, tc := range []struct {
		name, options, journal string
		timeout                int
	}{
		{"bare path", "", "wal", 5000},
		{"URI options", "?mode=rwc&_pragma=foreign_keys(1)", "wal", 5000},
		{"explicit settings", "?_pragma=busy_timeout(1750)&_journal=DELETE&_txlock=deferred", "delete", 1750},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dsn := filepath.Join(t.TempDir(), "catalog.db")
			if tc.options != "" {
				dsn = "file:" + dsn + tc.options
			}
			st, err := NewDB(driverSQLite, dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			for i := range 3 {
				conn, err := st.db.Conn(ctx)
				if err != nil {
					t.Fatal(err)
				}
				// Hold each connection so the next checkout opens another physical one.
				defer conn.Close()
				var timeout int
				var journal string
				if err := conn.QueryRowContext(ctx, "PRAGMA busy_timeout").Scan(&timeout); err != nil || timeout != tc.timeout {
					t.Fatalf("conn %d: busy_timeout=%d, err=%v", i, timeout, err)
				}
				if err := conn.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&journal); err != nil || journal != tc.journal {
					t.Fatalf("conn %d: journal=%s, err=%v", i, journal, err)
				}
				if tc.name == "URI options" {
					var enabled int
					if err := conn.QueryRowContext(ctx, "PRAGMA foreign_keys").Scan(&enabled); err != nil || enabled != 1 {
						t.Fatalf("conn %d: foreign_keys=%d, err=%v", i, enabled, err)
					}
				}
			}
		})
	}
}

func TestSQLiteChunkWriteAllowsPeerLookupsAndQueuesOtherWriters(t *testing.T) {
	st := newTestSQLiteStore(t)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	peer := model.RegisterRequest{ID: "node", Login: "alice", SignatureKey: "key", PeerFlag: model.PeerFlagThick}
	if err := st.Upsert(ctx, peer); err != nil {
		t.Fatal(err)
	}
	tx, err := st.db.BeginTx(ctx, &sql.TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "INSERT INTO chunks (file_id, chunk_index, expected_hash) VALUES ('file',0,'hash')"); err != nil {
		t.Fatal(err)
	}

	// Lookups use additional connections while an outer rows iterator is live.
	if _, err := st.Get(ctx, peer.ID); err != nil {
		t.Fatal(err)
	}
	if peers, err := st.List(ctx); err != nil || len(peers) != 1 {
		t.Fatalf("List: %d peers, %v", len(peers), err)
	}
	if peers, err := st.GetBestPeers(ctx, 3); err != nil || len(peers) != 1 {
		t.Fatalf("GetBestPeers: %d peers, %v", len(peers), err)
	}
	if peers, err := st.GetBestThickPeers(ctx, 3); err != nil || len(peers) != 1 {
		t.Fatalf("GetBestThickPeers: %d peers, %v", len(peers), err)
	}
	done := make(chan error, 1)
	go func() { done <- st.Upsert(ctx, peer) }()
	select {
	case err := <-done:
		t.Fatalf("second writer returned before lock released: %v", err)
	case <-time.After(75 * time.Millisecond):
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
