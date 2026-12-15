package store

import (
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/killbane1232/muninn/internal/model"
)

func TestChunkTTLMigration(t *testing.T) {
	for _, driver := range []string{driverSQLite, driverPostgres} {
		t.Run(driver, func(t *testing.T) {
			dsn := "file:" + filepath.Join(t.TempDir(), "muninn.db")
			if driver == driverPostgres {
				dsn = testPostgresDSN(t)
			}
			open := func() *dbStore {
				t.Helper()
				st, err := NewDB(driver, dsn)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = st.Close() })
				return st
			}
			st := open()
			exec := func(query string, args ...any) {
				t.Helper()
				if _, err := st.db.Exec(query, args...); err != nil {
					t.Fatal(err)
				}
			}
			// Allow NULL to cover legacy schemas without the NOT NULL constraint.
			// The unique index forces version recording to fail after the UPDATE.
			exec(`
				DELETE FROM schema_version WHERE id = '012';
				CREATE UNIQUE INDEX block_012 ON schema_version(author) WHERE id IN ('011', '012');
				ALTER TABLE chunks DROP COLUMN ttl;
				ALTER TABLE chunks ADD COLUMN ttl INTEGER;`)
			now := time.Now().Unix()
			for i, ttl := range []any{nil, nil, 0, 0, -1, -1, 120, 600} {
				created := int64(1)
				if i == 7 {
					created = now - 60
				}
				exec(`INSERT INTO chunks (file_id, chunk_index, expected_hash, sender_id, recipient_id,
					holder_peer_id, persist, confirmed, readed, created_at, updated_at, ttl)
					VALUES ('legacy', $1, 'ab1234567890cdef', 'sender', 'recipient', 'holder',
					        $2, 1, 1, $3, $4, $5)`, i, i%2, created, created+1, ttl)
			}
			// Read even expired rows and keep NULL distinct from zero and -1.
			snapshot := func() []model.ChunkRecord {
				t.Helper()
				rows, err := st.queryChunks(t.Context(), `SELECT file_id, chunk_index, expected_hash,
					sender_id, recipient_id, holder_peer_id, persist, confirmed, readed,
					created_at, updated_at, COALESCE(ttl, -2) FROM chunks ORDER BY chunk_index`)
				if err != nil || len(rows) != 8 {
					t.Fatalf("snapshot: %d rows, %v", len(rows), err)
				}
				return rows
			}
			want := snapshot()
			if err := runMigrations(st.db, driverMap[driver]); err == nil || !strings.Contains(err.Error(), "record migration 012") {
				t.Fatalf("expected version conflict, got %v", err)
			}
			if !slices.Equal(snapshot(), want) {
				t.Fatal("data changed after migration rollback")
			}
			exec("DROP INDEX block_012")
			if err := st.Close(); err != nil {
				t.Fatal(err)
			}

			start := time.Now().Unix()
			st = open()
			end := time.Now().Unix()
			got := snapshot()
			for i := range want {
				if want[i].TTL <= 0 {
					if got[i].CreatedAt < start || got[i].CreatedAt > end {
						t.Fatalf("chunk %d did not receive a full year from migration: %+v", i, got[i])
					}
					want[i].CreatedAt = got[i].CreatedAt
					want[i].TTL = 31_536_000
				}
				if got[i] != want[i] {
					t.Fatalf("chunk %d: got %+v, want %+v", i, got[i], want[i])
				}
			}
			recordsFor(t, st, "legacy", 7) // Positive but already expired TTL stays expired.
			// Make an unintended extension observable even within one second.
			want[0].CreatedAt -= 60
			exec("UPDATE chunks SET created_at = $1 WHERE chunk_index = 0", want[0].CreatedAt)
			if err := st.Close(); err != nil {
				t.Fatal(err)
			}
			st = open()
			if !slices.Equal(snapshot(), want) {
				t.Fatal("reopening the database changed chunk metadata")
			}
			if n, err := st.DeleteExpiredChunks(t.Context()); err != nil || n != 1 {
				t.Fatalf("expected only the old expired chunk to be purged: %d, %v", n, err)
			}
			recordsFor(t, st, "legacy", 7)
		})
	}
}
