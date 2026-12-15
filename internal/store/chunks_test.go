package store

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/killbane1232/muninn/internal/model"
	"github.com/killbane1232/muninn/internal/sign"
)

func chunkStores(t *testing.T, run func(*testing.T, Store)) {
	t.Helper()
	t.Run("internal", func(t *testing.T) { run(t, NewMemory()) })
	t.Run("sqlite", func(t *testing.T) { run(t, newTestSQLiteStore(t)) })
	t.Run("postgres", func(t *testing.T) { run(t, newTestPostgresStore(t)) })
}

func chunkPeer(t *testing.T, st Store, id string) (model.Peer, ed25519.PrivateKey) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	err = st.Upsert(t.Context(), model.RegisterRequest{ID: id, Login: id, SignatureKey: sign.PublicKeyBase64(pub)})
	if err != nil {
		t.Fatal(err)
	}
	peer, err := st.Get(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	return peer, priv
}

const placementHash = "ab1234567890cdef"

func signedEntry(sender model.Peer, key ed25519.PrivateKey, file string, index int) model.RegisterChunkBatchEntry {
	return model.RegisterChunkBatchEntry{
		ChunkIndex: index, Hash: placementHash, SenderID: sender.Key(), PeerID: "holder", Persist: true, TTL: 120,
		Signature: sign.Sign(key, sign.ExpectedPayload(file, index, placementHash)),
	}
}

func recordsFor(t *testing.T, st Store, file string, want int) []model.ChunkRecord {
	t.Helper()
	records, err := st.GetChunksByFileID(t.Context(), file)
	if err != nil || len(records) != want {
		t.Fatalf("%s: expected %d placements, got %+v, err=%v", file, want, records, err)
	}
	return records
}

func setCreatedAt(t *testing.T, st Store, file string, createdAt int64) {
	t.Helper()
	switch s := st.(type) {
	case *MemoryStore:
		s.mu.Lock()
		defer s.mu.Unlock()
		for _, r := range s.chunks {
			if r.FileID == file {
				r.CreatedAt = createdAt
			}
		}
	case *dbStore:
		if _, err := s.db.Exec("UPDATE chunks SET created_at = $1 WHERE file_id = $2", createdAt, file); err != nil {
			t.Fatal(err)
		}
	}
}

func TestChunkBatchAtomicRetryAndPlacementIdentity(t *testing.T) {
	chunkStores(t, func(t *testing.T, st Store) {
		ctx := t.Context()
		sender, priv := chunkPeer(t, st, "sender")
		const file = "file#1"
		first := signedEntry(sender, priv, file, 0)
		bad := signedEntry(sender, priv, file, 1)
		bad.Signature = first.Signature
		if err := st.SetChunkHashes(ctx, file, []model.RegisterChunkBatchEntry{first, bad}); !errors.Is(err, ErrInvalidSignature) {
			t.Fatalf("late invalid signature: %v", err)
		}
		recordsFor(t, st, file, 0)
		bad = first
		bad.Persist = false
		if err := st.SetChunkHashes(ctx, file, []model.RegisterChunkBatchEntry{bad}); !errors.Is(err, ErrInvalidChunk) {
			t.Fatalf("message with no recipient: %v", err)
		}
		otherHolder, otherHash := first, first
		otherHolder.PeerID = "holder-2"
		otherHash.Hash = "1111111111111111"
		otherHash.Signature = sign.Sign(priv, sign.ExpectedPayload(file, 0, otherHash.Hash))
		duplicate := first
		duplicate.Hash = strings.ToUpper(duplicate.Hash)
		batch := []model.RegisterChunkBatchEntry{first, duplicate, otherHolder, otherHash}
		var wg sync.WaitGroup
		for range 6 {
			wg.Go(func() {
				if err := st.SetChunkHashes(ctx, file, batch); err != nil {
					t.Errorf("retry: %v", err)
				}
			})
		}
		wg.Wait()
		if err := st.Delete(ctx, sender.ID); err != nil {
			t.Fatal(err)
		}
		rows := recordsFor(t, st, file, 3)
		seen := map[placement]bool{}
		for _, row := range rows {
			if !row.Persist || row.RecipientID != "" || row.TTL != first.TTL || seen[placementOf(row)] {
				t.Fatalf("invalid placement after disconnect: %+v", row)
			}
			seen[placementOf(row)] = true
		}
	})
}

func TestChunkTTLWithoutCleanupAndReceipts(t *testing.T) {
	chunkStores(t, func(t *testing.T, st Store) {
		ctx := t.Context()
		sender, priv := chunkPeer(t, st, "sender")
		recipient, rkey := chunkPeer(t, st, "recipient")
		const file = "message"
		msg := signedEntry(sender, priv, file, 1)
		msg.Persist, msg.RecipientID, msg.TTL = false, recipient.Key(), 0
		if err := st.SetChunkHashes(ctx, file, []model.RegisterChunkBatchEntry{msg}); err != nil {
			t.Fatal(err)
		}
		if r := recordsFor(t, st, file, 1)[0]; r.TTL != defaultChunkTTL {
			t.Fatal("missing message TTL should use the default")
		}
		read := model.ReadChunkRequest{FileID: file, RecipientID: recipient.Key(), Signature: sign.Sign(rkey, sign.ReadPayload(file))}
		confirm := model.ConfirmChunkRequest{FileID: file, ChunkIndex: 1, RecipientID: recipient.Key(), Hash: msg.Hash,
			Signature: sign.Sign(rkey, sign.ConfirmedPayload(file, 1, msg.Hash))}
		if _, err := st.ReadChunk(ctx, read); err != nil {
			t.Fatal(err)
		}
		if _, err := st.ConfirmChunk(ctx, confirm); err != nil {
			t.Fatal(err)
		}
		if err := st.SetChunkHashes(ctx, file, []model.RegisterChunkBatchEntry{msg}); err != nil {
			t.Fatal(err)
		}
		if r := recordsFor(t, st, file, 1)[0]; !r.Readed || !r.Confirmed {
			t.Fatalf("retry lost receipts: %+v", r)
		}
		setCreatedAt(t, st, file, time.Now().Unix()-defaultChunkTTL)
		recordsFor(t, st, file, 0)
		if rows, err := st.GetChunksByRecipient(ctx, recipient.Key(), 0); err != nil || len(rows) != 0 {
			t.Fatalf("expired inbox: %+v %v", rows, err)
		}
		if _, err := st.ReadChunk(ctx, read); !errors.Is(err, ErrChunkNotFound) {
			t.Fatalf("read expired: %v", err)
		}
		if _, err := st.ConfirmChunk(ctx, confirm); !errors.Is(err, ErrChunkNotFound) {
			t.Fatalf("confirm expired: %v", err)
		}
		if n, err := st.DeleteExpiredChunks(ctx); err != nil || n != 1 {
			t.Fatalf("purge: count %d err %v", n, err)
		}
	})
}

func TestFileChunkTTLDefaultsAndExpiry(t *testing.T) {
	chunkStores(t, func(t *testing.T, st Store) {
		ctx := t.Context()
		sender, priv := chunkPeer(t, st, "sender")
		const file = "file"
		const year = 31_536_000
		var batch []model.RegisterChunkBatchEntry
		for i, ttl := range []int{0, -1, 21, year + 300} {
			e := signedEntry(sender, priv, file, i)
			e.TTL = ttl
			batch = append(batch, e)
		}
		if err := st.SetChunkHashes(ctx, file, batch); err != nil {
			t.Fatal(err)
		}
		want := []int{year, year, 21, year + 300}
		for _, row := range recordsFor(t, st, file, len(want)) {
			if row.TTL != want[row.ChunkIndex] {
				t.Fatalf("unexpected TTL for chunk %d: %d", row.ChunkIndex, row.TTL)
			}
			deadline := row.CreatedAt + int64(row.TTL)
			if !liveChunk(&row, deadline-1) || liveChunk(&row, deadline) {
				t.Fatalf("wrong expiration boundary: %+v", row)
			}
		}
		setCreatedAt(t, st, file, time.Now().Unix()-year)
		if r := recordsFor(t, st, file, 1)[0]; r.ChunkIndex != 3 {
			t.Fatalf("lost longer lease or returned an expired chunk: %+v", r)
		}
		if n, err := st.DeleteExpiredChunks(ctx); err != nil || n != 3 {
			t.Fatalf("file purge: count %d err %v", n, err)
		}
		recordsFor(t, st, file, 1)
	})
}

func TestChunkHolderRenewal(t *testing.T) {
	chunkStores(t, func(t *testing.T, st Store) {
		ctx := t.Context()
		sender, priv := chunkPeer(t, st, "sender")
		const file = "leased"
		item := signedEntry(sender, priv, file, 0)
		write := func(ctx context.Context, e model.RegisterChunkBatchEntry) {
			t.Helper()
			if err := st.SetChunkHashes(ctx, file, []model.RegisterChunkBatchEntry{e}); err != nil {
				t.Fatal(err)
			}
		}
		write(ctx, item)
		before := time.Now().Unix() - 60
		setCreatedAt(t, st, file, before)
		holder := WithChunkRegistrant(ctx, item.PeerID)
		write(holder, item)
		item.TTL = 240
		write(WithChunkRegistrant(ctx, "other"), item)
		if r := recordsFor(t, st, file, 1)[0]; r.CreatedAt != before || r.TTL != 120 {
			t.Fatalf("retry or wrong holder extended lease: %+v", r)
		}
		if err := st.Delete(ctx, sender.ID); err != nil {
			t.Fatal(err)
		}
		// The second entry has a valid signature but no prior placement.
		// A failure at this stage must roll back even the first renewal.
		missing := signedEntry(sender, priv, file, 1)
		if err := st.SetChunkHashes(holder, file, []model.RegisterChunkBatchEntry{item, missing}); !errors.Is(err, ErrNotFound) {
			t.Fatalf("new placement while sender offline: %v", err)
		}
		if r := recordsFor(t, st, file, 1)[0]; r.CreatedAt != before || r.TTL != 120 {
			t.Fatalf("partial renewal: %+v", r)
		}
		write(holder, item)
		item.TTL = 10
		write(holder, item)
		if r := recordsFor(t, st, file, 1)[0]; r.TTL != 240 || r.CreatedAt <= before {
			t.Fatalf("failed to renew or shortened lease: %+v", r)
		}
		item.TTL = 0
		write(holder, item)
		if r := recordsFor(t, st, file, 1)[0]; r.TTL != 31_536_000 {
			t.Fatalf("renewal without TTL did not receive a finite year: %+v", r)
		}
		setCreatedAt(t, st, file, before)
		item.TTL = -1
		write(holder, item)
		if r := recordsFor(t, st, file, 1)[0]; r.CreatedAt != before || r.TTL != 31_536_000 {
			t.Fatalf("equivalent renewal changed the deadline: %+v", r)
		}
		setCreatedAt(t, st, file, time.Now().Unix()-31_536_000)
		recordsFor(t, st, file, 0)
		if err := st.SetChunkHashes(holder, file, []model.RegisterChunkBatchEntry{item}); !errors.Is(err, ErrNotFound) {
			t.Fatalf("revived expired copy while sender offline: %v", err)
		}
		if n, err := st.DeleteExpiredChunks(ctx); err != nil || n != 1 {
			t.Fatalf("file purge: count %d err %v", n, err)
		}
	})
}

func TestChunkReportConcurrentRetry(t *testing.T) {
	chunkStores(t, func(t *testing.T, st Store) {
		ctx := t.Context()
		sender, priv := chunkPeer(t, st, "sender")
		holder, hkey := chunkPeer(t, st, "holder")
		const file = "quality"
		item := signedEntry(sender, priv, file, 0)
		if err := st.SetChunkHashes(ctx, file, []model.RegisterChunkBatchEntry{item}); err != nil {
			t.Fatal(err)
		}
		for _, hash := range []string{placementHash, "0000000000000001"} {
			report := model.ChunkReportRequest{
				FileID: file, Hash: strings.ToUpper(hash), ReporterID: holder.ID,
				Signature: sign.Sign(hkey, sign.ReportedPayload(file, 0, hash, sender.ID)),
			}
			var wg sync.WaitGroup
			var counted atomic.Int32
			for range 12 {
				wg.Go(func() {
					res, err := st.ReportChunk(ctx, sender.ID, report)
					if err != nil || res.Valid != (hash == placementHash) || res.ExpectedHash != placementHash {
						t.Errorf("report %+v: %v", res, err)
					}
					if res.Delta != 0 {
						counted.Add(1)
					}
				})
			}
			wg.Wait()
			if counted.Load() != 1 {
				t.Fatalf("report applied %d times", counted.Load())
			}
			report.Hash = hash
			if res, err := st.ReportChunk(ctx, sender.ID, report); err != nil || res.Delta != 0 {
				t.Fatalf("canonical retry: %+v, %v", res, err)
			}
		}
		peer, err := st.Get(ctx, sender.ID)
		if err != nil || peer.Quality.ValidReports != 1 || peer.Quality.InvalidReports != 1 || peer.QualityScore != InitialQualityScore {
			t.Fatalf("source score %+v: %v", peer, err)
		}
		setCreatedAt(t, st, file, time.Now().Unix()-int64(item.TTL))
		report := model.ChunkReportRequest{FileID: file, Hash: placementHash, ReporterID: holder.ID,
			Signature: sign.Sign(hkey, sign.ReportedPayload(file, 0, placementHash, sender.ID))}
		if _, err := st.ReportChunk(ctx, sender.ID, report); !errors.Is(err, ErrChunkNotFound) {
			t.Fatalf("report on expired placement: %v", err)
		}
		if n, err := st.DeleteExpiredChunks(ctx); err != nil || n != 1 {
			t.Fatalf("purge: %d, %v", n, err)
		}
		switch s := st.(type) {
		case *MemoryStore:
			if len(s.reports) > 0 {
				t.Fatal("orphaned in-memory reports")
			}
		case *dbStore:
			var left int
			if err := s.db.QueryRow("SELECT count(*) FROM chunk_reports").Scan(&left); err != nil || left != 0 {
				t.Fatalf("orphaned reports: %d, %v", left, err)
			}
		}
	})
}

func TestChunkPlacementMigration(t *testing.T) {
	for name, open := range map[string]func(*testing.T) *dbStore{"sqlite": newTestSQLiteStore, "postgres": newTestPostgresStore} {
		t.Run(name, func(t *testing.T) {
			st := open(t)
			driver := driverMap[st.driver]
			// Recreate duplicate write history in an isolated test schema. Leave
			// a conflicting table to fail the first migration after the backfill.
			if _, err := st.db.Exec(`
				DROP INDEX chunks_placement;
				DROP INDEX chunks_recipient_updates;
				DELETE FROM schema_version WHERE id IN ('011', '012');
				INSERT INTO chunks (file_id, chunk_index, expected_hash, holder_peer_id, persist, confirmed, readed, created_at, updated_at, ttl)
				VALUES ('legacy', 0, 'ab1234567890cdef', 'first', 1, 1, 0, 100, 120, 100),
				       ('legacy', 0, 'ab1234567890cdef', 'first', 1, 0, 1, 110, 150, 50),
				       ('legacy', 0, 'ab1234567890cdef', 'other', 1, 0, 0, 100, 100, 0),
				       ('legacy', 0, 'ab1234567890cdef', 'other', 1, 0, 0, 110, 110, 100);`); err != nil {
				t.Fatal(err)
			}
			if err := runMigrations(st.db, driver); err == nil {
				t.Fatal("expected conflicting table to abort migration")
			}
			var count int
			if err := st.db.QueryRow("SELECT count(*) FROM chunks").Scan(&count); err != nil || count != 4 {
				t.Fatalf("migration failed to roll back: %d rows, %v", count, err)
			}
			if _, err := st.db.Exec("DROP TABLE chunk_reports"); err != nil {
				t.Fatal(err)
			}
			if err := runMigrations(st.db, driver); err != nil {
				t.Fatal(err)
			}
			if err := runMigrations(st.db, driver); err != nil {
				t.Fatal(err)
			}
			if err := st.db.QueryRow(`SELECT count(*) FROM chunks
				WHERE (holder_peer_id = 'first' AND confirmed = 1 AND readed = 1 AND created_at + ttl = 200 AND updated_at = 150)
				   OR (holder_peer_id = 'other' AND persist = 1 AND ttl = 31536000 AND updated_at = 110)`).Scan(&count); err != nil || count != 2 {
				t.Fatalf("lost lease or receipts: %d matching rows, %v", count, err)
			}
			if err := st.db.QueryRow("SELECT count(*) FROM chunks").Scan(&count); err != nil || count != 2 {
				t.Fatalf("duplicate rows after migration: %d, %v", count, err)
			}
		})
	}
}
