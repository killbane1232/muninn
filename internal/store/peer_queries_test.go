package store

import (
	"cmp"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"path/filepath"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/killbane1232/muninn/internal/model"
)

// Count actual database/sql queries without changing production code. Both
// production drivers implement QueryerContext for Query and QueryRow.
type peerConnector struct {
	driverImpl driver.Driver
	dsn        string
	calls      atomic.Int64
}

func (c *peerConnector) Driver() driver.Driver { return c.driverImpl }

func (c *peerConnector) Connect(context.Context) (driver.Conn, error) {
	conn, err := c.driverImpl.Open(c.dsn)
	if err != nil {
		return nil, err
	}
	return &peerConn{conn, &c.calls}, nil
}

type peerConn struct {
	driver.Conn
	calls *atomic.Int64
}

func (c *peerConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.calls.Add(1)
	return c.Conn.(driver.QueryerContext).QueryContext(ctx, query, args)
}

func TestDirectoryQueries10k(t *testing.T) {
	for _, backend := range []string{driverSQLite, driverPostgres} {
		t.Run(backend, func(t *testing.T) {
			dsn := "file:" + filepath.Join(t.TempDir(), "catalog.db")
			if backend == driverPostgres {
				dsn = testPostgresDSN(t)
			}
			st, err := NewDB(backend, dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()
			now := time.Now().Unix()
			_, err = st.db.Exec(`WITH RECURSIVE n(i) AS (
				SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < 10000)
				INSERT INTO peers(id, login, key, encryption_key, signature_key,
				    last_seen, ttl_seconds, quality_score, quality_valid, quality_invalid, peer_flag, is_fake)
				SELECT CAST(i AS TEXT), 'user', 'user:sig', 'enc', 'sig',
				    CASE WHEN i % 19 = 0 THEN 1 ELSE CAST($1 AS BIGINT) END,
				    CASE WHEN i % 17 = 0 THEN 0 ELSE 600 END,
				    i-5000, i, 10000-i,
				    CASE i % 3 WHEN 0 THEN 'thin' WHEN 1 THEN 'thick' ELSE 'very_thick' END,
				    CASE WHEN i % 23 = 0 THEN 1 ELSE 0 END
				FROM n`, now)
			if err != nil {
				t.Fatal(err)
			}
			var all, thick []model.Peer
			flags := []model.PeerFlag{model.PeerFlagThin, model.PeerFlagThick, model.PeerFlagVeryThick}
			for i := 1; i <= 10000; i++ {
				if i%19 == 0 || i%23 == 0 {
					continue
				}
				p := model.Peer{ID: strconv.Itoa(i), Login: "user", SignatureKey: "sig", EncryptionKey: "enc",
					LastSeen: time.Unix(now, 0).UTC(), TTLSeconds: 600, QualityScore: i - 5000, PeerFlag: flags[i%3],
					Quality: model.QualityStats{ValidReports: i, InvalidReports: 10000 - i}}
				if i%17 == 0 {
					p.TTLSeconds = 0
				}
				all = append(all, p)
				if p.PeerFlag != model.PeerFlagThin {
					thick = append(thick, p)
				}
			}
			rank := func(a, b model.Peer) int {
				return cmp.Or(cmp.Compare(EffectiveScore(b), EffectiveScore(a)), cmp.Compare(a.ID, b.ID))
			}
			slices.SortFunc(all, rank)
			slices.SortFunc(thick, rank)
			counter := &peerConnector{driverImpl: st.db.Driver(), dsn: dsn}
			measured := &dbStore{db: sql.OpenDB(counter), driver: backend}
			defer measured.Close()
			check := func(name string, want []model.Peer, run func() ([]model.Peer, error)) {
				t.Helper()
				counter.calls.Store(0)
				start := time.Now()
				got, err := run()
				t.Logf("%s: %d SQL queries in %s, %d peers", name, counter.calls.Load(), time.Since(start), len(got))
				if err != nil {
					t.Fatal(err)
				}
				if counter.calls.Load() != 1 {
					t.Errorf("%s: expected one query", name)
				}
				if name == "List" {
					slices.SortFunc(got, rank)
				}
				if !slices.Equal(got, want) {
					t.Errorf("%s: wrong peers, order or metadata", name)
				}
			}
			ctx := t.Context()
			check("List", all, func() ([]model.Peer, error) { return measured.List(ctx) })
			check("GetBestPeers", all[:10], func() ([]model.Peer, error) { return measured.GetBestPeers(ctx, 10) })
			check("GetBestThickPeers", thick[:10], func() ([]model.Peer, error) { return measured.GetBestThickPeers(ctx, 10) })
		})
	}
}

func TestDirectorySingleConnectionAndErrors(t *testing.T) {
	for backend, open := range map[string]func(*testing.T) *dbStore{driverSQLite: newTestSQLiteStore, driverPostgres: newTestPostgresStore} {
		t.Run(backend, func(t *testing.T) {
			st := open(t)
			st.db.SetMaxOpenConns(1)
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			if err := st.Upsert(ctx, model.RegisterRequest{ID: "peer", Login: "login", SignatureKey: "sig", PeerFlag: model.PeerFlagThick}); err != nil {
				t.Fatal(err)
			}
			lookups := []func(context.Context) ([]model.Peer, error){
				st.List,
				func(ctx context.Context) ([]model.Peer, error) { return st.GetBestPeers(ctx, 10) },
				func(ctx context.Context) ([]model.Peer, error) { return st.GetBestThickPeers(ctx, 10) },
				func(ctx context.Context) ([]model.Peer, error) { return st.GetByKey(ctx, "login", "sig") },
			}
			for _, lookup := range lookups {
				if got, err := lookup(ctx); err != nil || len(got) != 1 {
					t.Fatalf("single connection lookup = %v, %v", got, err)
				}
			}
			cancel()
			for _, lookup := range lookups {
				if got, err := lookup(ctx); !errors.Is(err, context.Canceled) || got != nil {
					t.Fatalf("cancelled lookup = %v, %v", got, err)
				}
			}
			if err := st.Close(); err != nil {
				t.Fatal(err)
			}
			for _, lookup := range lookups {
				if got, err := lookup(t.Context()); err == nil || got != nil {
					t.Fatalf("closed database = %v, %v", got, err)
				}
			}
		})
	}
}

func TestDirectoryRejectsPartialResults(t *testing.T) {
	st := newTestSQLiteStore(t)
	if err := st.Upsert(t.Context(), model.RegisterRequest{ID: "first"}); err != nil {
		t.Fatal(err)
	}
	// SQLite reports conversion errors from Scan and expression errors from
	// Next/Err. Neither should return the valid first row as the whole result.
	for _, lastSeen := range []string{"'invalid timestamp'", "abs(-9223372036854775808)"} {
		rows, err := st.queryPeers(t.Context(), ` UNION ALL SELECT 'second','','','',`+lastSeen+`,60,0,0,0,'thin',0`)
		if err == nil || rows != nil {
			t.Fatalf("%s: partial rows %v, error %v", lastSeen, rows, err)
		}
	}
}

func TestDirectoryScoreAndTieOrder(t *testing.T) {
	chunkStores(t, func(t *testing.T, st Store) {
		ctx := t.Context()
		for _, p := range []model.Peer{
			{ID: "thin", PeerFlag: model.PeerFlagThin, QualityScore: 20},
			{ID: "b", PeerFlag: model.PeerFlagThick, QualityScore: 4},
			{ID: "a", PeerFlag: model.PeerFlagThick, QualityScore: 4},
			{ID: "cube", PeerFlag: model.PeerFlagVeryThick, QualityScore: 2000},
			{ID: "neg", PeerFlag: model.PeerFlagThick, QualityScore: -4},
			{ID: "neg-cube", PeerFlag: model.PeerFlagVeryThick, QualityScore: -2},
		} {
			if err := st.Upsert(ctx, model.RegisterRequest{ID: p.ID, PeerFlag: p.PeerFlag}); err != nil {
				t.Fatal(err)
			}
			if err := st.(interface{ SetPeerScore(string, int) error }).SetPeerScore(p.ID, p.QualityScore); err != nil {
				t.Fatal(err)
			}
		}
		check := func(lookup func(context.Context, int) ([]model.Peer, error), want ...string) {
			t.Helper()
			rows, err := lookup(ctx, 100)
			if err != nil {
				t.Fatal(err)
			}
			var ids []string
			for _, row := range rows {
				ids = append(ids, row.ID)
			}
			if !slices.Equal(ids, want) {
				t.Fatalf("got %v, want %v", ids, want)
			}
		}
		check(st.GetBestPeers, "cube", "thin", "a", "b", "neg-cube", "neg")
		check(st.GetBestThickPeers, "cube", "a", "b", "neg-cube", "neg")
	})
}
