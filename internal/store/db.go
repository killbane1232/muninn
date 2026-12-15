package store

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"net/url"
	"strings"
	"time"

	"github.com/killbane1232/muninn/internal/model"
	"github.com/killbane1232/muninn/internal/sign"
)

const driverSQLite = "sqlite"
const driverPostgres = "postgres"

var driverMap = map[string]string{
	driverSQLite:   "sqlite",
	driverPostgres: "pgx",
}

var defaultDSN = map[string]string{
	driverSQLite:   "file:muninn.db",
	driverPostgres: "postgres://localhost:5432/muninn?sslmode=disable",
}

type dbStore struct {
	db     *sql.DB
	driver string
}

// Configure each modernc.org/sqlite connection, including connections opened
// later for nested peer lookups. A deferred read-to-write transaction can
// fail with SQLITE_BUSY_SNAPSHOT even with a busy timeout, so take the writer
// reservation at BeginTx. Leave explicit operator settings intact.
func sqliteDSN(dsn string) (string, error) {
	path, query, _ := strings.Cut(dsn, "?")
	values, err := url.ParseQuery(query)
	if err != nil {
		return "", fmt.Errorf("sqlite options: %w", err)
	}
	hasPragma := func(name string) bool {
		for _, raw := range values["_pragma"] {
			if strings.HasPrefix(strings.ToLower(strings.TrimSpace(raw)), name) {
				return true
			}
		}
		return false
	}
	if !values.Has("_busy_timeout") && !values.Has("_timeout") && !hasPragma("busy_timeout") {
		values.Set("_busy_timeout", "5000")
	}
	if !values.Has("_journal_mode") && !values.Has("_journal") && !hasPragma("journal_mode") {
		values.Set("_journal_mode", "WAL")
	}
	if !values.Has("_txlock") {
		values.Set("_txlock", "immediate")
	}
	return path + "?" + values.Encode(), nil
}

func NewDB(driver, dsn string) (*dbStore, error) {
	sqlDriver, ok := driverMap[driver]
	if !ok {
		return nil, fmt.Errorf("unsupported driver: %s", driver)
	}

	if dsn == "" {
		dsn = defaultDSN[driver]
	}
	if driver == driverSQLite {
		var err error
		dsn, err = sqliteDSN(dsn)
		if err != nil {
			return nil, err
		}
	}

	db, err := sql.Open(sqlDriver, dsn)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", driver, err)
	}

	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping %s: %w", driver, err)
	}

	if err := runMigrations(db, sqlDriver); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("migrations %s: %w", driver, err)
	}

	return &dbStore{db: db, driver: driver}, nil
}

func (s *dbStore) SetChunkHash(ctx context.Context, fileID string, chunkIndex int, req model.RegisterChunkRequest) error {
	return s.SetChunkHashes(ctx, fileID, singleChunk(chunkIndex, req))
}

func (s *dbStore) SetChunkHashes(ctx context.Context, fileID string, entries []model.RegisterChunkBatchEntry) error {
	batch, err := prepareChunks(ctx, s, fileID, entries)
	if err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// A repeated registration cannot reset receipts, shorten a lease or make
	// a retry into a renewal. An expired placement is available for reuse.
	stmt, err := tx.PrepareContext(ctx, `
		INSERT INTO chunks (file_id, chunk_index, expected_hash, sender_id, recipient_id, holder_peer_id,
		                    persist, created_at, updated_at, ttl)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $8, $9)
		ON CONFLICT (file_id, chunk_index, holder_peer_id, expected_hash, sender_id, recipient_id)
		DO UPDATE SET created_at = excluded.created_at, updated_at = excluded.updated_at,
		              ttl = excluded.ttl, persist = excluded.persist
		WHERE ((chunks.persist = 0 OR chunks.ttl > 0) AND chunks.created_at + chunks.ttl <= excluded.created_at)
		   OR ($10 = 1 AND chunks.persist = 1 AND excluded.persist = 1 AND chunks.ttl > 0
		       AND chunks.ttl <> excluded.ttl AND (excluded.ttl = 0 OR
		           excluded.created_at + excluded.ttl > chunks.created_at + chunks.ttl))`)
	if err != nil {
		return fmt.Errorf("prepare placement: %w", err)
	}
	defer stmt.Close()
	now := time.Now().Unix()
	for _, e := range batch {
		if e.renewOnly {
			var exists int
			err := tx.QueryRowContext(ctx, `
				SELECT 1 FROM chunks WHERE file_id = $1 AND chunk_index = $2 AND expected_hash = $3
				AND sender_id = $4 AND recipient_id = $5 AND holder_peer_id = $6 AND persist = 1
				AND (ttl <= 0 OR created_at + ttl > $7)`,
				e.FileID, e.ChunkIndex, e.Hash, e.SenderID, e.RecipientID, e.PeerID, now).Scan(&exists)
			if err == sql.ErrNoRows {
				return ErrNotFound
			}
			if err != nil {
				return fmt.Errorf("check placement: %w", err)
			}
		}
		persist, holder := 0, 0
		if e.Persist {
			persist = 1
		}
		if e.holder {
			holder = 1
		}
		if _, err := stmt.ExecContext(ctx, e.FileID, e.ChunkIndex, e.Hash, e.SenderID, e.RecipientID,
			e.PeerID, persist, now, e.TTL, holder); err != nil {
			return fmt.Errorf("set chunk hash: %w", err)
		}
	}
	return tx.Commit()
}

const selectChunks = `SELECT file_id, chunk_index, expected_hash, sender_id, recipient_id,
	holder_peer_id, persist, confirmed, readed, created_at, updated_at, ttl FROM chunks
	WHERE ((persist = 1 AND ttl <= 0) OR created_at + ttl > $1) AND `

func (s *dbStore) GetChunksByRecipient(ctx context.Context, recipientID string, dateFrom int64) ([]model.ChunkRecord, error) {
	recipientID = strings.TrimSpace(recipientID)
	if recipientID == "" {
		return nil, ErrInvalidChunk
	}
	return s.queryChunks(ctx, selectChunks+`recipient_id = $2 AND updated_at >= $3`, time.Now().Unix(), recipientID, dateFrom)
}

func (s *dbStore) GetChunksByFileID(ctx context.Context, fileID string) ([]model.ChunkRecord, error) {
	fileID = strings.TrimSpace(fileID)
	if fileID == "" {
		return nil, ErrInvalidChunk
	}
	return s.queryChunks(ctx, selectChunks+`file_id = $2`, time.Now().Unix(), fileID)
}

func (s *dbStore) queryChunks(ctx context.Context, query string, args ...any) ([]model.ChunkRecord, error) {
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("get chunks: %w", err)
	}
	defer rows.Close()
	records := []model.ChunkRecord{}
	for rows.Next() {
		var rec model.ChunkRecord
		if err := rows.Scan(&rec.FileID, &rec.ChunkIndex, &rec.Hash, &rec.SenderID, &rec.RecipientID, &rec.PeerID,
			&rec.Persist, &rec.Confirmed, &rec.Readed, &rec.CreatedAt, &rec.UpdatedAt, &rec.TTL); err != nil {
			return nil, fmt.Errorf("scan chunk: %w", err)
		}
		records = append(records, rec)
	}
	return records, rows.Err()
}

func (s *dbStore) ReportChunk(ctx context.Context, sourcePeerID string, req model.ChunkReportRequest) (model.ChunkReportResult, error) {
	k, err := verifyReport(ctx, s, sourcePeerID, req)
	if err != nil {
		return model.ChunkReportResult{}, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.ChunkReportResult{}, err
	}
	defer tx.Rollback()

	var expected string
	err = tx.QueryRowContext(ctx, `
		SELECT expected_hash FROM chunks WHERE file_id = $1 AND chunk_index = $2 AND holder_peer_id = $3
		AND ((persist = 1 AND ttl <= 0) OR created_at + ttl > $4)
		ORDER BY (expected_hash = $5) DESC, expected_hash LIMIT 1`,
		k.fileID, k.index, k.reporter, time.Now().Unix(), k.hash).Scan(&expected)
	if err == sql.ErrNoRows {
		return model.ChunkReportResult{}, ErrChunkNotFound
	}
	if err != nil {
		return model.ChunkReportResult{}, fmt.Errorf("get chunk: %w", err)
	}

	result, err := tx.ExecContext(ctx, `
		INSERT INTO chunk_reports (file_id, chunk_index, source_peer_id, reporter_id, reported_hash)
		VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING`, k.fileID, k.index, k.source, k.reporter, k.hash)
	if err != nil {
		return model.ChunkReportResult{}, fmt.Errorf("save report: %w", err)
	}
	n, err := result.RowsAffected()
	if err != nil {
		return model.ChunkReportResult{}, err
	}
	valid := k.hash == expected
	delta := 0
	if n > 0 {
		var qValid, qInvalid int
		delta, qInvalid = QualityPointsInvalid, 1
		if valid {
			delta, qValid, qInvalid = QualityPointsValid, 1, 0
		}
		if _, err := tx.ExecContext(ctx,
			`UPDATE peers SET quality_score = quality_score + $1, quality_valid = quality_valid + $2, quality_invalid = quality_invalid + $3 WHERE id = $4`,
			delta, qValid, qInvalid, k.source,
		); err != nil {
			return model.ChunkReportResult{}, fmt.Errorf("update quality: %w", err)
		}
	}
	peer, err := s.queryPeerByID(ctx, tx, k.source)
	if err != nil {
		return model.ChunkReportResult{}, fmt.Errorf("get updated peer: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return model.ChunkReportResult{}, err
	}
	return model.ChunkReportResult{
		Valid: valid, ExpectedHash: expected, ReportedHash: k.hash, Delta: delta, Peer: peer,
	}, nil
}

func (s *dbStore) ConfirmChunk(ctx context.Context, req model.ConfirmChunkRequest) (model.ConfirmChunkResult, error) {
	recipientKey := strings.TrimSpace(req.RecipientID)
	fileID := strings.TrimSpace(req.FileID)
	confirmed := normalizeHash(req.Hash)

	if fileID == "" || confirmed == "" || !validHashFormat(confirmed) || req.ChunkIndex < 0 ||
		strings.TrimSpace(req.Signature) == "" {
		return model.ConfirmChunkResult{}, ErrInvalidChunk
	}

	recipient, err := signingUser(ctx, s, recipientKey)
	if err != nil {
		log.Printf("confirm peer=%s not found", recipientKey)
		return model.ConfirmChunkResult{}, ErrNotFound
	}

	msg := sign.ConfirmedPayload(fileID, req.ChunkIndex, confirmed)
	if err := verifyPeerSignature(recipient, req.Signature, msg); err != nil {
		return model.ConfirmChunkResult{}, err
	}

	var expectedHash, senderKey string
	err = s.db.QueryRowContext(ctx,
		`SELECT expected_hash, sender_id FROM chunks WHERE file_id = $1 AND chunk_index = $2 AND recipient_id = $3
		    AND ((persist = 1 AND ttl <= 0) OR created_at + ttl > $4)
		    ORDER BY (expected_hash = $5) DESC, expected_hash LIMIT 1`, fileID, req.ChunkIndex, recipientKey, time.Now().Unix(), confirmed,
	).Scan(&expectedHash, &senderKey)
	if err == sql.ErrNoRows {
		return model.ConfirmChunkResult{}, ErrChunkNotFound
	}
	if err != nil {
		return model.ConfirmChunkResult{}, fmt.Errorf("get chunk: %w", err)
	}

	valid := confirmed == expectedHash
	delta, qValidInc, qInvalidInc := QualityPointsInvalid, 0, 1
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.ConfirmChunkResult{}, err
	}
	defer tx.Rollback()
	if valid {
		// Compare-and-set inside the quality transaction makes concurrent retries
		// idempotent after a lost response.
		result, err := tx.ExecContext(ctx,
			`UPDATE chunks SET confirmed = 1, updated_at = $1 WHERE file_id = $2 AND chunk_index = $3 AND recipient_id = $4 AND confirmed = 0
			    AND ((persist = 1 AND ttl <= 0) OR created_at + ttl > $1) AND expected_hash = $5`,
			time.Now().Unix(), fileID, req.ChunkIndex, recipientKey, confirmed)
		if err != nil {
			return model.ConfirmChunkResult{}, fmt.Errorf("update confirmed: %w", err)
		}
		n, err := result.RowsAffected()
		if err != nil {
			return model.ConfirmChunkResult{}, err
		}
		delta, qValidInc, qInvalidInc = 0, 0, 0
		if n > 0 {
			delta, qValidInc = QualityPointsValid, 1
		}
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE peers SET quality_score = quality_score + $1, quality_valid = quality_valid + $2, quality_invalid = quality_invalid + $3 WHERE key = $4`,
		delta, qValidInc, qInvalidInc, senderKey); err != nil {
		return model.ConfirmChunkResult{}, fmt.Errorf("update quality: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return model.ConfirmChunkResult{}, err
	}

	sender, err := signingUser(ctx, s, senderKey)
	if err != nil {
		return model.ConfirmChunkResult{}, fmt.Errorf("get updated peer: %w", err)
	}

	return model.ConfirmChunkResult{
		Valid:         valid,
		ExpectedHash:  expectedHash,
		ConfirmedHash: confirmed,
		Delta:         delta,
		Peer:          sender,
	}, nil
}

func (s *dbStore) ReadChunk(ctx context.Context, req model.ReadChunkRequest) (model.ReadChunkResult, error) {
	recipientKey := strings.TrimSpace(req.RecipientID)
	fileID := strings.TrimSpace(req.FileID)

	if fileID == "" || strings.TrimSpace(req.Signature) == "" {
		return model.ReadChunkResult{}, ErrInvalidChunk
	}

	recipient, err := signingUser(ctx, s, recipientKey)
	if err != nil {
		log.Printf("read peer=%s not found", recipientKey)
		return model.ReadChunkResult{}, ErrNotFound
	}

	msg := sign.ReadPayload(fileID)
	if err := verifyPeerSignature(recipient, req.Signature, msg); err != nil {
		return model.ReadChunkResult{}, err
	}

	result, err := s.db.ExecContext(ctx,
		`UPDATE chunks SET readed = 1, updated_at = $1 WHERE file_id = $2 AND recipient_id = $3
		    AND ((persist = 1 AND ttl <= 0) OR created_at + ttl > $1)`,
		time.Now().Unix(), fileID, recipientKey)
	if err != nil {
		return model.ReadChunkResult{}, fmt.Errorf("update readed: %w", err)
	}
	if n, err := result.RowsAffected(); err != nil {
		return model.ReadChunkResult{}, err
	} else if n == 0 {
		return model.ReadChunkResult{}, ErrChunkNotFound
	}

	return model.ReadChunkResult{Valid: true}, nil
}

func (s *dbStore) DeleteExpiredChunks(ctx context.Context) (int64, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `DELETE FROM chunks
		WHERE (persist = 0 OR ttl > 0) AND created_at + ttl <= $1`, time.Now().Unix())
	if err != nil {
		return 0, fmt.Errorf("delete expired chunks: %w", err)
	}
	n, err := result.RowsAffected()
	if err != nil {
		return 0, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM chunk_reports WHERE NOT EXISTS (
		SELECT 1 FROM chunks WHERE chunks.file_id = chunk_reports.file_id AND chunks.chunk_index = chunk_reports.chunk_index
			AND chunks.holder_peer_id = chunk_reports.reporter_id)`); err != nil {
		return 0, fmt.Errorf("delete expired reports: %w", err)
	}
	return n, tx.Commit()
}

func (s *dbStore) Close() error {
	return s.db.Close()
}
