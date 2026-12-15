package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/killbane1232/muninn/internal/model"
	"github.com/killbane1232/muninn/internal/sign"
)

const selectActivePeers = `
SELECT
id, login, encryption_key, signature_key,
last_seen, ttl_seconds, quality_score, quality_valid, quality_invalid,
peer_flag, is_fake FROM peers
WHERE last_seen + CASE WHEN ttl_seconds > 0 THEN ttl_seconds ELSE $1 END > $2
`

func (s *dbStore) Upsert(ctx context.Context, req model.RegisterRequest) error {
	id := strings.TrimSpace(req.ID)
	encKey := strings.TrimSpace(req.EncryptionKey)
	sigKey := strings.TrimSpace(req.SignatureKey)
	login := strings.TrimSpace(req.Login)
	key := login + ":" + sigKey

	if id == "" {
		return ErrInvalidPeer
	}

	ttl := req.TTLSeconds
	if ttl <= 0 {
		ttl = defaultTTL
	}

	now := time.Now().UTC()
	nowUnix := now.Unix()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback()

	var existingQualityScore int
	var existingQualityValid, existingQualityInvalid int
	var existingLogin, existingEncKey, existingSigKey string

	err = tx.QueryRowContext(ctx,
		`SELECT quality_score, quality_valid, quality_invalid, login, encryption_key, signature_key FROM peers WHERE id = $1`, id,
	).Scan(&existingQualityScore, &existingQualityValid, &existingQualityInvalid, &existingLogin, &existingEncKey, &existingSigKey)

	isNew := false
	if err == sql.ErrNoRows {
		isNew = true
		existingQualityScore = InitialQualityScore
	} else if err != nil {
		return fmt.Errorf("select peer: %w", err)
	}

	if encKey == "" {
		encKey = existingEncKey
	}
	if sigKey == "" {
		sigKey = existingSigKey
	}
	if login == "" {
		login = existingLogin
	}
	key = login + ":" + sigKey

	peerFlag := string(req.PeerFlag)
	// Both SQL backends store is_fake as INTEGER; pgx does not encode bools
	// as int4. Keep nil handling below so omitted updates preserve the flag.
	fake := 0
	if req.Fake != nil && *req.Fake {
		fake = 1
	}

	if isNew {
		_, err = tx.ExecContext(ctx,
			`INSERT INTO peers (
			id, encryption_key, signature_key, 
			last_seen, ttl_seconds, quality_score, quality_valid, 
			quality_invalid, peer_flag, is_fake, key, login)
			 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)`,
			id, encKey, sigKey, nowUnix, ttl,
			InitialQualityScore, 0, 0, peerFlag, fake, key, login,
		)
	} else {
		if req.Fake == nil {
			_, err = tx.ExecContext(ctx,
				`UPDATE peers SET
					encryption_key = $1,
					signature_key = $2,
					login = $3,
					key = $4,
					last_seen = $5,
					ttl_seconds = $6,
					peer_flag = CASE WHEN $8 = '' THEN peer_flag ELSE $8 END
				 WHERE id = $7`,
				encKey, sigKey, login, key, nowUnix, ttl, id, peerFlag,
			)
		} else {
			_, err = tx.ExecContext(ctx,
				`UPDATE peers SET
					encryption_key = $1,
					signature_key = $2,
					login = $3,
					key = $4,
					last_seen = $5,
					ttl_seconds = $6,
					peer_flag = CASE WHEN $8 = '' THEN peer_flag ELSE $8 END,
					is_fake = $9
				 WHERE id = $7`,
				encKey, sigKey, login, key, nowUnix, ttl, id, peerFlag, fake,
			)
		}
	}
	if err != nil {
		return fmt.Errorf("upsert peer: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit: %w", err)
	}

	return nil
}

func (s *dbStore) Get(ctx context.Context, id string) (model.Peer, error) {
	return s.getPeerByID(ctx, strings.TrimSpace(id))
}

func (s *dbStore) getPeerByID(ctx context.Context, id string) (model.Peer, error) {
	return s.queryPeerByID(ctx, s.db, id)
}

func (s *dbStore) queryPeerByID(ctx context.Context, db interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, id string) (model.Peer, error) {
	if id == "" {
		return model.Peer{}, ErrInvalidPeer
	}

	peer, err := scanPeer(db.QueryRowContext(ctx, selectActivePeers+` AND id = $3`, defaultTTL, time.Now().Unix(), id))
	if errors.Is(err, sql.ErrNoRows) {
		return model.Peer{}, ErrNotFound
	}
	return peer, err
}

func scanPeer(row interface{ Scan(...any) error }) (model.Peer, error) {
	var peer model.Peer
	var lastSeen int64
	if err := row.Scan(&peer.ID, &peer.Login, &peer.EncryptionKey, &peer.SignatureKey,
		&lastSeen, &peer.TTLSeconds, &peer.QualityScore, &peer.Quality.ValidReports,
		&peer.Quality.InvalidReports, &peer.PeerFlag, &peer.Fake); err != nil {
		return model.Peer{}, fmt.Errorf("scan peer: %w", err)
	}
	peer.LastSeen = time.Unix(lastSeen, 0).UTC()
	return peer, nil
}

// Select every field in one snapshot. A failed scan or an interrupted cursor
// must not look like a shorter (or empty) list of available peers.
func (s *dbStore) queryPeers(ctx context.Context, clause string, args ...any) ([]model.Peer, error) {
	params := append([]any{defaultTTL, time.Now().Unix()}, args...)
	rows, err := s.db.QueryContext(ctx, selectActivePeers+clause, params...)
	if err != nil {
		return nil, fmt.Errorf("query peers: %w", err)
	}
	defer rows.Close()
	out := []model.Peer{}
	for rows.Next() {
		peer, err := scanPeer(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, peer)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read peers: %w", err)
	}
	return out, nil
}

func (s *dbStore) GetByKey(ctx context.Context, login, signature string) ([]model.Peer, error) {
	login = strings.TrimSpace(login)
	signature = strings.TrimSpace(signature)
	if login == "" || signature == "" {
		return nil, ErrInvalidKey
	}
	peers, err := s.queryPeers(ctx, ` AND login = $3 AND signature_key = $4`, login, signature)
	if err != nil {
		return nil, err
	}
	if len(peers) == 0 {
		return nil, ErrNotFound
	}
	return peers, nil
}

func (s *dbStore) Delete(ctx context.Context, id string) error {
	id = strings.TrimSpace(id)
	if id == "" {
		return ErrInvalidPeer
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback()

	result, err := tx.ExecContext(ctx, `DELETE FROM peers WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("delete peer: %w", err)
	}
	n, _ := result.RowsAffected()
	if n == 0 {
		log.Printf("delete peer=%s not found", id)
		return ErrNotFound
	}

	return tx.Commit()
}

func (s *dbStore) List(ctx context.Context) ([]model.Peer, error) {
	return s.queryPeers(ctx, ` AND is_fake = 0`)
}

func (s *dbStore) Heartbeat(ctx context.Context, id string, ttlSeconds int) (model.Peer, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return model.Peer{}, ErrInvalidPeer
	}

	nowUnix := time.Now().UTC().Unix()

	result, err := s.db.ExecContext(ctx,
		`UPDATE peers SET last_seen = $1, ttl_seconds = CASE WHEN $2 > 0 THEN $2 ELSE ttl_seconds END WHERE id = $3`,
		nowUnix, ttlSeconds, id,
	)
	if err != nil {
		return model.Peer{}, fmt.Errorf("heartbeat: %w", err)
	}
	n, _ := result.RowsAffected()
	if n == 0 {
		log.Printf("heartbeat peer=%s not found", id)
		return model.Peer{}, ErrNotFound
	}
	return s.getPeerByID(ctx, id)
}

// Match EffectiveScore, including the sign of a squared negative score.
// Cast before multiplying: a normal cubic score can exceed PostgreSQL int4.
// LIMIT applies after the expiry and visibility filters and before transfer.
const orderByPeerScore = `
ORDER BY CASE peer_flag
  WHEN 'very_thick' THEN CAST(quality_score AS NUMERIC) * quality_score * quality_score
  WHEN 'thick' THEN CAST(quality_score AS NUMERIC) * quality_score *
       CASE WHEN quality_score < 0 THEN -1 ELSE 1 END
  ELSE quality_score
END DESC, id ASC LIMIT $3`

func (s *dbStore) GetBestPeers(ctx context.Context, n int) ([]model.Peer, error) {
	if n <= 0 {
		return []model.Peer{}, nil
	}
	return s.queryPeers(ctx, ` AND is_fake = 0`+orderByPeerScore, n)
}

func (s *dbStore) GetBestThickPeers(ctx context.Context, n int) ([]model.Peer, error) {
	if n <= 0 {
		return []model.Peer{}, nil
	}
	return s.queryPeers(ctx, ` AND is_fake = 0 AND peer_flag IN ('thick', 'very_thick')`+orderByPeerScore, n)
}

func (s *dbStore) SetPeerScore(id string, score int) error {
	id = strings.TrimSpace(id)
	if id == "" {
		return ErrInvalidPeer
	}

	ctx := context.Background()

	result, err := s.db.ExecContext(ctx, `UPDATE peers SET quality_score = $1 WHERE id = $2`, score, id)
	if err != nil {
		return fmt.Errorf("set peer score: %w", err)
	}
	n, _ := result.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

func verifyPeerSignature(peer model.Peer, signatureB64 string, message []byte) error {
	if peer.SignatureKey == "" {
		return ErrNoSigningKey
	}
	if err := sign.Verify(peer.SignatureKey, signatureB64, message); err != nil {
		if errors.Is(err, sign.ErrInvalidSignature) || errors.Is(err, sign.ErrInvalidKey) {
			return ErrInvalidSignature
		}
		return err
	}
	return nil
}
