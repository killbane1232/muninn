package store

import (
	"context"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/killbane1232/muninn/internal/model"
	"github.com/killbane1232/muninn/internal/sign"
)

const defaultTTL = 300

// MemoryStore — потокобезопасное in-memory хранилище.
type MemoryStore struct {
	mu      sync.RWMutex
	peers   map[string]model.Peer
	logins  map[string][]string
	chunks  map[placement]*model.ChunkRecord
	reports map[reportKey]struct{}
}

func (s *MemoryStore) Ready(ctx context.Context) error { return ctx.Err() }

func NewMemory() *MemoryStore {
	return &MemoryStore{
		peers:   make(map[string]model.Peer),
		logins:  make(map[string][]string),
		chunks:  make(map[placement]*model.ChunkRecord),
		reports: make(map[reportKey]struct{}),
	}
}

func (s *MemoryStore) Upsert(_ context.Context, req model.RegisterRequest) error {
	id := strings.TrimSpace(req.ID)
	if id == "" {
		return ErrInvalidPeer
	}

	ttl := req.TTLSeconds
	if ttl <= 0 {
		ttl = defaultTTL
	}

	now := time.Now().UTC()
	peer := model.Peer{
		ID:            id,
		Login:         strings.TrimSpace(req.Login),
		EncryptionKey: strings.TrimSpace(req.EncryptionKey),
		SignatureKey:  strings.TrimSpace(req.SignatureKey),
		LastSeen:      now,
		TTLSeconds:    ttl,
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if existing, ok := s.peers[id]; ok {
		peer.QualityScore = existing.QualityScore
		peer.Quality = existing.Quality
		peer.PeerFlag = existing.PeerFlag
		if req.PeerFlag != "" {
			peer.PeerFlag = req.PeerFlag
		}
		peer.Fake = existing.Fake
		if req.Fake != nil {
			peer.Fake = *req.Fake
		}
		if peer.Login == "" {
			peer.Login = existing.Login
		}
		if peer.EncryptionKey == "" {
			peer.EncryptionKey = existing.EncryptionKey
		}
		if peer.SignatureKey == "" {
			peer.SignatureKey = existing.SignatureKey
		}
		s.logins[existing.Key()] = removeID(s.logins[existing.Key()], id)
	} else {
		peer.QualityScore = InitialQualityScore
		peer.PeerFlag = req.PeerFlag
		if req.Fake != nil {
			peer.Fake = *req.Fake
		}
	}

	s.logins[peer.Key()] = append(s.logins[peer.Key()], id)
	s.peers[id] = peer
	return nil
}

func (s *MemoryStore) Get(_ context.Context, id string) (model.Peer, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	peer, ok := s.peers[id]
	if !ok || s.isExpired(peer, time.Now().UTC()) {
		return model.Peer{}, ErrNotFound
	}
	return peer, nil
}

func (s *MemoryStore) GetByKey(_ context.Context, login string, signature string) ([]model.Peer, error) {
	login = strings.TrimSpace(login)
	signature = strings.TrimSpace(signature)
	if login == "" || signature == "" {
		return nil, ErrInvalidKey
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	ids, ok := s.logins[login+":"+signature]
	if !ok {
		return nil, ErrNotFound
	}
	now := time.Now().UTC()
	var out []model.Peer
	for _, id := range ids {
		peer, ok := s.peers[id]
		if !ok || s.isExpired(peer, now) {
			continue
		}
		out = append(out, peer)
	}
	if out == nil {
		return nil, ErrNotFound
	}
	return out, nil
}

func (s *MemoryStore) Delete(_ context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	peer, ok := s.peers[id]
	if !ok {
		return ErrNotFound
	}
	s.logins[peer.Key()] = removeID(s.logins[peer.Key()], id)
	delete(s.peers, id)
	return nil
}

func (s *MemoryStore) List(_ context.Context) ([]model.Peer, error) {
	now := time.Now().UTC()
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]model.Peer, 0, len(s.peers))
	for _, peer := range s.peers {
		if !s.isExpired(peer, now) && !peer.Fake {
			out = append(out, peer)
		}
	}
	return out, nil
}

func (s *MemoryStore) Heartbeat(_ context.Context, id string, ttlSeconds int) (model.Peer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	peer, ok := s.peers[id]
	if !ok {
		return model.Peer{}, ErrNotFound
	}

	if ttlSeconds > 0 {
		peer.TTLSeconds = ttlSeconds
	}
	peer.LastSeen = time.Now().UTC()
	s.peers[id] = peer
	return peer, nil
}

func topPeers(active []model.Peer, n int) []model.Peer {
	sort.Slice(active, func(i, j int) bool {
		a, b := EffectiveScore(active[i]), EffectiveScore(active[j])
		if a == b {
			return active[i].ID < active[j].ID
		}
		return a > b
	})
	return active[:min(n, len(active))]
}

func (s *MemoryStore) GetBestPeers(_ context.Context, n int) ([]model.Peer, error) {
	if n <= 0 {
		return []model.Peer{}, nil
	}

	now := time.Now().UTC()
	s.mu.RLock()
	defer s.mu.RUnlock()

	active := make([]model.Peer, 0, len(s.peers))
	for _, peer := range s.peers {
		if !s.isExpired(peer, now) && !peer.Fake {
			active = append(active, peer)
		}
	}

	return topPeers(active, n), nil
}

func (s *MemoryStore) isExpired(peer model.Peer, now time.Time) bool {
	ttl := peer.TTLSeconds
	if ttl <= 0 {
		ttl = defaultTTL
	}
	return now.Sub(peer.LastSeen) >= time.Duration(ttl)*time.Second
}

func copyStrings(in []string) []string {
	out := make([]string, 0, len(in))
	for _, a := range in {
		a = strings.TrimSpace(a)
		if a != "" {
			out = append(out, a)
		}
	}
	return out
}

func (s *MemoryStore) SetChunkHash(ctx context.Context, fileID string, chunkIndex int, req model.RegisterChunkRequest) error {
	return s.SetChunkHashes(ctx, fileID, singleChunk(chunkIndex, req))
}

func (s *MemoryStore) SetChunkHashes(ctx context.Context, fileID string, entries []model.RegisterChunkBatchEntry) error {
	batch, err := prepareChunks(ctx, s, fileID, entries)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().Unix()
	for _, e := range batch {
		if e.renewOnly {
			old := s.chunks[placementOf(e.ChunkRecord)]
			if old == nil || !old.Persist || !liveChunk(old, now) {
				return ErrNotFound
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, e := range batch {
		key := placementOf(e.ChunkRecord)
		old := s.chunks[key]
		if old != nil {
			extend := e.holder && e.Persist && old.Persist && e.TTL != old.TTL &&
				now+int64(e.TTL) > old.CreatedAt+int64(old.TTL)
			if liveChunk(old, now) && !extend {
				continue
			}
			e.Confirmed, e.Readed = old.Confirmed, old.Readed
		}
		e.CreatedAt, e.UpdatedAt = now, now
		s.chunks[key] = &e.ChunkRecord
	}
	return nil
}

func (s *MemoryStore) ReportChunk(ctx context.Context, sourcePeerID string, req model.ChunkReportRequest) (model.ChunkReportResult, error) {
	k, err := verifyReport(ctx, s, sourcePeerID, req)
	if err != nil {
		return model.ChunkReportResult{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	var expected string
	for _, entry := range s.chunks {
		if entry.FileID == k.fileID && entry.ChunkIndex == k.index && entry.PeerID == k.reporter && liveChunk(entry, now.Unix()) {
			if entry.Hash == k.hash {
				expected = k.hash
				break
			}
			if expected == "" || entry.Hash < expected {
				expected = entry.Hash
			}
		}
	}
	if expected == "" {
		return model.ChunkReportResult{}, ErrChunkNotFound
	}
	peer, ok := s.peers[k.source]
	if !ok || s.isExpired(peer, now) {
		return model.ChunkReportResult{}, ErrNotFound
	}
	valid := k.hash == expected
	delta := 0
	if _, seen := s.reports[k]; !seen {
		if valid {
			delta = QualityPointsValid
			peer.Quality.ValidReports++
		} else {
			delta = QualityPointsInvalid
			peer.Quality.InvalidReports++
		}
		peer.QualityScore += delta
		s.peers[k.source] = peer
		s.reports[k] = struct{}{}
	}
	return model.ChunkReportResult{
		Valid: valid, ExpectedHash: expected, ReportedHash: k.hash, Delta: delta, Peer: peer,
	}, nil
}

func (s *MemoryStore) ConfirmChunk(ctx context.Context, req model.ConfirmChunkRequest) (model.ConfirmChunkResult, error) {
	recipientKey := strings.TrimSpace(req.RecipientID)
	fileID := strings.TrimSpace(req.FileID)
	confirmed := normalizeHash(req.Hash)

	if recipientKey == "" || fileID == "" || confirmed == "" || !validHashFormat(confirmed) || req.ChunkIndex < 0 ||
		strings.TrimSpace(req.Signature) == "" {
		return model.ConfirmChunkResult{}, ErrInvalidChunk
	}

	recipient, err := signingUser(ctx, s, recipientKey)
	if err != nil {
		return model.ConfirmChunkResult{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	msg := sign.ConfirmedPayload(fileID, req.ChunkIndex, confirmed)
	if err := verifyPeerSignature(recipient, req.Signature, msg); err != nil {
		return model.ConfirmChunkResult{}, err
	}

	now := time.Now().Unix()
	var entry *model.ChunkRecord
	for _, r := range s.chunks {
		if r.FileID == fileID && r.ChunkIndex == req.ChunkIndex && r.RecipientID == recipientKey && liveChunk(r, now) {
			if r.Hash == confirmed {
				entry = r
				break
			}
			if entry == nil || r.Hash < entry.Hash {
				entry = r
			}
		}
	}
	if entry == nil {
		return model.ConfirmChunkResult{}, ErrChunkNotFound
	}

	senderPeer, ok := s.peerByKey(entry.SenderID)
	if !ok {
		return model.ConfirmChunkResult{}, ErrNotFound
	}

	valid := confirmed == entry.Hash
	delta := QualityPointsInvalid
	if valid {
		delta = 0
		for _, r := range s.chunks {
			if r.FileID == fileID && r.ChunkIndex == req.ChunkIndex && r.RecipientID == recipientKey &&
				r.Hash == confirmed && !r.Confirmed && liveChunk(r, now) {
				r.Confirmed = true
				r.UpdatedAt = now
				delta = QualityPointsValid
			}
		}
		if delta != 0 {
			senderPeer.Quality.ValidReports++
		}
	} else {
		senderPeer.Quality.InvalidReports++
	}
	if delta != 0 {
		senderPeer.QualityScore += delta
		s.peers[senderPeer.ID] = senderPeer
	}

	return model.ConfirmChunkResult{
		Valid:         valid,
		ExpectedHash:  entry.Hash,
		ConfirmedHash: confirmed,
		Delta:         delta,
		Peer:          senderPeer,
	}, nil
}

func (s *MemoryStore) ReadChunk(ctx context.Context, req model.ReadChunkRequest) (model.ReadChunkResult, error) {
	recipientKey := strings.TrimSpace(req.RecipientID)
	fileID := strings.TrimSpace(req.FileID)

	if fileID == "" || strings.TrimSpace(req.Signature) == "" {
		return model.ReadChunkResult{}, ErrInvalidChunk
	}

	recipient, err := signingUser(ctx, s, recipientKey)
	if err != nil {
		return model.ReadChunkResult{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	msg := sign.ReadPayload(fileID)
	if err := verifyPeerSignature(recipient, req.Signature, msg); err != nil {
		return model.ReadChunkResult{}, err
	}

	marked := false
	now := time.Now().Unix()
	for _, r := range s.chunks {
		if r.RecipientID == recipientKey && r.FileID == fileID && liveChunk(r, now) {
			r.Readed = true
			r.UpdatedAt = now
			marked = true
		}
	}

	if !marked {
		return model.ReadChunkResult{}, ErrChunkNotFound
	}

	return model.ReadChunkResult{Valid: true}, nil
}

func (s *MemoryStore) GetChunksByRecipient(_ context.Context, recipientID string, dateFrom int64) ([]model.ChunkRecord, error) {
	recipientID = strings.TrimSpace(recipientID)
	if recipientID == "" {
		return nil, ErrInvalidChunk
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	now := time.Now().Unix()
	records := []model.ChunkRecord{}
	for _, entry := range s.chunks {
		if entry.RecipientID == recipientID && entry.UpdatedAt >= dateFrom && liveChunk(entry, now) {
			records = append(records, *entry)
		}
	}
	return records, nil
}

func (s *MemoryStore) GetChunksByFileID(_ context.Context, fileID string) ([]model.ChunkRecord, error) {
	fileID = strings.TrimSpace(fileID)
	if fileID == "" {
		return nil, ErrInvalidChunk
	}

	s.mu.RLock()
	defer s.mu.RUnlock()
	now := time.Now().Unix()
	records := []model.ChunkRecord{}
	for _, entry := range s.chunks {
		if entry.FileID == fileID && liveChunk(entry, now) {
			records = append(records, *entry)
		}
	}
	return records, nil
}

func (s *MemoryStore) GetBestThickPeers(_ context.Context, n int) ([]model.Peer, error) {
	if n <= 0 {
		return []model.Peer{}, nil
	}

	now := time.Now().UTC()
	s.mu.RLock()
	defer s.mu.RUnlock()

	active := make([]model.Peer, 0, len(s.peers))
	for _, peer := range s.peers {
		if s.isExpired(peer, now) || peer.Fake {
			continue
		}
		if peer.PeerFlag == model.PeerFlagThick || peer.PeerFlag == model.PeerFlagVeryThick {
			active = append(active, peer)
		}
	}

	return topPeers(active, n), nil
}

func (s *MemoryStore) DeleteExpiredChunks(_ context.Context) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().Unix()
	var deleted int64
	type location struct {
		fileID string
		index  int
		peer   string
	}
	kept := make(map[location]bool)
	for key, entry := range s.chunks {
		if !liveChunk(entry, now) {
			deleted++
			delete(s.chunks, key)
		} else if len(s.reports) > 0 {
			kept[location{entry.FileID, entry.ChunkIndex, entry.PeerID}] = true
		}
	}
	for k := range s.reports {
		if !kept[location{k.fileID, k.index, k.reporter}] {
			delete(s.reports, k)
		}
	}
	return deleted, nil
}

// SetPeerScore sets the quality score for a peer. Exported for testing.
func (s *MemoryStore) SetPeerScore(id string, score int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.peers[id]
	if !ok {
		return ErrNotFound
	}
	p.QualityScore = score
	s.peers[id] = p
	return nil
}

func removeID(ids []string, id string) []string {
	for i, v := range ids {
		if v == id {
			return append(ids[:i], ids[i+1:]...)
		}
	}
	return ids
}

func (s *MemoryStore) peerByKey(key string) (model.Peer, bool) {
	for _, peer := range s.peers {
		if peer.Key() == key && !s.isExpired(peer, time.Now().UTC()) {
			return peer, true
		}
	}
	return model.Peer{}, false
}
