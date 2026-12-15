package api

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/killbane1232/muninn/internal/model"
	"github.com/killbane1232/muninn/internal/rnsnet"
	"github.com/killbane1232/muninn/internal/store"
)

const inboxNotice = "muninn/inbox/v1"

type inboxRecipient struct {
	Key   string `json:"key"`
	Proof string `json:"proof"`
}
type inboxRequest struct {
	Cursor     string           `json:"cursor"`
	Recipients []inboxRecipient `json:"recipients,omitempty"`
}
type inboxSubscription struct {
	recipients map[string]bool
	dirty      map[string]bool
	version    uint64
	expires    time.Time
	notify     bool
}
type inboxHub struct {
	mu       sync.Mutex
	epoch    string
	revision uint64
	watchers map[string]*inboxSubscription
	wake     chan struct{}
}

func newInboxHub() *inboxHub {
	id := uuid.New()
	return &inboxHub{epoch: base64.RawURLEncoding.EncodeToString(id[:]), watchers: make(map[string]*inboxSubscription), wake: make(chan struct{}, 1)}
}

func (h *inboxHub) changed(recipient string) {
	h.mu.Lock()
	h.revision++
	for peer, sub := range h.watchers {
		if time.Now().After(sub.expires) {
			delete(h.watchers, peer)
			continue
		}
		if sub.recipients[recipient] {
			sub.dirty[recipient] = true
			sub.version = h.revision
			sub.notify = true
		}
	}
	h.mu.Unlock()
	select {
	case h.wake <- struct{}{}:
	default:
	}
}

// Every committed registration (including batch entries) invalidates watchers.
// Hints are advisory; dirty keys stay until the client acknowledges a scan.
type inboxStore struct {
	store.Store
	hub *inboxHub
}

func (s inboxStore) SetChunkHash(ctx context.Context, file string, index int, req model.RegisterChunkRequest) error {
	if err := s.Store.SetChunkHash(ctx, file, index, req); err != nil {
		return err
	}
	if recipient := strings.TrimSpace(req.RecipientID); recipient != "" {
		s.hub.changed(recipient)
	}
	return nil
}

func (s inboxStore) SetChunkHashes(ctx context.Context, file string, entries []model.RegisterChunkBatchEntry) error {
	if err := s.Store.SetChunkHashes(ctx, file, entries); err != nil {
		return err
	}
	changed := make(map[string]bool)
	for _, e := range entries {
		if recipient := strings.TrimSpace(e.RecipientID); recipient != "" && !changed[recipient] {
			s.hub.changed(recipient)
			changed[recipient] = true
		}
	}
	return nil
}

func (h *inboxHub) run(ctx context.Context, notify func(string)) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-h.wake:
		}
		// Coalesce a file's chunk registrations into one small packet per device.
		timer := time.NewTimer(200 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		h.mu.Lock()
		var peers []string
		for peer, sub := range h.watchers {
			if time.Now().After(sub.expires) {
				delete(h.watchers, peer)
				continue
			}
			if sub.notify {
				sub.notify = false
				peers = append(peers, peer)
			}
		}
		h.mu.Unlock()
		for _, peer := range peers {
			notify(peer)
		}
	}
}

func (s *Server) watchInbox(w http.ResponseWriter, r *http.Request) {
	// This endpoint is only exposed through authenticated native RNS links.
	if rnsnet.AuthenticatedPeer(r) == "" {
		http.Error(w, "RNS required", http.StatusNotFound)
		return
	}
	s.watchInboxAuthenticated(w, r)
}

func (s *Server) watchInboxAuthenticated(w http.ResponseWriter, r *http.Request) {
	var req inboxRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 256<<10)).Decode(&req); err != nil || len(req.Recipients) > 1024 {
		http.Error(w, "invalid subscription", http.StatusBadRequest)
		return
	}
	if _, err := s.store.Heartbeat(r.Context(), r.RemoteAddr, 120); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			http.Error(w, "registration required", http.StatusPreconditionRequired)
		} else {
			http.Error(w, "directory unavailable", http.StatusServiceUnavailable)
		}
		return
	}
	var keys map[string]bool
	if req.Recipients != nil {
		keys = make(map[string]bool)
		for _, recipient := range req.Recipients {
			_, key, ok := strings.Cut(recipient.Key, ":")
			public, err := base64.StdEncoding.DecodeString(key)
			proof, proofErr := base64.StdEncoding.DecodeString(recipient.Proof)
			if !ok || err != nil || proofErr != nil || len(public) != ed25519.PublicKeySize || !ed25519.Verify(public, []byte("huginn/inbox/v1\n"+r.RemoteAddr+"\n"+recipient.Key), proof) {
				http.Error(w, "invalid recipient proof", http.StatusForbidden)
				return
			}
			keys[recipient.Key] = true
		}
	}
	h := s.inbox
	h.mu.Lock()
	defer h.mu.Unlock()
	now := time.Now()
	for peer, sub := range h.watchers {
		if now.After(sub.expires) {
			delete(h.watchers, peer)
		}
	}
	sub := h.watchers[r.RemoteAddr]
	if keys != nil {
		if sub == nil && len(h.watchers) >= 4096 {
			http.Error(w, "too many subscriptions", http.StatusServiceUnavailable)
			return
		}
		// Never reuse a cursor when a subscription expires or is replaced: a
		// delayed acknowledgement must not clear a newly created subscription.
		h.revision++
		sub = &inboxSubscription{recipients: keys, dirty: make(map[string]bool), version: h.revision}
		for key := range keys {
			sub.dirty[key] = true
		}
		h.watchers[r.RemoteAddr] = sub
	} else if sub == nil {
		http.Error(w, "subscribe again", http.StatusConflict)
		return
	} else if req.Cursor == fmt.Sprintf("%s:%d", h.epoch, sub.version) {
		clear(sub.dirty)
	}
	sub.expires = now.Add(3 * time.Minute)
	changed := make([]string, 0, len(sub.dirty))
	for key := range sub.dirty {
		changed = append(changed, key)
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(struct {
		Cursor  string   `json:"cursor"`
		Changed []string `json:"changed"`
	}{fmt.Sprintf("%s:%d", h.epoch, sub.version), changed})
}
