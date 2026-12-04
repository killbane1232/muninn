package api

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/killbane1232/muninn/internal/model"
	"github.com/killbane1232/muninn/internal/store"
)

func TestRNSInboxLostHintConcurrentChangeAndRestart(t *testing.T) {
	public, private, _ := ed25519.GenerateKey(rand.Reader)
	peer := "0123456789abcdef0123456789abcdef"
	key := "alice:" + base64.StdEncoding.EncodeToString(public)
	s := &Server{store: store.NewMemory(), inbox: newInboxHub()}
	if err := s.store.Upsert(context.Background(), model.RegisterRequest{ID: peer, Login: "alice", SignatureKey: base64.StdEncoding.EncodeToString(public)}); err != nil {
		t.Fatal(err)
	}
	proof := base64.StdEncoding.EncodeToString(ed25519.Sign(private, []byte("huginn/inbox/v1\n"+peer+"\n"+key)))
	watch := func(req inboxRequest, want int) (string, []string) {
		t.Helper()
		body, _ := json.Marshal(req)
		r := httptest.NewRequest("POST", "/api/v1/inbox/watch", bytes.NewReader(body))
		r.RemoteAddr = peer
		w := httptest.NewRecorder()
		s.watchInboxAuthenticated(w, r)
		if w.Code != want {
			t.Fatalf("status %d: %s", w.Code, w.Body)
		}
		var result struct {
			Cursor  string   `json:"cursor"`
			Changed []string `json:"changed"`
		}
		if want == 200 {
			if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
				t.Fatal(err)
			}
		}
		return result.Cursor, result.Changed
	}
	subscribe := inboxRequest{Recipients: []inboxRecipient{{Key: key, Proof: proof}}}
	cursor, keys := watch(subscribe, 200)
	if len(keys) != 1 {
		t.Fatal("initial subscription must reconcile")
	}
	_, keys = watch(inboxRequest{Cursor: cursor}, 200)
	if len(keys) != 0 {
		t.Fatal("idle watch fetched unchanged inbox")
	}
	// Drop every push. The next watch still discovers the committed change.
	s.inbox.changed(key)
	next, keys := watch(inboxRequest{Cursor: cursor}, 200)
	if len(keys) != 1 || next == cursor {
		t.Fatal("lost hint lost metadata")
	}
	// A second update races with processing the first response. An old ACK
	// must not clear the newer generation.
	s.inbox.changed(key)
	next, keys = watch(inboxRequest{Cursor: next}, 200)
	if len(keys) != 1 {
		t.Fatal("old ACK cleared a concurrent update")
	}
	_, keys = watch(inboxRequest{Cursor: next}, 200)
	if len(keys) != 0 {
		t.Fatal("completed scan was not acknowledged")
	}
	s.inbox = newInboxHub()
	watch(inboxRequest{Cursor: next}, http.StatusConflict)
	restarted, keys := watch(subscribe, 200)
	if restarted == cursor || len(keys) != 1 {
		t.Fatal("server restart skipped reconciliation")
	}
	s.inbox.watchers[peer].expires = time.Now().Add(-time.Second)
	watch(inboxRequest{Cursor: restarted}, http.StatusConflict)
	renewed, _ := watch(subscribe, 200)
	_, keys = watch(inboxRequest{Cursor: restarted}, 200)
	if renewed == restarted || len(keys) != 1 {
		t.Fatal("late ACK cleared the renewed subscription")
	}
	watch(inboxRequest{Recipients: []inboxRecipient{{Key: key, Proof: "forged"}}}, http.StatusForbidden)
	// Neither plain HTTP nor an attacker-controlled RemoteAddr enables it.
	w := httptest.NewRecorder()
	r := httptest.NewRequest("POST", "/api/v1/inbox/watch", nil)
	r.RemoteAddr = peer
	s.watchInbox(w, r)
	if w.Code != http.StatusNotFound {
		t.Fatal("accepted unauthenticated transport")
	}
}

func TestRNSInboxGroupWatchIsScopedAndCoalesced(t *testing.T) {
	h := newInboxHub()
	h.watchers["a"] = &inboxSubscription{recipients: map[string]bool{"group": true}, dirty: map[string]bool{}, expires: time.Now().Add(time.Minute)}
	h.watchers["b"] = &inboxSubscription{recipients: map[string]bool{"private": true}, dirty: map[string]bool{}, expires: time.Now().Add(time.Minute)}
	for i := 0; i < 100; i++ {
		h.changed("group")
	}
	if len(h.watchers["a"].dirty) != 1 || len(h.watchers["b"].dirty) != 0 || len(h.wake) != 1 {
		t.Fatal("hints were not scoped/coalesced")
	}
}
