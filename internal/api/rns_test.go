package api

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"net/http/httptest"
	"testing"

	"github.com/killbane1232/muninn/internal/model"
	"github.com/killbane1232/muninn/internal/store"
)

type unavailablePeerStore struct{ store.Store }

func (unavailablePeerStore) Get(context.Context, string) (model.Peer, error) {
	return model.Peer{}, context.DeadlineExceeded
}

func TestRNSRegistrationBinding(t *testing.T) {
	public, private, _ := ed25519.GenerateKey(rand.Reader)
	peer := "0123456789abcdef0123456789abcdef"
	s := &Server{store: store.NewMemory()}
	sign := func(req model.RegisterRequest) model.RegisterRequest {
		req.RNSBinding = ""
		raw, _ := json.Marshal(req)
		req.RNSBinding = base64.StdEncoding.EncodeToString(ed25519.Sign(private, append([]byte("huginn/rns-registration/v1\n"), raw...)))
		return req
	}
	check := func(caller string, req model.RegisterRequest) error {
		raw, _ := json.Marshal(req)
		return s.authorizeRNS(caller, httptest.NewRequest("POST", "/api/v1/peers", nil), raw)
	}
	req := sign(model.RegisterRequest{ID: peer, Login: "alice", SignatureKey: base64.StdEncoding.EncodeToString(public), EncryptionKey: "encryption-key"})
	if err := check(peer, req); err != nil {
		t.Fatal(err)
	}
	if err := check("other-endpoint", req); err == nil {
		t.Fatal("accepted wrong endpoint")
	}
	forged := req
	forged.EncryptionKey = "attacker"
	if err := check(peer, forged); err == nil {
		t.Fatal("accepted modified registration")
	}
	if err := s.store.Upsert(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	public, private, _ = ed25519.GenerateKey(rand.Reader)
	forged = req
	forged.SignatureKey = base64.StdEncoding.EncodeToString(public)
	if err := check(peer, sign(forged)); err == nil {
		t.Fatal("replaced signing key")
	}
	fake := true
	group := model.RegisterRequest{ID: "15b27a5c-ed6e-4587-80f7-5115405bfa6b", Login: "group", SignatureKey: base64.StdEncoding.EncodeToString(public), Fake: &fake}
	if err := check(peer, sign(group)); err != nil {
		t.Fatal(err)
	}
	group.ID = "fedcba9876543210fedcba9876543210"
	if err := check(peer, sign(group)); err == nil {
		t.Fatal("group occupied endpoint namespace")
	}
	s.store = unavailablePeerStore{}
	if err := check(peer, req); err == nil {
		t.Fatal("failed directory lookup was treated as a new peer")
	}
}

func TestRNSMutationsRequireEndpointOwnership(t *testing.T) {
	s := &Server{store: store.NewMemory()}
	for _, method := range []string{"POST", "DELETE"} {
		path := "/api/v1/peers/victim"
		if method == "POST" {
			path += "/heartbeat"
		}
		if err := s.authorizeRNS("attacker", httptest.NewRequest(method, path, nil), nil); err == nil {
			t.Fatal("accepted mutation", path)
		}
	}
	if err := s.authorizeRNS("attacker", httptest.NewRequest("POST", "/api/v1/peers/source/chunk-reports", nil), []byte(`{"reporter_id":"victim"}`)); err == nil {
		t.Fatal("accepted forged reporter")
	}
}

func TestRNSDirectoryRoutes(t *testing.T) {
	s := &Server{store: store.NewMemory(), inbox: newInboxHub()}
	mux := s.routes()
	for _, tc := range []struct {
		method, path string
		want         int
	}{
		{"GET", "/health", 200},
		{"GET", "/api/v1/peers", 200},
		{"GET", "/api/v1/peers/best/thick", 200},
		{"GET", "/api/v1/recipient/chunks?recipient_id=test", 200},
		{"GET", "/api/v1/ws", 404},
		{"GET", "/api/v1/peers/test/signals", 404},
		{"POST", "/api/v1/peers/test/signals", 404},
		{"POST", "/api/v1/mesh/rpc", 404},
		{"PUT", "/api/v1/peers", 405},
	} {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(tc.method, tc.path, nil))
		if rec.Code != tc.want {
			t.Errorf("%s %s: got %d, want %d", tc.method, tc.path, rec.Code, tc.want)
		}
	}
}
