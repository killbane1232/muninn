package api

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"testing"

	"github.com/killbane1232/muninn/internal/model"
	"github.com/killbane1232/muninn/internal/rnsnet"
	"github.com/killbane1232/muninn/internal/sign"
	"github.com/killbane1232/muninn/internal/store"
)

func TestRNSChunkCommitAndHolderRenewal(t *testing.T) {
	s := &Server{store: store.NewMemory(), inbox: newInboxHub()}
	dispatch := rnsnet.APIHandler(t.Context(), s.routes(), s.authorizeRNS)
	call := func(caller, method, uri string, body any, status int) []byte {
		t.Helper()
		payload, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(struct {
			Method, URI string
			Body        []byte
		}{method, uri, payload})
		if err != nil {
			t.Fatal(err)
		}
		raw, err = dispatch(caller, raw)
		if err != nil {
			t.Fatal(err)
		}
		var response struct {
			Status int
			Body   []byte
		}
		if err := json.Unmarshal(raw, &response); err != nil || response.Status != status {
			t.Fatalf("%s %s: %d %s, err=%v", method, uri, response.Status, response.Body, err)
		}
		return response.Body
	}
	const senderID = "0123456789abcdef0123456789abcdef"
	const holderID = "0123456789abcdef0123456789abcdea"
	const uri = "/api/v1/files/shared/chunks"
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	sender := model.RegisterRequest{ID: senderID, Login: "alice", SignatureKey: sign.PublicKeyBase64(pub)}
	raw, _ := json.Marshal(sender)
	sender.RNSBinding = sign.Sign(key, append([]byte("huginn/rns-registration/v1\n"), raw...))
	call(senderID, "POST", "/api/v1/peers", sender, 200)
	file := model.RegisterChunkBatchEntry{
		Hash: "0123456789abcdef", SenderID: "alice:" + sender.SignatureKey, PeerID: holderID, Persist: true, TTL: 120,
	}
	file.Signature = sign.Sign(key, sign.ExpectedPayload("shared", 0, file.Hash))
	message := file
	message.ChunkIndex, message.Persist, message.RecipientID, message.TTL = 1, false, "bob", 0
	batch := model.RegisterChunkBatchRequest{Chunks: []model.RegisterChunkBatchEntry{message, file}}
	call(senderID, "POST", uri, batch, 401)
	if got := s.inbox.revision; got != 0 {
		t.Fatalf("failed batch woke inbox, revision %d", got)
	}
	checkFile := func(count, ttl int) {
		t.Helper()
		var rows []model.ChunkRecord
		if err := json.Unmarshal(call(holderID, "GET", uri+"?offset=0", nil, 200), &rows); err != nil {
			t.Fatal(err)
		}
		if len(rows) != count || count > 0 && (rows[0].ChunkIndex != 0 || rows[0].TTL != ttl || rows[0].RecipientID != "") {
			t.Fatalf("unexpected placements: %+v", rows)
		}
		if count == 2 && rows[1].TTL != 86400 {
			t.Fatalf("unexpected message TTL: %d", rows[1].TTL)
		}
	}
	checkFile(0, 0)
	batch.Chunks[0].Signature = sign.Sign(key, sign.ExpectedPayload("shared", 1, message.Hash))
	call(senderID, "POST", uri, batch, 204)
	if got := s.inbox.revision; got != 1 {
		t.Fatalf("expected one committed inbox hint, got %d", got)
	}
	call(senderID, "POST", uri, batch, 204)
	checkFile(2, 120)
	file.TTL = 240
	call(senderID, "PUT", uri+"/0", file, 204)
	checkFile(2, 120)
	call(senderID, "DELETE", "/api/v1/peers/"+senderID, nil, 204)
	call(holderID, "PUT", uri+"/0", file, 204)
	checkFile(2, 240)
	file.TTL = 0
	call(holderID, "POST", uri, model.RegisterChunkBatchRequest{Chunks: []model.RegisterChunkBatchEntry{file}}, 204)
	checkFile(2, 31_536_000)
}
