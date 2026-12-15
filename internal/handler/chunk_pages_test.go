package handler

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/killbane1232/muninn/internal/model"
	"github.com/killbane1232/muninn/internal/rnsnet"
	"github.com/killbane1232/muninn/internal/store"
)

type chunkPageStore struct {
	store.Store
	rows []model.ChunkRecord
}

func (s chunkPageStore) GetChunksByFileID(_ context.Context, _ string) ([]model.ChunkRecord, error) {
	return slices.Clone(s.rows), nil
}

type localChunkRPC struct{ handler rnsnet.Handler }

func (s localChunkRPC) Call(_ context.Context, _ string, path string, data []byte) ([]byte, error) {
	if path != "/muninn/v1" {
		return nil, fmt.Errorf("unexpected path %s", path)
	}
	result, err := s.handler("test", data)
	if len(result) > rnsnet.MaxPayload {
		return nil, fmt.Errorf("response exceeds wire limit")
	}
	return result, err
}

func TestChunkPagesOverRNS(t *testing.T) {
	// 8 MiB with two holders per 1 KiB chunk.
	const count = (8 << 20) / 1024
	st := chunkPageStore{}
	for index := range count {
		for holder := range 2 {
			st.rows = append(st.rows, model.ChunkRecord{FileID: "01234567-1234-1234-1234-0123456789ab", ChunkIndex: index, PeerID: fmt.Sprintf("%032x", holder), SenderID: "alice:" + strings.Repeat("a", 44), Hash: strings.Repeat("b", 64), TTL: 3600, Persist: true})
		}
	}
	pb := &Phonebook{Store: st}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/files/{file_id}/chunks", pb.GetChunksByFileID)
	rpc := localChunkRPC{rnsnet.APIHandler(t.Context(), mux, nil)}
	client := http.Client{Transport: rnsnet.HTTPTransport{Network: rpc}}
	var all []model.ChunkRecord
	var version string
	for {
		resp, err := client.Get("rns://0123456789abcdef0123456789abcdef/api/v1/files/file/chunks?offset=" + strconv.Itoa(len(all)))
		if err != nil {
			t.Fatal(err)
		}
		var page []model.ChunkRecord
		err = json.NewDecoder(resp.Body).Decode(&page)
		resp.Body.Close()
		if err != nil || len(page) == 0 || resp.StatusCode != 200 {
			t.Fatalf("invalid page %d: %v", resp.StatusCode, err)
		}
		if version == "" {
			version = resp.Header.Get("ETag")
		}
		if version == "" || version != resp.Header.Get("ETag") {
			t.Fatal("unstable version")
		}
		all = append(all, page...)
		next := resp.Header.Get("X-Muninn-Next-Offset")
		if next == "" {
			break
		}
		if next != strconv.Itoa(len(all)) {
			t.Fatal("invalid offset")
		}
		slices.Reverse(st.rows)
	}
	if len(all) != 2*count {
		t.Fatalf("lost records: %d", len(all))
	}
	for i, r := range all {
		if r.ChunkIndex != i/2 || r.PeerID != fmt.Sprintf("%032x", i%2) {
			t.Fatalf("unexpected row %d", i)
		}
	}
}

func TestChunkPagesOptIn(t *testing.T) {
	rows := make([]model.ChunkRecord, 5000)
	w := httptest.NewRecorder()
	writeChunkRecords(w, httptest.NewRequest(http.MethodGet, "/chunks", nil), rows)
	var got []model.ChunkRecord
	if json.Unmarshal(w.Body.Bytes(), &got) != nil || len(got) != len(rows) || w.Header().Get("X-Muninn-Next-Offset") != "" {
		t.Fatal("legacy response truncated")
	}
	for _, offset := range []string{"-1", "bad", "5001"} {
		w := httptest.NewRecorder()
		writeChunkRecords(w, httptest.NewRequest(http.MethodGet, "/chunks?offset="+offset, nil), rows)
		if w.Code != http.StatusBadRequest {
			t.Fatalf("invalid offset %s accepted", offset)
		}
	}
}
