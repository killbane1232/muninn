package api

import (
	"encoding/json"
	"net/http"
	"path/filepath"
	"strings"
	"testing"

	"github.com/killbane1232/muninn/internal/rnsnet"
	"github.com/killbane1232/muninn/internal/store"
	_ "modernc.org/sqlite"
)

func TestRNSHealthReflectsDirectoryReadiness(t *testing.T) {
	st, err := store.NewDB("sqlite", filepath.Join(t.TempDir(), "catalog.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	s := &Server{store: st, inbox: newInboxHub()}
	dispatch := rnsnet.APIHandler(t.Context(), s.routes(), s.authorizeRNS)
	check := func(method, uri, body string, want int, fragment string) {
		t.Helper()
		raw, err := json.Marshal(struct {
			Method, URI string
			Body        []byte
		}{method, uri, []byte(body)})
		if err != nil {
			t.Fatal(err)
		}
		res, err := dispatch("holder", raw)
		if err != nil {
			t.Fatal(err)
		}
		var response struct {
			Status int
			Body   []byte
		}
		if err := json.Unmarshal(res, &response); err != nil || response.Status != want || !strings.Contains(string(response.Body), fragment) {
			t.Fatalf("%s %s: %d %s %v", method, uri, response.Status, response.Body, err)
		}
	}
	for _, path := range []string{"/live", "/ready", "/health"} {
		check(http.MethodGet, path, "", 200, `"status":"ok"`)
	}
	check(http.MethodPost, "/api/v1/inbox/watch", "{}", 428, "registration required")
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/ready", "/health"} {
		check(http.MethodGet, path, "", 503, `"status":"unavailable"`)
	}
	check(http.MethodGet, "/live", "", 200, `"status":"ok"`)
	check(http.MethodPost, "/api/v1/inbox/watch", "{}", 503, "directory unavailable")
	for _, path := range []string{"/api/v1/peers", "/api/v1/peers/best", "/api/v1/peers/best/thick"} {
		check(http.MethodGet, path, "", 500, "internal error")
	}
	// Invalid requests fail before the unavailable store is accessed.
	check(http.MethodGet, "/api/v1/recipient/chunks?recipient_id=alice&date_from=broken", "", 400, "date_from")
	check(http.MethodPost, "/api/v1/peers/holder/heartbeat", "{", 400, "JSON")
}
