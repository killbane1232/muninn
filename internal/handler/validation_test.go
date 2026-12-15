package handler

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/killbane1232/muninn/internal/model"
	"github.com/killbane1232/muninn/internal/store"
)

type requestRecorder struct {
	store.Store
	heartbeatCalls int
	ttl            int
	recipientCalls int
	dateFrom       int64
}

func (s *requestRecorder) Heartbeat(_ context.Context, id string, seconds int) (model.Peer, error) {
	s.heartbeatCalls++
	s.ttl = seconds
	return model.Peer{ID: id}, nil
}

func (s *requestRecorder) GetChunksByRecipient(_ context.Context, _ string, from int64) ([]model.ChunkRecord, error) {
	s.recipientCalls++
	s.dateFrom = from
	return nil, nil
}

func TestHeartbeatRequiresValidBodyBeforeRefreshing(t *testing.T) {
	st := &requestRecorder{}
	h := Phonebook{Store: st}
	call := func(raw string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodPost, "/api/v1/peers/holder/heartbeat", strings.NewReader(raw))
		r.SetPathValue("id", "holder")
		h.Heartbeat(w, r)
		return w
	}
	for _, tc := range []struct{ body, reason string }{
		{"{", "JSON"}, {`{"ttl_seconds": 9}` + " garbage", "JSON"}, {"{}{}", "JSON"}, {"  ", "JSON"}, {"null", "JSON"}, {"[]", "JSON"},
		{`{"ttl_seconds":"1"}`, "ttl_seconds"}, {`{"ttl_seconds":null}`, "ttl_seconds"},
		{`{"ttl_seconds":-1}`, "ttl_seconds"}, {`{"ttl_seconds":3.1}`, "ttl_seconds"}, {`{"ttl_seconds":2147483648}`, "ttl_seconds"},
	} {
		w := call(tc.body)
		if w.Code != 400 || !strings.Contains(w.Body.String(), tc.reason) || st.heartbeatCalls != 0 {
			t.Fatalf("heartbeat %q: %d %s, calls %d", tc.body, w.Code, w.Body, st.heartbeatCalls)
		}
	}
	for raw, ttl := range map[string]int{"": 0, "{}": 0, `{"ttl_seconds":0}`: 0, `{"ttl_seconds":120}`: 120, `{"ttl_seconds":2147483647}`: 2147483647} {
		old := st.heartbeatCalls
		w := call(raw)
		if w.Code != 200 || st.ttl != ttl || st.heartbeatCalls != old+1 {
			t.Fatalf("heartbeat %q: %d %s, ttl %d", raw, w.Code, w.Body, st.ttl)
		}
	}
}

func TestRecipientChunksValidatesDateFromBeforeLookup(t *testing.T) {
	st := &requestRecorder{}
	h := Phonebook{Store: st}
	call := func(query string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, "/api/v1/recipient/chunks?recipient_id=alice"+query, nil)
		h.GetChunksByRecipient(w, r)
		return w
	}
	for _, q := range []string{"&date_from", "&date_from=", "&date_from=bad", "&date_from=100x", "&date_from=%xx", "&date_from=-2", "&date_from=1.5", "&date_from=9223372036854775808", "&date_from=1&date_from=2"} {
		w := call(q)
		if w.Code != 400 || !strings.Contains(w.Body.String(), "date_from") || st.recipientCalls != 0 {
			t.Fatalf("query %s: %d %s, calls %d", q, w.Code, w.Body, st.recipientCalls)
		}
	}
	for q, from := range map[string]int64{"": 0, "&date_from=-1": -1, "&date_from=0": 0, "&date_from=1797319824&offset=0": 1797319824} {
		old := st.recipientCalls
		w := call(q)
		if w.Code != 200 || st.dateFrom != from || st.recipientCalls != old+1 {
			t.Fatalf("query %s: %d %s, date_from %d", q, w.Code, w.Body, st.dateFrom)
		}
	}
}

type slowDirectory struct {
	store.Store
	t *testing.T
}

func (s slowDirectory) Ready(ctx context.Context) error {
	if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > readinessTimeout {
		s.t.Fatal("no bounded storage deadline")
	}
	<-ctx.Done()
	return ctx.Err()
}

func TestHealthBoundsStorageWait(t *testing.T) {
	h := Phonebook{Store: slowDirectory{t: t}}
	w := httptest.NewRecorder()
	start := time.Now()
	h.Health(w, httptest.NewRequest(http.MethodGet, "/health", nil))
	if w.Code != http.StatusServiceUnavailable || time.Since(start) > 2*readinessTimeout {
		t.Fatalf("slow check: %d after %s", w.Code, time.Since(start))
	}
}
