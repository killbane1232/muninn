package handler

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"time"

	"github.com/killbane1232/muninn/internal/model"
	"github.com/killbane1232/muninn/internal/rnsnet"
	"github.com/killbane1232/muninn/internal/store"
)

type Phonebook struct {
	Store store.Store
}

func (h *Phonebook) Register(w http.ResponseWriter, r *http.Request) {
	var req model.RegisterRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json body")
		return
	}
	log.Printf("Registering %s", req.ID)

	err := h.Store.Upsert(r.Context(), req)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, "")
}

func (h *Phonebook) Get(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		writeError(w, http.StatusBadRequest, "peer id required")
		return
	}

	peer, err := h.Store.Get(r.Context(), id)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, peer)
}

func (h *Phonebook) GetByKey(w http.ResponseWriter, r *http.Request) {
	login := r.PathValue("login")
	signature := r.URL.Query().Get("signature")
	if login == "" {
		writeError(w, http.StatusBadRequest, "login required")
		return
	}
	if signature == "" {
		writeError(w, http.StatusBadRequest, "signature required")
		return
	}

	peers, err := h.Store.GetByKey(r.Context(), login, signature)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	if peers == nil {
		peers = []model.Peer{}
	}
	writeJSON(w, http.StatusOK, peers)
}

func (h *Phonebook) Delete(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		writeError(w, http.StatusBadRequest, "peer id required")
		return
	}

	if err := h.Store.Delete(r.Context(), id); err != nil {
		writeStoreError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *Phonebook) List(w http.ResponseWriter, r *http.Request) {
	peers, err := h.Store.List(r.Context())
	if err != nil {
		writeStoreError(w, err)
		return
	}
	if peers == nil {
		peers = []model.Peer{}
	}
	writeJSON(w, http.StatusOK, peers)
}

func (h *Phonebook) GetBestPeers(w http.ResponseWriter, r *http.Request) {
	nStr := r.URL.Query().Get("n")
	n := 10
	if nStr != "" {
		parsed, err := strconv.Atoi(nStr)
		if err != nil || parsed <= 0 {
			writeError(w, http.StatusBadRequest, "invalid n")
			return
		}
		n = parsed
	}

	peers, err := h.Store.GetBestPeers(r.Context(), n)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	if peers == nil {
		peers = []model.Peer{}
	}
	writeJSON(w, http.StatusOK, peers)
}

func (h *Phonebook) Heartbeat(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		writeError(w, http.StatusBadRequest, "peer id required")
		return
	}

	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4<<20))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid heartbeat body")
		return
	}
	// Legacy clients may send no body. A supplied payload must be exactly
	// one JSON object. Preserve the existing TTL for {} and ttl_seconds=0.
	var ttl int
	if len(raw) != 0 {
		var body *struct {
			TTLSeconds json.RawMessage `json:"ttl_seconds"`
		}
		if err := json.Unmarshal(raw, &body); err != nil || body == nil {
			writeError(w, http.StatusBadRequest, "heartbeat requires a JSON object")
			return
		}
		if body.TTLSeconds != nil {
			var seconds *int32
			if err := json.Unmarshal(body.TTLSeconds, &seconds); err != nil || seconds == nil || *seconds < 0 {
				writeError(w, http.StatusBadRequest, "ttl_seconds must be an integer from 0 to 2147483647")
				return
			}
			ttl = int(*seconds)
		}
	}
	peer, err := h.Store.Heartbeat(r.Context(), id, ttl)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, peer)
}

func (h *Phonebook) RegisterChunk(w http.ResponseWriter, r *http.Request) {
	fileID := r.PathValue("file_id")
	index, err := strconv.Atoi(r.PathValue("index"))
	if err != nil || index < 0 {
		writeError(w, http.StatusBadRequest, "invalid chunk index")
		return
	}

	var req model.RegisterChunkRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json body")
		return
	}

	ctx := store.WithChunkRegistrant(r.Context(), rnsnet.AuthenticatedPeer(r))
	if err := h.Store.SetChunkHash(ctx, fileID, index, req); err != nil {
		writeStoreError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *Phonebook) RegisterChunkBatch(w http.ResponseWriter, r *http.Request) {
	fileID := r.PathValue("file_id")

	var req model.RegisterChunkBatchRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json body")
		return
	}

	ctx := store.WithChunkRegistrant(r.Context(), rnsnet.AuthenticatedPeer(r))
	if err := h.Store.SetChunkHashes(ctx, fileID, req.Chunks); err != nil {
		writeStoreError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *Phonebook) ReportChunk(w http.ResponseWriter, r *http.Request) {
	sourceID := r.PathValue("id")
	if sourceID == "" {
		writeError(w, http.StatusBadRequest, "peer id required")
		return
	}

	var req model.ChunkReportRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json body")
		return
	}

	result, err := h.Store.ReportChunk(r.Context(), sourceID, req)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (h *Phonebook) ConfirmChunk(w http.ResponseWriter, r *http.Request) {
	var req model.ConfirmChunkRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json body")
		return
	}

	result, err := h.Store.ConfirmChunk(r.Context(), req)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (h *Phonebook) ConfirmChunkBatch(w http.ResponseWriter, r *http.Request) {
	var req model.ConfirmChunkBatchRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json body")
		return
	}

	for _, entry := range req.Chunks {
		chunkReq := model.ConfirmChunkRequest{
			RecipientID: req.RecipientID,
			FileID:      entry.FileID,
			ChunkIndex:  entry.ChunkIndex,
			Hash:        entry.Hash,
			Signature:   entry.Signature,
		}
		if _, err := h.Store.ConfirmChunk(r.Context(), chunkReq); err != nil {
			writeStoreError(w, err)
			return
		}
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *Phonebook) GetChunksByRecipient(w http.ResponseWriter, r *http.Request) {
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid recipient_id or date_from query encoding")
		return
	}
	recipientID := query.Get("recipient_id")
	if recipientID == "" {
		writeError(w, http.StatusBadRequest, "recipient_id required")
		return
	}

	dateFrom := int64(0)
	if values, ok := query["date_from"]; ok {
		// Huginn overlaps each poll by one second, including its initial
		// poll from the zero cursor. Keep -1 valid for those clients.
		dateFrom, err = strconv.ParseInt(values[0], 10, 64)
		if len(values) != 1 || err != nil || dateFrom < -1 {
			writeError(w, http.StatusBadRequest, "date_from must be a single Unix timestamp in seconds or -1")
			return
		}
	}

	chunks, err := h.Store.GetChunksByRecipient(r.Context(), recipientID, dateFrom)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeChunkRecords(w, r, chunks)
}

func (h *Phonebook) GetChunksByFileID(w http.ResponseWriter, r *http.Request) {
	recipientID := r.PathValue("file_id")
	if recipientID == "" {
		writeError(w, http.StatusBadRequest, "file_id required")
		return
	}

	chunks, err := h.Store.GetChunksByFileID(r.Context(), recipientID)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeChunkRecords(w, r, chunks)
}

// Paging is opt-in. Older clients still get one JSON array. The RNS adapter
// wraps the response body in Base64, so leave room for that expansion.
func writeChunkRecords(w http.ResponseWriter, r *http.Request, chunks []model.ChunkRecord) {
	if chunks == nil {
		chunks = []model.ChunkRecord{}
	}
	query := r.URL.Query()
	if !query.Has("offset") {
		writeJSON(w, http.StatusOK, chunks)
		return
	}
	offset, err := strconv.Atoi(query.Get("offset"))
	if err != nil || offset < 0 || offset > len(chunks) {
		writeError(w, http.StatusBadRequest, "invalid chunk offset")
		return
	}
	// SQL rows have no implicit order. Detect concurrent changes between
	// pages so the caller can retry instead of skipping a recipient's data.
	slices.SortFunc(chunks, func(a, b model.ChunkRecord) int {
		return cmp.Or(cmp.Compare(a.FileID, b.FileID), cmp.Compare(a.ChunkIndex, b.ChunkIndex),
			cmp.Compare(a.PeerID, b.PeerID), cmp.Compare(a.CreatedAt, b.CreatedAt), cmp.Compare(a.Hash, b.Hash),
			cmp.Compare(a.SenderID, b.SenderID), cmp.Compare(a.RecipientID, b.RecipientID))
	})
	n := min(4096, len(chunks)-offset)
	body, _ := json.Marshal(chunks[offset : offset+n])
	for len(body) > rnsnet.MaxPayload/2 {
		if n <= 1 {
			writeError(w, http.StatusRequestEntityTooLarge, "chunk record too large")
			return
		}
		n /= 2
		body, _ = json.Marshal(chunks[offset : offset+n])
	}
	if offset > 0 || n < len(chunks) {
		digest := sha256.New()
		_ = json.NewEncoder(digest).Encode(chunks)
		w.Header().Set("ETag", fmt.Sprintf("\"%x\"", digest.Sum(nil)))
	}
	if next := offset + n; next < len(chunks) {
		w.Header().Set("X-Muninn-Next-Offset", strconv.Itoa(next))
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(body)
}

func (h *Phonebook) ReadChunk(w http.ResponseWriter, r *http.Request) {
	var req model.ReadChunkRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json body")
		return
	}

	result, err := h.Store.ReadChunk(r.Context(), req)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (h *Phonebook) GetBestThickPeers(w http.ResponseWriter, r *http.Request) {
	nStr := r.URL.Query().Get("n")
	n := 10
	if nStr != "" {
		parsed, err := strconv.Atoi(nStr)
		if err != nil || parsed <= 0 {
			writeError(w, http.StatusBadRequest, "invalid n")
			return
		}
		n = parsed
	}

	peers, err := h.Store.GetBestThickPeers(r.Context(), n)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	if peers == nil {
		peers = []model.Peer{}
	}
	writeJSON(w, http.StatusOK, peers)
}

const readinessTimeout = 500 * time.Millisecond

// Health remains the readiness probe for clients that select a Muninn server.
func (h *Phonebook) Health(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), readinessTimeout)
	defer cancel()
	if h.Store.Ready(ctx) != nil || ctx.Err() != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "unavailable"})
		return
	}
	h.Live(w, r)
}

func (h *Phonebook) Live(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func writeStoreError(w http.ResponseWriter, err error) {
	log.Printf("Store error %v", err)
	switch {
	case errors.Is(err, store.ErrNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, store.ErrInvalidPeer), errors.Is(err, store.ErrInvalidKey), errors.Is(err, store.ErrKeyTaken), errors.Is(err, store.ErrInvalidChunk), errors.Is(err, store.ErrNoSigningKey):
		writeError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, store.ErrInvalidSignature):
		writeError(w, http.StatusUnauthorized, err.Error())
	case errors.Is(err, store.ErrChunkNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	default:
		writeError(w, http.StatusInternalServerError, "internal error")
	}
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
