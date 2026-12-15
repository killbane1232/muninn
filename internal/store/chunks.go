package store

import (
	"cmp"
	"context"
	"errors"
	"math"
	"slices"
	"strings"

	"github.com/killbane1232/muninn/internal/model"
	"github.com/killbane1232/muninn/internal/sign"
)

const (
	defaultChunkTTL     = 24 * 60 * 60
	defaultFileChunkTTL = 365 * 24 * 60 * 60
)

type chunkRegistrantKey struct{}

// WithChunkRegistrant supplies the authenticated RNS caller independently of
// the holder named in the payload. Only that holder can extend a live lease.
func WithChunkRegistrant(ctx context.Context, peerID string) context.Context {
	return context.WithValue(ctx, chunkRegistrantKey{}, peerID)
}

type placement struct {
	fileID                          string
	index                           int
	holder, hash, sender, recipient string
}

func placementOf(r model.ChunkRecord) placement {
	return placement{r.FileID, r.ChunkIndex, r.PeerID, r.Hash, r.SenderID, r.RecipientID}
}

type registration struct {
	model.ChunkRecord
	holder    bool
	renewOnly bool
}

func singleChunk(index int, req model.RegisterChunkRequest) []model.RegisterChunkBatchEntry {
	return []model.RegisterChunkBatchEntry{{
		ChunkIndex: index, SenderID: req.SenderID, RecipientID: req.RecipientID,
		Hash: req.Hash, Signature: req.Signature, PeerID: req.PeerID, Persist: req.Persist, TTL: req.TTL,
	}}
}

// Check the entire batch before taking a write lock. Signatures cover the
// manifest, not the holder, so repeated placements share the sender lookup.
func prepareChunks(ctx context.Context, st Store, fileID string, entries []model.RegisterChunkBatchEntry) ([]registration, error) {
	fileID = strings.TrimSpace(fileID)
	if fileID == "" || len(entries) == 0 {
		return nil, ErrInvalidChunk
	}
	caller, _ := ctx.Value(chunkRegistrantKey{}).(string)
	senders := make(map[string]model.Peer)
	batch := make([]registration, 0, len(entries))
	for _, e := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		rec := model.ChunkRecord{
			FileID: fileID, ChunkIndex: e.ChunkIndex, Hash: normalizeHash(e.Hash),
			SenderID: strings.TrimSpace(e.SenderID), RecipientID: strings.TrimSpace(e.RecipientID),
			PeerID: strings.TrimSpace(e.PeerID), Persist: e.Persist, TTL: e.TTL,
		}
		if rec.SenderID == "" || (!rec.Persist && rec.RecipientID == "") || rec.PeerID == "" ||
			!validHashFormat(rec.Hash) || rec.ChunkIndex < 0 || rec.ChunkIndex > math.MaxInt32 ||
			rec.TTL > math.MaxInt32 || strings.TrimSpace(e.Signature) == "" {
			return nil, ErrInvalidChunk
		}
		if rec.TTL <= 0 {
			rec.TTL = defaultChunkTTL
			if rec.Persist {
				rec.TTL = defaultFileChunkTTL
			}
		}

		sender, ok := senders[rec.SenderID]
		if !ok {
			var err error
			sender, err = signingUser(ctx, st, rec.SenderID)
			if err != nil {
				if !errors.Is(err, ErrNotFound) {
					return nil, err
				}
				// An offline sender's public key can verify the original signature,
				// but can never authorize a new placement.
				_, sender.SignatureKey, _ = strings.Cut(rec.SenderID, ":")
			}
			senders[rec.SenderID] = sender
		}
		item := registration{ChunkRecord: rec, holder: caller == rec.PeerID, renewOnly: sender.ID == ""}
		if item.renewOnly && !(rec.Persist && item.holder) {
			return nil, ErrNotFound
		}
		if err := verifyPeerSignature(sender, e.Signature, sign.ExpectedPayload(fileID, rec.ChunkIndex, rec.Hash)); err != nil {
			return nil, err
		}
		batch = append(batch, item)
	}
	// Take unique index locks in a consistent order for concurrent PostgreSQL batches.
	slices.SortStableFunc(batch, func(a, b registration) int {
		return cmp.Or(cmp.Compare(a.ChunkIndex, b.ChunkIndex), cmp.Compare(a.PeerID, b.PeerID),
			cmp.Compare(a.Hash, b.Hash), cmp.Compare(a.SenderID, b.SenderID), cmp.Compare(a.RecipientID, b.RecipientID))
	})
	return batch, nil
}

func liveChunk(r *model.ChunkRecord, now int64) bool {
	return r.CreatedAt+int64(r.TTL) > now
}

type reportKey struct {
	source, reporter, fileID string
	index                    int
	hash                     string
}

func verifyReport(ctx context.Context, st Store, source string, req model.ChunkReportRequest) (reportKey, error) {
	k := reportKey{strings.TrimSpace(source), strings.TrimSpace(req.ReporterID), strings.TrimSpace(req.FileID), req.ChunkIndex, normalizeHash(req.Hash)}
	if k.source == "" || k.reporter == "" || k.fileID == "" || !validHashFormat(k.hash) ||
		k.index < 0 || k.index > math.MaxInt32 || strings.TrimSpace(req.Signature) == "" {
		return reportKey{}, ErrInvalidChunk
	}
	reporter, err := st.Get(ctx, k.reporter)
	if err != nil {
		return reportKey{}, err
	}
	if err := verifyPeerSignature(reporter, req.Signature, sign.ReportedPayload(k.fileID, k.index, k.hash, k.source)); err != nil {
		return reportKey{}, err
	}
	return k, nil
}
