package api

import (
	"context"
	"log"
	"net/http"
	"path/filepath"
	"sync"
	"time"

	"github.com/killbane1232/muninn/internal/handler"
	"github.com/killbane1232/muninn/internal/rnsnet"
	"github.com/killbane1232/muninn/internal/store"
)

type Server struct {
	network *rnsnet.Network
	store   store.Store
	inbox   *inboxHub
	workers sync.WaitGroup
}

func Listen(configPath string, st store.Store, purgeInterval time.Duration) (*Server, error) {
	keyPath := filepath.Join(filepath.Dir(configPath), "muninn.identity")
	n, err := rnsnet.New(configPath, keyPath, rnsnet.APIService)
	if err != nil {
		return nil, err
	}
	s := &Server{network: n, store: st, inbox: newInboxHub()}
	if err := n.ServeHTTP(s.routes(), s.authorizeRNS); err != nil {
		n.Close()
		return nil, err
	}
	s.workers.Go(func() {
		s.inbox.run(n.Context(), func(peer string) { n.Notify(peer, []byte(inboxNotice)) })
	})
	if purgeInterval > 0 {
		s.workers.Go(func() { s.cleanChunks(n.Context(), purgeInterval) })
	}
	return s, nil
}

func (s *Server) Address() string { return "rns://" + s.network.Address() }

func (s *Server) Close() {
	s.network.Close()
	s.workers.Wait()
}

// routes dispatches requests inside the authenticated /muninn/v1 RNS service.
func (s *Server) routes() http.Handler {
	pb := &handler.Phonebook{Store: inboxStore{Store: s.store, hub: s.inbox}}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", pb.Health)
	mux.HandleFunc("GET /ready", pb.Health)
	mux.HandleFunc("GET /live", pb.Live)
	mux.HandleFunc("GET /api/v1/peers", pb.List)
	mux.HandleFunc("POST /api/v1/peers", pb.Register)
	mux.HandleFunc("GET /api/v1/peers/{id}", pb.Get)
	mux.HandleFunc("GET /api/v1/keys/{login}", pb.GetByKey)
	mux.HandleFunc("GET /api/v1/peers/best/thick", pb.GetBestThickPeers)
	mux.HandleFunc("GET /api/v1/peers/best", pb.GetBestPeers)
	mux.HandleFunc("DELETE /api/v1/peers/{id}", pb.Delete)
	mux.HandleFunc("POST /api/v1/peers/{id}/heartbeat", pb.Heartbeat)
	mux.HandleFunc("POST /api/v1/peers/{id}/chunk-reports", pb.ReportChunk)
	mux.HandleFunc("POST /api/v1/chunks/confirm", pb.ConfirmChunk)
	mux.HandleFunc("POST /api/v1/chunks/confirm-batch", pb.ConfirmChunkBatch)
	mux.HandleFunc("PUT /api/v1/files/{file_id}/chunks/{index}", pb.RegisterChunk)
	mux.HandleFunc("POST /api/v1/files/{file_id}/chunks", pb.RegisterChunkBatch)
	mux.HandleFunc("GET /api/v1/files/{file_id}/chunks", pb.GetChunksByFileID)
	mux.HandleFunc("GET /api/v1/recipient/chunks", pb.GetChunksByRecipient)
	mux.HandleFunc("POST /api/v1/chunks/read", pb.ReadChunk)
	mux.HandleFunc("POST /api/v1/inbox/watch", s.watchInbox)
	return mux
}

func (s *Server) cleanChunks(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		n, err := s.store.DeleteExpiredChunks(ctx)
		if err != nil {
			log.Printf("chunk cleanup: %v", err)
		} else if n > 0 {
			log.Printf("chunk cleanup: removed %d expired chunks", n)
		}
	}
}
