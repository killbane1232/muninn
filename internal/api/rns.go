package api

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"github.com/killbane1232/muninn/internal/model"
	"github.com/killbane1232/muninn/internal/rnsnet"
)

func (s *Server) EnableRNS(configPath, keyPath string) (string, error) {
	if s.Mesh != nil {
		return "", fmt.Errorf("HTTP mesh cannot be enabled in RNS mode")
	}
	n, err := rnsnet.New(configPath, keyPath, rnsnet.APIService)
	if err != nil {
		return "", err
	}
	if err = n.ServeHTTP(s.Handler, s.authorizeRNS); err != nil {
		n.Close()
		return "", err
	}
	s.RNS = n
	go s.inbox.run(n.Context(), func(peer string) { n.Notify(peer, []byte(inboxNotice)) })
	return "rns://" + n.Address(), nil
}

func (s *Server) authorizeRNS(peer string, r *http.Request, body []byte) error {
	if r.Method == http.MethodGet {
		return nil
	}
	path := strings.Trim(r.URL.Path, "/")
	if path == "api/v1/peers" {
		if r.Method != http.MethodPost {
			return fmt.Errorf("RNS peers must refresh with a signed registration")
		}
		var req model.RegisterRequest
		if err := json.Unmarshal(body, &req); err != nil {
			return err
		}
		fake := req.Fake != nil && *req.Fake
		// Group IDs are UUIDs; they must never occupy an RNS destination's
		// 32-hex namespace and bypass its authenticated endpoint binding.
		if fake && (len(req.ID) != 36 || req.ID[8] != '-' || req.ID[13] != '-' || req.ID[18] != '-' || req.ID[23] != '-') {
			return fmt.Errorf("invalid group ID")
		}
		if req.ID != peer && !fake {
			return fmt.Errorf("peer ID does not match RNS identity")
		}
		key, err := base64.StdEncoding.DecodeString(req.SignatureKey)
		if err != nil || len(key) != ed25519.PublicKeySize {
			return fmt.Errorf("invalid signature key")
		}
		sig, err := base64.StdEncoding.DecodeString(req.RNSBinding)
		if err != nil {
			return err
		}
		req.RNSBinding = ""
		payload, _ := json.Marshal(req)
		if !ed25519.Verify(key, append([]byte("huginn/rns-registration/v1\n"), payload...), sig) {
			return fmt.Errorf("invalid account-to-RNS binding")
		}
		if old, err := s.store.Get(r.Context(), req.ID); err == nil && old.SignatureKey != "" && old.SignatureKey != req.SignatureKey {
			return fmt.Errorf("registered signing key cannot be replaced")
		}
	}
	parts := strings.Split(path, "/")
	if len(parts) >= 4 && parts[0] == "api" && parts[1] == "v1" && parts[2] == "peers" {
		if r.Method == http.MethodDelete || len(parts) == 5 && parts[4] == "heartbeat" {
			if parts[3] != peer {
				return fmt.Errorf("cannot mutate another RNS endpoint")
			}
		}
		if len(parts) == 5 && parts[4] == "chunk-reports" {
			var report struct {
				ReporterID string `json:"reporter_id"`
			}
			if err := json.Unmarshal(body, &report); err != nil {
				return err
			}
			if report.ReporterID != peer {
				return fmt.Errorf("reporter does not match RNS identity")
			}
		}
	}
	return nil
}
