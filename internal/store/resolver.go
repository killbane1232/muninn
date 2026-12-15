package store

import (
	"context"
	"strings"

	"github.com/killbane1232/muninn/internal/model"
)

func signingUser(ctx context.Context, local Store, key string) (model.Peer, error) {
	login, signature, ok := strings.Cut(key, ":")
	if !ok || login == "" || signature == "" {
		return model.Peer{}, ErrInvalidKey
	}
	peers, err := local.GetByKey(ctx, login, signature)
	if err != nil {
		return model.Peer{}, err
	}
	if len(peers) == 0 {
		return model.Peer{}, ErrNotFound
	}
	return peers[0], nil
}
