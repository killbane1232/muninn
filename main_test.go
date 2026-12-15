package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDefaultTransportStartsReticulum(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("MUNINN_RNS_CONFIG", filepath.Join(dir, "config"))
	t.Setenv("MUNINN_STORE_DRIVER", "internal")
	t.Setenv("MUNINN_PURGE_INTERVAL", "1h")
	var identity []byte
	for _, selection := range []string{"", "rns"} {
		t.Setenv("MUNINN_TRANSPORT", selection)
		ctx, cancel := context.WithCancel(t.Context())
		cancel() // Start the server and then shut it down without an OS signal.
		if err := run(ctx); err != nil {
			t.Fatal(err)
		}
		saved, err := os.ReadFile(filepath.Join(dir, "muninn.identity"))
		if err != nil || len(saved) == 0 {
			t.Fatal("expected a persistent RNS identity")
		}
		if identity != nil && string(identity) != string(saved) {
			t.Fatal("identity changed on restart")
		}
		identity = saved
	}
}

func TestRejectUnsupportedTransport(t *testing.T) {
	t.Setenv("MUNINN_TRANSPORT", "http")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := run(ctx); err == nil || !strings.Contains(err.Error(), "MUNINN_TRANSPORT") {
		t.Fatalf("unexpected result: %v", err)
	}
}
