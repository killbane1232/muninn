package main

import (
	"bytes"
	"context"
	"errors"
	"log"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDefaultTransportStartsReticulum(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	t.Setenv("MUNINN_RNS_CONFIG", "")
	if err := os.Unsetenv("MUNINN_RNS_CONFIG"); err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	old := log.Writer()
	defer log.SetOutput(old)
	t.Setenv("MUNINN_STORE_DRIVER", "internal")
	t.Setenv("MUNINN_PURGE_INTERVAL", "1h")
	var identity []byte
	for _, selection := range []string{"", "rns"} {
		t.Setenv("MUNINN_TRANSPORT", selection)
		log.SetOutput(&logs)
		ctx, cancel := context.WithCancel(t.Context())
		cancel() // Start the server and then shut it down without an OS signal.
		if err := run(ctx); err != nil {
			t.Fatal(err)
		}
		log.SetOutput(old)
		saved, err := os.ReadFile(filepath.Join(dir, "rns", "muninn.identity"))
		if err != nil || len(saved) == 0 {
			t.Fatal("expected a persistent RNS identity")
		}
		if identity != nil && string(identity) != string(saved) {
			t.Fatal("identity changed on restart")
		}
		identity = saved
		if !strings.Contains(logs.String(), "no enabled interfaces") || !strings.Contains(logs.String(), "[interfaces]") {
			t.Fatal("missing interface guidance")
		}
		logs.Reset()
		t.Setenv("MUNINN_RNS_CONFIG", filepath.Join(dir, "rns", "config"))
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

func TestMissingExplicitConfigDoesNotInitializeDirectoryOrDB(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "typo", "config")
	t.Setenv("MUNINN_TRANSPORT", "rns")
	t.Setenv("MUNINN_PURGE_INTERVAL", "0")
	t.Setenv("MUNINN_STORE_DRIVER", "sqlite")
	t.Setenv("MUNINN_STORE_DSN", filepath.Join(dir, "state.db"))
	t.Setenv("MUNINN_RNS_CONFIG", path)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := run(ctx)
	if !errors.Is(err, os.ErrNotExist) || !strings.Contains(err.Error(), "MUNINN_RNS_CONFIG") || !strings.Contains(err.Error(), path) {
		t.Fatal(err)
	}
	if rows, e := os.ReadDir(dir); e != nil || len(rows) != 0 {
		t.Fatal("unexpected startup files", rows, e)
	}
}
