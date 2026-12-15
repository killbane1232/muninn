package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/killbane1232/muninn/internal/api"
	"github.com/killbane1232/muninn/internal/rnsnet"
	"github.com/killbane1232/muninn/internal/store"
	_ "modernc.org/sqlite"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	// An explicit value remains valid for existing RNS installations.
	if v := strings.TrimSpace(os.Getenv("MUNINN_TRANSPORT")); v != "" && !strings.EqualFold(v, "rns") {
		return fmt.Errorf("MUNINN_TRANSPORT must be rns or unset")
	}
	interval := time.Hour
	if v := os.Getenv("MUNINN_PURGE_INTERVAL"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d < 0 {
			return fmt.Errorf("MUNINN_PURGE_INTERVAL must be a non-negative duration")
		}
		interval = d
	}

	configPath, explicit := os.LookupEnv("MUNINN_RNS_CONFIG")
	if !explicit {
		configPath = "rns/config"
		if err := rnsnet.InitDefaultConfig(configPath); err != nil {
			return err
		}
	} else if err := rnsnet.ValidateConfig(configPath); err != nil {
		return fmt.Errorf("MUNINN_RNS_CONFIG: %w", err)
	}

	var st store.Store
	driver := os.Getenv("MUNINN_STORE_DRIVER")
	if driver == "" {
		driver = "sqlite"
	}
	if driver == "internal" {
		st = store.NewMemory()
	} else {
		db, err := store.NewDB(driver, os.Getenv("MUNINN_STORE_DSN"))
		if err != nil {
			return fmt.Errorf("open %s store: %w", driver, err)
		}
		defer db.Close()
		st = db
	}
	log.Printf("using %s store", driver)
	srv, err := api.Listen(configPath, st, interval)
	if err != nil {
		return fmt.Errorf("RNS: %w", err)
	}
	defer srv.Close()
	log.Printf("Muninn native RNS listening on %s", srv.Address())
	<-ctx.Done()
	log.Println("shutting down...")
	return nil
}
