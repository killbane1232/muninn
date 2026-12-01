package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/killbane1232/muninn/internal/api"
	"github.com/killbane1232/muninn/internal/mesh"
	"github.com/killbane1232/muninn/internal/store"
	_ "modernc.org/sqlite"
)

func main() {
	now := time.Now().Unix()
	log.Printf("Time now: %d", now)
	cfg := api.DefaultConfig()
	if v := os.Getenv("MUNINN_ADDR"); v != "" {
		cfg.Addr = v
	}
	if v := os.Getenv("MUNINN_PURGE_INTERVAL"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			cfg.PurgeInterval = d
		}
	}

	if path := os.Getenv("MUNINN_MESH_CONFIG"); path != "" {
		var err error
		cfg.Mesh, err = mesh.LoadConfig(path)
		if err != nil {
			log.Fatalf("mesh config: %v", err)
		}
	}

	var st store.Store
	driver := os.Getenv("MUNINN_STORE_DRIVER")
	dsn := os.Getenv("MUNINN_STORE_DSN")
	if driver != "postgres" && driver != "internal" {
		driver = "sqlite"
	}

	switch driver {
	case "sqlite", "postgres":
		var err error
		st, err = store.NewDB(driver, dsn)
		if err != nil {
			log.Fatalf("open %s store: %v", driver, err)
		}
		log.Printf("using %s store", driver)
	default:
		st = store.NewMemory()
		log.Printf("using in-memory store")
	}

	srv, err := api.NewServer(cfg, st)
	if err != nil {
		log.Fatalf("server config: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if os.Getenv("MUNINN_TRANSPORT") != "http" {
		configPath := os.Getenv("MUNINN_RNS_CONFIG")
		if configPath == "" {
			configPath = "rns/config"
		}
		address, err := srv.EnableRNS(configPath, filepath.Join(filepath.Dir(configPath), "muninn.identity"))
		if err != nil {
			log.Fatalf("RNS: %v", err)
		}
		log.Printf("Muninn native RNS listening on %s", address)
	} else {
		go func() {
			log.Printf("muninn phonebook listening on %s", cfg.Addr)
			if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				log.Fatalf("server: %v", err)
			}
		}()
	}

	<-ctx.Done()
	log.Println("shutting down...")

	srv.RTC.CloseAll()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("shutdown: %v", err)
	}
}
