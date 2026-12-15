package store

import (
	"crypto/sha256"
	"database/sql"
	"embed"
	"fmt"
	"io/fs"
	"log"
	"sort"
	"strings"
	"time"
)

//go:embed migrations/sqlite/*.sql migrations/postgres/*.sql
var migrationsFS embed.FS

type Migration struct {
	ID          string
	Author      string
	Description string
	SQLite      string
	Postgres    string
}

var migrations []Migration

func init() {
	var err error
	migrations, err = loadMigrations()
	if err != nil {
		panic(fmt.Sprintf("load migrations: %v", err))
	}
}

func parseMigrationFile(name string) (id, desc string) {
	name = strings.TrimSuffix(name, ".sql")
	idx := strings.IndexByte(name, '_')
	if idx < 0 {
		return "", ""
	}
	id = name[:idx]
	desc = strings.ReplaceAll(name[idx+1:], "_", " ")
	return
}

func loadMigrations() ([]Migration, error) {
	entries, err := fs.ReadDir(migrationsFS, "migrations/sqlite")
	if err != nil {
		return nil, fmt.Errorf("read sqlite migrations: %w", err)
	}

	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Name() < entries[j].Name()
	})

	var result []Migration
	for _, e := range entries {
		name := e.Name()
		id, desc := parseMigrationFile(name)
		if id == "" {
			log.Printf("migration: skip invalid filename %q", name)
			continue
		}

		sqliteSQL, err := migrationsFS.ReadFile("migrations/sqlite/" + name)
		if err != nil {
			return nil, fmt.Errorf("read sqlite/%s: %w", name, err)
		}
		postgresSQL, err := migrationsFS.ReadFile("migrations/postgres/" + name)
		if err != nil {
			postgresSQL = []byte{}
		}

		result = append(result, Migration{
			ID:          id,
			Author:      "muninn",
			Description: desc,
			SQLite:      strings.TrimSpace(string(sqliteSQL)),
			Postgres:    strings.TrimSpace(string(postgresSQL)),
		})
	}

	return result, nil
}

func checksum(m Migration) string {
	h := sha256.Sum256([]byte(m.SQLite + "|" + m.Postgres))
	return fmt.Sprintf("%x", h[:8])
}

func schemaVersionTable(driver string) string {
	switch driver {
	case "sqlite":
		return `CREATE TABLE IF NOT EXISTS schema_version (
			id TEXT PRIMARY KEY,
			author TEXT NOT NULL,
			description TEXT NOT NULL DEFAULT '',
			applied_at INTEGER NOT NULL,
			checksum TEXT NOT NULL DEFAULT ''
		)`
	case "pgx":
		return `CREATE TABLE IF NOT EXISTS schema_version (
			id TEXT PRIMARY KEY,
			author TEXT NOT NULL,
			description TEXT NOT NULL DEFAULT '',
			applied_at BIGINT NOT NULL,
			checksum TEXT NOT NULL DEFAULT ''
		)`
	default:
		return ""
	}
}

func runMigrations(db *sql.DB, driver string) error {
	ddl := schemaVersionTable(driver)

	if ddl == "" {
		return fmt.Errorf("unsupported driver for migration: %s", driver)
	}

	if _, err := db.Exec(ddl); err != nil {
		return fmt.Errorf("create schema_version: %w", err)
	}
	rows, err := db.Query(`SELECT id FROM schema_version`)
	if err != nil {
		return fmt.Errorf("load schema_version: %w", err)
	}
	defer rows.Close()
	applied := make(map[string]bool)
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return fmt.Errorf("read schema_version: %w", err)
		}
		applied[id] = true
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read schema_version: %w", err)
	}

	for _, m := range migrations {
		if applied[m.ID] {
			continue
		}

		var sql string
		switch driver {
		case "sqlite":
			sql = m.SQLite
		case "pgx":
			sql = m.Postgres
		}

		if sql == "" {
			continue
		}

		log.Printf("Migration %s: %s", m.ID, m.Description)

		tx, err := db.Begin()
		if err != nil {
			return fmt.Errorf("begin migration %s: %w", m.ID, err)
		}
		if m.ID == "007" {
			// A newly added ttl defaults to 3600 at the Unix epoch. Mark
			// those rows as unbounded in the same transaction so 012 can
			// give them a full year, even after an interrupted upgrade.
			// Only the PostgreSQL script permits a pre-existing TTL column.
			var hasTTL bool
			if driver == "pgx" {
				err := tx.QueryRow(`SELECT EXISTS (SELECT 1 FROM pg_attribute
					WHERE attrelid = 'chunks'::regclass AND attname = 'ttl' AND NOT attisdropped)`).Scan(&hasTTL)
				if err != nil {
					_ = tx.Rollback()
					return fmt.Errorf("inspect chunks before migration 007: %w", err)
				}
			}
			if !hasTTL {
				sql += "\nUPDATE chunks SET ttl = 0;"
			}
		}
		if _, err := tx.Exec(sql); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("migration %s: %w", m.ID, err)
		}

		cs := checksum(m)
		now := time.Now().Unix()
		if _, err := tx.Exec(
			`INSERT INTO schema_version (id, author, description, applied_at, checksum) VALUES ($1, $2, $3, $4, $5)`,
			m.ID, m.Author, m.Description, now, cs,
		); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("record migration %s: %w", m.ID, err)
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit migration %s: %w", m.ID, err)
		}
	}

	return nil
}
