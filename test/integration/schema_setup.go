//go:build integration

// Package integration provides PostgreSQL test support shared by integration
// tests.
package integration

import (
	"context"
	"database/sql"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	_ "github.com/jackc/pgx/v5/stdlib"
)

var numberedSQLScript = regexp.MustCompile(`^[0-9]{3}_.+\.sql$`)

// ApplyNumberedSQLScripts applies every numbered prerequisite script in
// ascending filename order. os.ReadDir returns entries sorted by filename;
// three-digit prefixes therefore have the required numeric ordering.
func ApplyNumberedSQLScripts(t *testing.T, db *sql.DB, directory string) {
	t.Helper()

	entries, err := os.ReadDir(directory)
	if err != nil {
		t.Fatalf("read prerequisite SQL directory %s: %v", directory, err)
	}

	applied := 0
	for _, entry := range entries {
		if entry.IsDir() || !numberedSQLScript.MatchString(entry.Name()) {
			continue
		}

		path := filepath.Join(directory, entry.Name())
		contents, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read prerequisite SQL file %s: %v", entry.Name(), err)
		}
		if _, err := db.Exec(string(contents)); err != nil {
			t.Fatalf("apply prerequisite SQL file %s: %v", entry.Name(), err)
		}
		applied++
	}

	if applied == 0 {
		t.Fatalf("no numbered SQL scripts found in %s", directory)
	}
}

// OpenCleanDatabase opens a connection whose active search path begins with a
// fresh isolated schema. The schema and all of its objects are removed by test
// cleanup.
func OpenCleanDatabase(t *testing.T) *sql.DB {
	t.Helper()
	db, _ := OpenCleanDatabaseURL(t)
	return db
}

// OpenCleanDatabaseURL is OpenCleanDatabase plus the schema-scoped URL needed
// by tests that construct a production PostgreSQL repository.
func OpenCleanDatabaseURL(t *testing.T) (*sql.DB, string) {
	t.Helper()

	raw := os.Getenv("TEST_DATABASE_URL")
	if strings.TrimSpace(raw) == "" {
		t.Fatal("set TEST_DATABASE_URL to a disposable PostgreSQL database")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)

	admin, err := sql.Open("pgx", raw)
	if err != nil {
		t.Fatalf("open test database administrator connection: %v", err)
	}
	if err := admin.PingContext(ctx); err != nil {
		_ = admin.Close()
		t.Fatalf("ping test database administrator connection: %v", err)
	}

	schema := "hc_test_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, err := admin.ExecContext(ctx, `CREATE SCHEMA `+schema); err != nil {
		_ = admin.Close()
		t.Fatalf("create isolated PostgreSQL schema %s: %v", schema, err)
	}

	parsed, err := url.Parse(raw)
	if err != nil {
		_, _ = admin.ExecContext(context.Background(), `DROP SCHEMA `+schema+` CASCADE`)
		_ = admin.Close()
		t.Fatalf("parse TEST_DATABASE_URL: %v", err)
	}
	query := parsed.Query()
	query.Set("options", "-csearch_path="+schema+",public")
	parsed.RawQuery = query.Encode()
	schemaURL := parsed.String()

	db, err := sql.Open("pgx", schemaURL)
	if err != nil {
		_, _ = admin.ExecContext(context.Background(), `DROP SCHEMA `+schema+` CASCADE`)
		_ = admin.Close()
		t.Fatalf("open isolated PostgreSQL schema: %v", err)
	}
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		_, _ = admin.ExecContext(context.Background(), `DROP SCHEMA `+schema+` CASCADE`)
		_ = admin.Close()
		t.Fatalf("ping isolated PostgreSQL schema: %v", err)
	}

	var activeSchema string
	if err := db.QueryRowContext(ctx, `SELECT current_schema()`).Scan(&activeSchema); err != nil {
		_ = db.Close()
		_, _ = admin.ExecContext(context.Background(), `DROP SCHEMA `+schema+` CASCADE`)
		_ = admin.Close()
		t.Fatalf("read active isolated PostgreSQL schema: %v", err)
	}
	if activeSchema != schema {
		_ = db.Close()
		_, _ = admin.ExecContext(context.Background(), `DROP SCHEMA `+schema+` CASCADE`)
		_ = admin.Close()
		t.Fatalf("active PostgreSQL schema = %q, want %q", activeSchema, schema)
	}

	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close isolated PostgreSQL connection: %v", err)
		}
		if _, err := admin.ExecContext(context.Background(), `DROP SCHEMA `+schema+` CASCADE`); err != nil {
			t.Errorf("drop isolated PostgreSQL schema %s: %v", schema, err)
		}
		if err := admin.Close(); err != nil {
			t.Errorf("close test database administrator connection: %v", err)
		}
	})

	return db, schemaURL
}
