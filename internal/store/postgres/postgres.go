// Package postgres implements persistence against PostgreSQL.
package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

const (
	connectionMaxLifetime = 30 * time.Minute
	connectionMaxIdleTime = 5 * time.Minute
)

// Repository is the PostgreSQL-backed store.
type Repository struct {
	db *sql.DB
}

// Open constructs and verifies a bounded PostgreSQL connection pool.
func Open(ctx context.Context, cfg struct {
	URL                                    string
	MaxOpenConnections, MaxIdleConnections int
}) (*Repository, error) {
	db, err := sql.Open("pgx", cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("open PostgreSQL: %w", err)
	}

	db.SetMaxOpenConns(cfg.MaxOpenConnections)
	db.SetMaxIdleConns(cfg.MaxIdleConnections)
	db.SetConnMaxLifetime(connectionMaxLifetime)
	db.SetConnMaxIdleTime(connectionMaxIdleTime)

	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("connect PostgreSQL: %w", err)
	}
	return &Repository{db: db}, nil
}

// Probe verifies that PostgreSQL is reachable within ctx.
func (r *Repository) Probe(ctx context.Context) error {
	if err := r.db.PingContext(ctx); err != nil {
		return fmt.Errorf("probe PostgreSQL: %w", err)
	}
	return nil
}

// Stats returns a snapshot of connection-pool state.
func (r *Repository) Stats() sql.DBStats {
	return r.db.Stats()
}

// Close releases all pool connections.
func (r *Repository) Close() error {
	return r.db.Close()
}
