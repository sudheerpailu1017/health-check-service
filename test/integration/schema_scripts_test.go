//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/sudheerpailu/health-check-service/internal/config"
	"github.com/sudheerpailu/health-check-service/internal/store/postgres"
	"github.com/sudheerpailu/health-check-service/test/integration"
)

func TestInitialSchemaScriptCreatesRequiredObjects(t *testing.T) {
	db := integration.OpenCleanDatabase(t)
	integration.ApplyNumberedSQLScripts(t, db, "../../migrations")

	for _, table := range []string{"endpoints", "check_results", "state_transitions"} {
		var exists bool
		if err := db.QueryRow(`SELECT to_regclass($1) IS NOT NULL`, table).Scan(&exists); err != nil {
			t.Fatalf("inspect table %s: %v", table, err)
		}
		if !exists {
			t.Errorf("required table %s does not exist", table)
		}
	}

	for _, column := range []string{"lease_owner", "lease_token", "lease_until"} {
		var exists bool
		err := db.QueryRow(`
			SELECT EXISTS (
				SELECT 1
				FROM information_schema.columns
				WHERE table_schema = current_schema()
				  AND table_name = 'endpoints'
				  AND column_name = $1
			)`, column).Scan(&exists)
		if err != nil {
			t.Fatalf("inspect endpoints.%s: %v", column, err)
		}
		if !exists {
			t.Errorf("required column endpoints.%s does not exist", column)
		}
	}

	for _, index := range []string{"endpoints_due_idx", "check_results_history_idx", "state_transitions_history_idx"} {
		var exists bool
		if err := db.QueryRow(`SELECT to_regclass($1) IS NOT NULL`, index).Scan(&exists); err != nil {
			t.Fatalf("inspect index %s: %v", index, err)
		}
		if !exists {
			t.Errorf("required index %s does not exist", index)
		}
	}

	t.Run("endpoint bounds and lease tuple", func(t *testing.T) {
		assertEndpointAccepted(t, db, "", 5, 100, false)
		assertEndpointAccepted(t, db, strings.Repeat("界", 120), 86400, 599, true)
		assertEndpointRejected(t, db, strings.Repeat("界", 121), 30, 200, false)
		assertEndpointRejected(t, db, "interval-too-small", 4, 200, false)
		assertEndpointRejected(t, db, "interval-too-large", 86401, 200, false)
		assertEndpointRejected(t, db, "status-too-small", 30, 99, false)
		assertEndpointRejected(t, db, "status-too-large", 30, 600, false)

		_, err := db.Exec(`
			INSERT INTO endpoints (
				url, normalized_url, interval_seconds, expected_status_code, lease_owner
			) VALUES ($1, $1, 30, 200, 'worker-a')`, uniqueURL("partial-lease"))
		if err == nil {
			t.Fatal("partial lease tuple was accepted")
		}
	})

	t.Run("history constraints and cascades", func(t *testing.T) {
		endpointID := insertEndpoint(t, db, uniqueURL("cascade"))
		scheduledFor := "2026-08-15T00:00:00Z"
		if _, err := db.Exec(`
			INSERT INTO check_results (
				endpoint_id, scheduled_for, checked_at, status_code, latency_ms, state
			) VALUES ($1, $2, $2, 200, 0, 'healthy')`, endpointID, scheduledFor); err != nil {
			t.Fatalf("insert valid check result: %v", err)
		}
		if _, err := db.Exec(`
			INSERT INTO state_transitions (
				endpoint_id, scheduled_for, transitioned_at, from_state, to_state
			) VALUES ($1, $2, $2, 'unknown', 'healthy')`, endpointID, scheduledFor); err != nil {
			t.Fatalf("insert valid state transition: %v", err)
		}

		if _, err := db.Exec(`
			INSERT INTO check_results (
				endpoint_id, scheduled_for, checked_at, latency_ms, state
			) VALUES ($1, '2026-08-15T00:00:01Z', now(), -1, 'healthy')`, endpointID); err == nil {
			t.Error("negative latency was accepted")
		}
		if _, err := db.Exec(`
			INSERT INTO check_results (
				endpoint_id, scheduled_for, checked_at, latency_ms, state
			) VALUES ($1, '2026-08-15T00:00:02Z', now(), 0, 'unknown')`, endpointID); err == nil {
			t.Error("unknown check-result state was accepted")
		}
		if _, err := db.Exec(`
			INSERT INTO state_transitions (
				endpoint_id, scheduled_for, transitioned_at, from_state, to_state
			) VALUES ($1, '2026-08-15T00:00:03Z', now(), 'healthy', 'healthy')`, endpointID); err == nil {
			t.Error("no-op state transition was accepted")
		}

		if _, err := db.Exec(`DELETE FROM endpoints WHERE id = $1`, endpointID); err != nil {
			t.Fatalf("delete endpoint: %v", err)
		}
		assertCount(t, db, "check_results", 0)
		assertCount(t, db, "state_transitions", 0)
	})
}

func TestPostgresPoolAndProbe(t *testing.T) {
	_, databaseURL := integration.OpenCleanDatabaseURL(t)

	var cfg config.Config
	cfg.Database.URL = databaseURL
	cfg.Database.MaxOpenConnections = 3
	cfg.Database.MaxIdleConnections = 1

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	repository, err := postgres.Open(ctx, cfg.Database)
	if err != nil {
		t.Fatalf("open PostgreSQL repository: %v", err)
	}
	t.Cleanup(func() {
		if err := repository.Close(); err != nil {
			t.Errorf("close PostgreSQL repository: %v", err)
		}
	})

	if got := repository.Stats().MaxOpenConnections; got != cfg.Database.MaxOpenConnections {
		t.Errorf("maximum open connections = %d, want %d", got, cfg.Database.MaxOpenConnections)
	}
	if err := repository.Probe(ctx); err != nil {
		t.Fatalf("probe PostgreSQL: %v", err)
	}

	canceled, cancelProbe := context.WithCancel(context.Background())
	cancelProbe()
	if err := repository.Probe(canceled); err == nil {
		t.Fatal("probe with canceled context returned nil")
	}
}

func TestVerifySchemaPassesAfterScripts(t *testing.T) {
	_, repository := verifySchemaFixture(t)
	if err := repository.VerifySchema(context.Background()); err != nil {
		t.Fatalf("verify complete prerequisite schema: %v", err)
	}
}

func TestVerifySchemaReportsEveryRequiredObjectCategory(t *testing.T) {
	mutations := []struct {
		name      string
		statement string
		missing   string
	}{
		{name: "table endpoints", statement: `DROP TABLE endpoints CASCADE`, missing: "endpoints"},
		{name: "table check_results", statement: `DROP TABLE check_results CASCADE`, missing: "check_results"},
		{name: "table state_transitions", statement: `DROP TABLE state_transitions CASCADE`, missing: "state_transitions"},
		{name: "column lease_owner", statement: `ALTER TABLE endpoints DROP CONSTRAINT endpoints_check; ALTER TABLE endpoints DROP COLUMN lease_owner`, missing: "endpoints.lease_owner"},
		{name: "column lease_token", statement: `ALTER TABLE endpoints DROP CONSTRAINT endpoints_check; ALTER TABLE endpoints DROP COLUMN lease_token`, missing: "endpoints.lease_token"},
		{name: "column lease_until", statement: `ALTER TABLE endpoints DROP CONSTRAINT endpoints_check; ALTER TABLE endpoints DROP COLUMN lease_until`, missing: "endpoints.lease_until"},
		{name: "column next_check_at", statement: `DROP INDEX endpoints_due_idx; ALTER TABLE endpoints DROP COLUMN next_check_at; CREATE INDEX endpoints_due_idx ON endpoints (id) WHERE enabled = true`, missing: "endpoints.next_check_at"},
		{name: "column enabled", statement: `DROP INDEX endpoints_due_idx; ALTER TABLE endpoints DROP COLUMN enabled; CREATE INDEX endpoints_due_idx ON endpoints (next_check_at, id)`, missing: "endpoints.enabled"},
		{name: "unique endpoint normalized URL", statement: `ALTER TABLE endpoints DROP CONSTRAINT endpoints_normalized_url_key`, missing: "endpoints.normalized_url"},
		{name: "unique check schedule", statement: `ALTER TABLE check_results DROP CONSTRAINT check_results_endpoint_id_scheduled_for_key`, missing: "check_results.endpoint_id,check_results.scheduled_for"},
		{name: "cascade check result foreign key", statement: `ALTER TABLE check_results DROP CONSTRAINT check_results_endpoint_id_fkey`, missing: "check_results.endpoint_id"},
		{name: "cascade transition foreign key", statement: `ALTER TABLE state_transitions DROP CONSTRAINT state_transitions_endpoint_id_fkey`, missing: "state_transitions.endpoint_id"},
		{name: "due index", statement: `DROP INDEX endpoints_due_idx`, missing: "endpoints_due_idx"},
		{name: "history index", statement: `DROP INDEX check_results_history_idx`, missing: "check_results_history_idx"},
		{name: "transition index", statement: `DROP INDEX state_transitions_history_idx`, missing: "state_transitions_history_idx"},
	}

	for _, mutation := range mutations {
		t.Run(mutation.name, func(t *testing.T) {
			db, repository := verifySchemaFixture(t)
			if _, err := db.Exec(mutation.statement); err != nil {
				t.Fatalf("mutate prerequisite schema: %v", err)
			}

			err := repository.VerifySchema(context.Background())
			if err == nil {
				t.Fatalf("VerifySchema returned nil after removing %s", mutation.missing)
			}
			if !strings.HasPrefix(err.Error(), "prerequisite database schema:") {
				t.Errorf("VerifySchema error %q does not have prerequisite prefix", err)
			}
			if !strings.Contains(err.Error(), mutation.missing) {
				t.Errorf("VerifySchema error %q does not name %s", err, mutation.missing)
			}
		})
	}
}

func TestVerifySchemaInspectionFailureRetainsContext(t *testing.T) {
	_, repository := verifySchemaFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := repository.VerifySchema(ctx)
	if err == nil {
		t.Fatal("VerifySchema returned nil with canceled context")
	}
	if !strings.Contains(err.Error(), "inspect prerequisite database schema") {
		t.Errorf("VerifySchema inspection error lacks context: %v", err)
	}
	if !strings.Contains(err.Error(), "context canceled") {
		t.Errorf("VerifySchema inspection error lost cause: %v", err)
	}
}

func verifySchemaFixture(t *testing.T) (*sql.DB, *postgres.Repository) {
	t.Helper()
	db, databaseURL := integration.OpenCleanDatabaseURL(t)
	integration.ApplyNumberedSQLScripts(t, db, "../../migrations")

	var cfg config.Config
	cfg.Database.URL = databaseURL
	cfg.Database.MaxOpenConnections = 3
	cfg.Database.MaxIdleConnections = 1
	repository, err := postgres.Open(context.Background(), cfg.Database)
	if err != nil {
		t.Fatalf("open PostgreSQL repository: %v", err)
	}
	t.Cleanup(func() {
		if err := repository.Close(); err != nil {
			t.Errorf("close PostgreSQL repository: %v", err)
		}
	})
	return db, repository
}

func assertEndpointAccepted(t *testing.T, db *sql.DB, name string, interval, status int, withLease bool) {
	t.Helper()
	url := uniqueURL("accepted")
	if withLease {
		_, err := db.Exec(`
			INSERT INTO endpoints (
				name, url, normalized_url, interval_seconds, expected_status_code,
				lease_owner, lease_token, lease_until
			) VALUES ($1, $2, $2, $3, $4, 'worker-a', $5, now() + interval '15 seconds')`,
			name, url, interval, status, uuid.New())
		if err != nil {
			t.Fatalf("insert valid leased endpoint: %v", err)
		}
		return
	}
	_, err := db.Exec(`
		INSERT INTO endpoints (name, url, normalized_url, interval_seconds, expected_status_code)
		VALUES ($1, $2, $2, $3, $4)`, name, url, interval, status)
	if err != nil {
		t.Fatalf("insert valid endpoint: %v", err)
	}
}

func assertEndpointRejected(t *testing.T, db *sql.DB, name string, interval, status int, withLease bool) {
	t.Helper()
	url := uniqueURL("rejected")
	var err error
	if withLease {
		_, err = db.Exec(`
			INSERT INTO endpoints (
				name, url, normalized_url, interval_seconds, expected_status_code,
				lease_owner, lease_token, lease_until
			) VALUES ($1, $2, $2, $3, $4, 'worker-a', $5, now() + interval '15 seconds')`,
			name, url, interval, status, uuid.New())
	} else {
		_, err = db.Exec(`
			INSERT INTO endpoints (name, url, normalized_url, interval_seconds, expected_status_code)
			VALUES ($1, $2, $2, $3, $4)`, name, url, interval, status)
	}
	if err == nil {
		t.Fatalf("invalid endpoint was accepted: name length=%d interval=%d status=%d", len([]rune(name)), interval, status)
	}
}

func insertEndpoint(t *testing.T, db *sql.DB, rawURL string) uuid.UUID {
	t.Helper()
	var id uuid.UUID
	err := db.QueryRow(`
		INSERT INTO endpoints (url, normalized_url, interval_seconds, expected_status_code)
		VALUES ($1, $1, 30, 200)
		RETURNING id`, rawURL).Scan(&id)
	if err != nil {
		t.Fatalf("insert endpoint: %v", err)
	}
	return id
}

func assertCount(t *testing.T, db *sql.DB, table string, want int) {
	t.Helper()
	var got int
	if err := db.QueryRow(`SELECT count(*) FROM ` + table).Scan(&got); err != nil {
		t.Fatalf("count %s: %v", table, err)
	}
	if got != want {
		t.Errorf("%s count = %d, want %d", table, got, want)
	}
}

func uniqueURL(label string) string {
	return fmt.Sprintf("https://%s-%s.example.com", label, uuid.NewString())
}
