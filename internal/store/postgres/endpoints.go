package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/sudheerpailu/health-check-service/internal/domain"
)

const endpointColumns = `
	id, name, url, normalized_url, interval_seconds,
	expected_status_code, enabled, disabled_at, current_state,
	next_check_at, last_checked_at, lease_owner, lease_token,
	lease_until, created_at, updated_at`

// CreateEndpoint validates and stores a new endpoint.
func (r *Repository) CreateEndpoint(ctx context.Context, params domain.CreateEndpointParams) (domain.Endpoint, error) {
	name := strings.TrimSpace(params.Name)
	if utf8.RuneCountInString(name) > 120 {
		return domain.Endpoint{}, fmt.Errorf("endpoint name must contain at most 120 Unicode characters")
	}
	if params.IntervalSeconds < 5 || params.IntervalSeconds > 86400 {
		return domain.Endpoint{}, fmt.Errorf("endpoint interval seconds must be between 5 and 86400")
	}
	if params.ExpectedStatusCode < 100 || params.ExpectedStatusCode > 599 {
		return domain.Endpoint{}, fmt.Errorf("endpoint expected status code must be between 100 and 599")
	}

	normalizedURL, err := normalizeEndpointURL(params.URL)
	if err != nil {
		return domain.Endpoint{}, err
	}

	query := `
		INSERT INTO endpoints (
			name, url, normalized_url, interval_seconds, expected_status_code
		) VALUES ($1, $2, $3, $4, $5)
		RETURNING ` + endpointColumns
	endpoint, err := scanEndpoint(r.db.QueryRowContext(
		ctx, query, name, params.URL, normalizedURL,
		params.IntervalSeconds, params.ExpectedStatusCode,
	))
	if err != nil {
		return domain.Endpoint{}, mapEndpointError("create endpoint", err)
	}
	return endpoint, nil
}

// GetEndpoint returns one endpoint by ID.
func (r *Repository) GetEndpoint(ctx context.Context, id uuid.UUID) (domain.Endpoint, error) {
	endpoint, err := scanEndpoint(r.db.QueryRowContext(
		ctx, `SELECT `+endpointColumns+` FROM endpoints WHERE id = $1`, id,
	))
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Endpoint{}, domain.ErrNotFound
	}
	if err != nil {
		return domain.Endpoint{}, mapEndpointError("get endpoint", err)
	}
	return endpoint, nil
}

// ListEndpoints returns a stable descending page.
func (r *Repository) ListEndpoints(ctx context.Context, limit int) ([]domain.Endpoint, error) {
	if limit < 1 || limit > 200 {
		return nil, fmt.Errorf("endpoint list limit must be between 1 and 200")
	}
	rows, err := r.db.QueryContext(ctx, `
		SELECT `+endpointColumns+`
		FROM endpoints
		ORDER BY created_at DESC, id DESC
		LIMIT $1`, limit)
	if err != nil {
		return nil, mapEndpointError("list endpoints", err)
	}
	defer rows.Close()

	endpoints := make([]domain.Endpoint, 0, limit)
	for rows.Next() {
		endpoint, err := scanEndpoint(rows)
		if err != nil {
			return nil, mapEndpointError("scan listed endpoint", err)
		}
		endpoints = append(endpoints, endpoint)
	}
	if err := rows.Err(); err != nil {
		return nil, mapEndpointError("iterate listed endpoints", err)
	}
	if err := rows.Close(); err != nil {
		return nil, mapEndpointError("close listed endpoints", err)
	}
	return endpoints, nil
}

// DisableEndpoint prevents future scheduling and invalidates any lease while
// preserving the endpoint's last known state and history.
func (r *Repository) DisableEndpoint(ctx context.Context, id uuid.UUID) (domain.Endpoint, error) {
	return r.setEndpointEnabled(ctx, id, false)
}

// EnableEndpoint schedules an immediate check without changing the last known
// state, last check timestamp, history, or transitions.
func (r *Repository) EnableEndpoint(ctx context.Context, id uuid.UUID) (domain.Endpoint, error) {
	return r.setEndpointEnabled(ctx, id, true)
}

// DeleteEndpoint permanently deletes a disabled endpoint. Foreign-key
// cascades remove its check history and state transitions in the same
// transaction.
func (r *Repository) DeleteEndpoint(ctx context.Context, id uuid.UUID) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return mapEndpointError("begin delete endpoint", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	var enabled bool
	if err := tx.QueryRowContext(ctx, `SELECT enabled FROM endpoints WHERE id = $1 FOR UPDATE`, id).Scan(&enabled); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return domain.ErrNotFound
		}
		return mapEndpointError("lock endpoint for deletion", err)
	}
	if enabled {
		return domain.ErrEndpointEnabled
	}

	result, err := tx.ExecContext(ctx, `DELETE FROM endpoints WHERE id = $1`, id)
	if err != nil {
		return mapEndpointError("delete endpoint", err)
	}
	deleted, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("read deleted endpoint count: %w", err)
	}
	if deleted != 1 {
		return domain.ErrNotFound
	}
	if err := tx.Commit(); err != nil {
		return mapEndpointError("commit delete endpoint", err)
	}
	committed = true
	return nil
}

func (r *Repository) setEndpointEnabled(ctx context.Context, id uuid.UUID, enabled bool) (domain.Endpoint, error) {
	action := "disable endpoint"
	if enabled {
		action = "enable endpoint"
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return domain.Endpoint{}, mapEndpointError("begin "+action, err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	current, err := scanEndpoint(tx.QueryRowContext(
		ctx, `SELECT `+endpointColumns+` FROM endpoints WHERE id = $1 FOR UPDATE`, id,
	))
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Endpoint{}, domain.ErrNotFound
	}
	if err != nil {
		return domain.Endpoint{}, mapEndpointError("lock endpoint to "+action, err)
	}
	var query string
	if current.Enabled == enabled {
		if enabled {
			return domain.Endpoint{}, domain.ErrConflict
		}
		if current.LeaseOwner == nil && current.LeaseToken == nil && current.LeaseUntil == nil {
			if err := tx.Commit(); err != nil {
				return domain.Endpoint{}, mapEndpointError("commit "+action, err)
			}
			committed = true
			return current, nil
		}
		query = `
			UPDATE endpoints
			SET lease_owner = NULL, lease_token = NULL, lease_until = NULL,
				updated_at = now()
			WHERE id = $1 AND enabled = false
			RETURNING ` + endpointColumns
	} else {
		query = `
			UPDATE endpoints
			SET enabled = false, disabled_at = now(),
				lease_owner = NULL, lease_token = NULL, lease_until = NULL,
				updated_at = now()
			WHERE id = $1 AND enabled = true
			RETURNING ` + endpointColumns
		if enabled {
			query = `
				UPDATE endpoints
				SET enabled = true, disabled_at = NULL, next_check_at = now(),
					lease_owner = NULL, lease_token = NULL, lease_until = NULL,
					updated_at = now()
				WHERE id = $1 AND enabled = false
				RETURNING ` + endpointColumns
		}
	}
	endpoint, err := scanEndpoint(tx.QueryRowContext(ctx, query, id))
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Endpoint{}, domain.ErrConflict
	}
	if err != nil {
		return domain.Endpoint{}, mapEndpointError(action, err)
	}
	if err := tx.Commit(); err != nil {
		return domain.Endpoint{}, mapEndpointError("commit "+action, err)
	}
	committed = true
	return endpoint, nil
}

type endpointScanner interface {
	Scan(...any) error
}

func scanEndpoint(scanner endpointScanner) (domain.Endpoint, error) {
	var endpoint domain.Endpoint
	err := scanner.Scan(
		&endpoint.ID, &endpoint.Name, &endpoint.URL, &endpoint.NormalizedURL,
		&endpoint.IntervalSeconds, &endpoint.ExpectedStatusCode,
		&endpoint.Enabled, &endpoint.DisabledAt, &endpoint.CurrentState,
		&endpoint.NextCheckAt, &endpoint.LastCheckedAt, &endpoint.LeaseOwner,
		&endpoint.LeaseToken, &endpoint.LeaseUntil, &endpoint.CreatedAt,
		&endpoint.UpdatedAt,
	)
	if err != nil {
		return domain.Endpoint{}, err
	}
	endpoint.NextCheckAt = endpoint.NextCheckAt.UTC()
	endpoint.CreatedAt = endpoint.CreatedAt.UTC()
	endpoint.UpdatedAt = endpoint.UpdatedAt.UTC()
	toUTC(endpoint.DisabledAt)
	toUTC(endpoint.LastCheckedAt)
	toUTC(endpoint.LeaseUntil)
	return endpoint, nil
}

func toUTC(value *time.Time) {
	if value != nil {
		*value = value.UTC()
	}
}

func normalizeEndpointURL(raw string) (string, error) {
	parsed, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("invalid endpoint URL")
	}
	if parsed.User != nil {
		return "", fmt.Errorf("endpoint URL must not contain embedded credentials")
	}
	scheme := strings.ToLower(parsed.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", fmt.Errorf("endpoint URL scheme must be http or https")
	}
	hostname := strings.ToLower(parsed.Hostname())
	if hostname == "" {
		return "", fmt.Errorf("endpoint URL must contain a nonempty host")
	}

	portText, hasPort := explicitEndpointPort(parsed.Host)
	port := uint64(0)
	if hasPort {
		port, err = strconv.ParseUint(portText, 10, 16)
		if err != nil || port == 0 {
			return "", fmt.Errorf("endpoint URL port must be between 1 and 65535")
		}
	}
	if (scheme == "http" && port == 80) || (scheme == "https" && port == 443) {
		hasPort = false
	}
	if hasPort {
		parsed.Host = net.JoinHostPort(hostname, strconv.FormatUint(port, 10))
	} else if strings.Contains(hostname, ":") {
		parsed.Host = "[" + hostname + "]"
	} else {
		parsed.Host = hostname
	}
	parsed.Scheme = scheme
	parsed.Fragment = ""
	parsed.RawFragment = ""
	return parsed.String(), nil
}

func explicitEndpointPort(host string) (string, bool) {
	if strings.HasPrefix(host, "[") {
		closingBracket := strings.LastIndexByte(host, ']')
		if closingBracket >= 0 && closingBracket+1 < len(host) && host[closingBracket+1] == ':' {
			return host[closingBracket+2:], true
		}
		return "", false
	}
	colon := strings.LastIndexByte(host, ':')
	if colon < 0 {
		return "", false
	}
	return host[colon+1:], true
}

func mapEndpointError(action string, err error) error {
	var postgresError *pgconn.PgError
	if errors.As(err, &postgresError) && postgresError.Code == "23505" {
		return fmt.Errorf("%s: %w", action, domain.ErrConflict)
	}
	return fmt.Errorf("%s: %w", action, err)
}
