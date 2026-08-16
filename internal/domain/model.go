package domain

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
)

type HealthState string

const (
	HealthUnknown   HealthState = "unknown"
	HealthHealthy   HealthState = "healthy"
	HealthUnhealthy HealthState = "unhealthy"
)

func (s HealthState) Valid() bool {
	return s == HealthUnknown || s == HealthHealthy || s == HealthUnhealthy
}

type CheckJob struct {
	EndpointID         uuid.UUID
	URL                string
	ExpectedStatusCode int
	ScheduledFor       time.Time
	IntervalSeconds    int
	LeaseOwner         string
	LeaseToken         uuid.UUID
	LeaseUntil         time.Time
}

type CheckResult struct {
	CheckedAt  time.Time
	StatusCode *int
	Latency    time.Duration
	State      HealthState
	ErrorType  string
}

type Endpoint struct {
	ID                                  uuid.UUID
	Name, URL, NormalizedURL            string
	IntervalSeconds, ExpectedStatusCode int
	Enabled                             bool
	DisabledAt, LastCheckedAt           *time.Time
	CurrentState                        HealthState
	NextCheckAt, CreatedAt, UpdatedAt   time.Time
	LeaseOwner                          *string
	LeaseToken                          *uuid.UUID
	LeaseUntil                          *time.Time
}

type CreateEndpointParams struct {
	Name, URL                           string
	IntervalSeconds, ExpectedStatusCode int
}

type CheckRecord struct {
	ID, EndpointID          uuid.UUID
	ScheduledFor, CheckedAt time.Time
	StatusCode              *int
	Latency                 time.Duration
	State                   HealthState
	ErrorType               string
}

type StateTransition struct {
	ID, EndpointID               uuid.UUID
	ScheduledFor, TransitionedAt time.Time
	FromState, ToState           HealthState
}

type TimeRange struct {
	From, To time.Time
}

func (r TimeRange) Validate() error {
	if r.From.IsZero() || r.To.IsZero() {
		return errors.New("time range bounds must be non-zero")
	}
	if !r.From.Before(r.To) {
		return errors.New("time range from must be before to")
	}
	return nil
}

type EndpointCursor struct {
	CreatedAt time.Time
	ID        uuid.UUID
}

func (c EndpointCursor) Encode() string {
	return encodeCursor(c.CreatedAt, c.ID)
}

func DecodeEndpointCursor(encoded string) (EndpointCursor, error) {
	timestamp, id, err := decodeCursor(encoded)
	return EndpointCursor{CreatedAt: timestamp, ID: id}, err
}

type HistoryCursor struct {
	CheckedAt time.Time
	ID        uuid.UUID
}

func (c HistoryCursor) Encode() string {
	return encodeCursor(c.CheckedAt, c.ID)
}

func DecodeHistoryCursor(encoded string) (HistoryCursor, error) {
	timestamp, id, err := decodeCursor(encoded)
	return HistoryCursor{CheckedAt: timestamp, ID: id}, err
}

type TransitionCursor struct {
	TransitionedAt time.Time
	ID             uuid.UUID
}

func (c TransitionCursor) Encode() string {
	return encodeCursor(c.TransitionedAt, c.ID)
}

func DecodeTransitionCursor(encoded string) (TransitionCursor, error) {
	timestamp, id, err := decodeCursor(encoded)
	return TransitionCursor{TransitionedAt: timestamp, ID: id}, err
}

type cursorPayload struct {
	Timestamp time.Time `json:"timestamp"`
	ID        uuid.UUID `json:"id"`
}

func encodeCursor(timestamp time.Time, id uuid.UUID) string {
	payload, err := json.Marshal(cursorPayload{Timestamp: timestamp.UTC(), ID: id})
	if err != nil {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString(payload)
}

func decodeCursor(encoded string) (time.Time, uuid.UUID, error) {
	payload, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return time.Time{}, uuid.Nil, err
	}

	var cursor cursorPayload
	if err := json.Unmarshal(payload, &cursor); err != nil {
		return time.Time{}, uuid.Nil, err
	}
	if cursor.Timestamp.IsZero() {
		return time.Time{}, uuid.Nil, errors.New("cursor timestamp must be non-zero")
	}
	if cursor.ID == uuid.Nil {
		return time.Time{}, uuid.Nil, errors.New("cursor ID must be non-zero")
	}
	return cursor.Timestamp.UTC(), cursor.ID, nil
}
