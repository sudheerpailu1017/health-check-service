package domain

import (
	"encoding/base64"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestHealthStateValid(t *testing.T) {
	for _, state := range []HealthState{HealthHealthy, HealthUnhealthy, HealthUnknown} {
		if !state.Valid() {
			t.Errorf("%q.Valid() = false, want true", state)
		}
	}
	if HealthState("broken").Valid() {
		t.Error("broken health state is valid, want false")
	}
}

func TestHistoryCursorRoundTrip(t *testing.T) {
	in := HistoryCursor{
		CheckedAt: time.Date(2026, 8, 15, 10, 0, 0, 0, time.UTC),
		ID:        uuid.MustParse("11111111-1111-1111-1111-111111111111"),
	}

	encoded := in.Encode()
	out, err := DecodeHistoryCursor(encoded)

	if err != nil {
		t.Fatalf("DecodeHistoryCursor() error = %v", err)
	}
	if out != in {
		t.Errorf("DecodeHistoryCursor() = %+v, want %+v", out, in)
	}
}

func TestEndpointCursorRoundTripNormalizesTimestampToUTC(t *testing.T) {
	in := EndpointCursor{
		CreatedAt: time.Date(2026, 8, 15, 15, 30, 0, 0, time.FixedZone("IST", 5*60*60+30*60)),
		ID:        uuid.MustParse("22222222-2222-2222-2222-222222222222"),
	}

	out, err := DecodeEndpointCursor(in.Encode())

	if err != nil {
		t.Fatalf("DecodeEndpointCursor() error = %v", err)
	}
	if got, want := out.CreatedAt.Location(), time.UTC; got != want {
		t.Errorf("decoded timestamp location = %v, want UTC", got)
	}
	if got, want := out.CreatedAt, time.Date(2026, 8, 15, 10, 0, 0, 0, time.UTC); !got.Equal(want) {
		t.Errorf("decoded timestamp = %v, want %v", got, want)
	}
	if out.ID != in.ID {
		t.Errorf("decoded ID = %s, want %s", out.ID, in.ID)
	}
}

func TestTransitionCursorRoundTrip(t *testing.T) {
	in := TransitionCursor{
		TransitionedAt: time.Date(2026, 8, 15, 10, 0, 0, 0, time.UTC),
		ID:             uuid.MustParse("33333333-3333-3333-3333-333333333333"),
	}

	out, err := DecodeTransitionCursor(in.Encode())

	if err != nil {
		t.Fatalf("DecodeTransitionCursor() error = %v", err)
	}
	if out != in {
		t.Errorf("DecodeTransitionCursor() = %+v, want %+v", out, in)
	}
}

func TestCursorDecodersRejectInvalidInput(t *testing.T) {
	tests := []struct {
		name    string
		encoded string
	}{
		{name: "malformed base64", encoded: "%"},
		{name: "malformed JSON", encoded: base64.RawURLEncoding.EncodeToString([]byte("{"))},
		{name: "trailing JSON", encoded: base64.RawURLEncoding.EncodeToString([]byte(`{"timestamp":"2026-08-15T10:00:00Z","id":"11111111-1111-1111-1111-111111111111"} {}`))},
		{name: "zero timestamp", encoded: base64.RawURLEncoding.EncodeToString([]byte(`{"timestamp":"0001-01-01T00:00:00Z","id":"11111111-1111-1111-1111-111111111111"}`))},
		{name: "zero UUID", encoded: base64.RawURLEncoding.EncodeToString([]byte(`{"timestamp":"2026-08-15T10:00:00Z","id":"00000000-0000-0000-0000-000000000000"}`))},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, err := DecodeEndpointCursor(test.encoded); err == nil {
				t.Error("DecodeEndpointCursor() error = nil, want rejection")
			}
			if _, err := DecodeHistoryCursor(test.encoded); err == nil {
				t.Error("DecodeHistoryCursor() error = nil, want rejection")
			}
			if _, err := DecodeTransitionCursor(test.encoded); err == nil {
				t.Error("DecodeTransitionCursor() error = nil, want rejection")
			}
		})
	}
}

func TestTimeRangeValidate(t *testing.T) {
	from := time.Date(2026, 8, 15, 10, 0, 0, 0, time.UTC)
	to := from.Add(time.Hour)
	tests := []struct {
		name   string
		range_ TimeRange
		valid  bool
	}{
		{name: "valid", range_: TimeRange{From: from, To: to}, valid: true},
		{name: "zero from", range_: TimeRange{To: to}},
		{name: "zero to", range_: TimeRange{From: from}},
		{name: "equal bounds", range_: TimeRange{From: from, To: from}},
		{name: "reversed bounds", range_: TimeRange{From: to, To: from}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := test.range_.Validate()
			if test.valid && err != nil {
				t.Errorf("Validate() error = %v, want nil", err)
			}
			if !test.valid && err == nil {
				t.Error("Validate() error = nil, want rejection")
			}
		})
	}
}
