//go:build integration

package integration

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/sudheerpailu/health-check-service/internal/domain"
)

func TestCreateEndpointReturnsCanonicalFieldsAndNormalizesURLAndName(t *testing.T) {
	fx := newEndpointRepositoryFixture(t)
	before := fx.databaseNow()
	submittedURL := "HTTPS://Example.COM:443/a%2Fb?next=%2Fready#ignored"

	created, err := fx.repo.CreateEndpoint(context.Background(), domain.CreateEndpointParams{
		Name:               "\u2003 payments \u00a0",
		URL:                submittedURL,
		IntervalSeconds:    30,
		ExpectedStatusCode: 204,
	})
	after := fx.databaseNow()
	if err != nil {
		t.Fatalf("CreateEndpoint() error = %v", err)
	}

	if created.ID == uuid.Nil {
		t.Error("CreateEndpoint() ID is nil")
	}
	if created.Name != "payments" {
		t.Errorf("CreateEndpoint() Name = %q, want payments", created.Name)
	}
	if created.URL != submittedURL {
		t.Errorf("CreateEndpoint() URL = %q, want submitted URL %q", created.URL, submittedURL)
	}
	if created.NormalizedURL != "https://example.com/a%2Fb?next=%2Fready" {
		t.Errorf("CreateEndpoint() NormalizedURL = %q", created.NormalizedURL)
	}
	if created.IntervalSeconds != 30 || created.ExpectedStatusCode != 204 {
		t.Errorf("CreateEndpoint() numeric fields = (%d, %d), want (30, 204)", created.IntervalSeconds, created.ExpectedStatusCode)
	}
	if !created.Enabled || created.CurrentState != domain.HealthUnknown {
		t.Errorf("CreateEndpoint() state = (enabled %v, %q), want (true, unknown)", created.Enabled, created.CurrentState)
	}
	if created.DisabledAt != nil || created.LastCheckedAt != nil || created.LeaseOwner != nil || created.LeaseToken != nil || created.LeaseUntil != nil {
		t.Errorf("CreateEndpoint() nullable fields = %#v, want all nil", created)
	}
	for name, value := range map[string]time.Time{"next_check_at": created.NextCheckAt, "created_at": created.CreatedAt, "updated_at": created.UpdatedAt} {
		if value.Before(before) || value.After(after) {
			t.Errorf("CreateEndpoint() %s = %v, want between PostgreSQL times %v and %v", name, value, before, after)
		}
	}
	for name, value := range map[string]time.Time{"next_check_at": created.NextCheckAt, "created_at": created.CreatedAt, "updated_at": created.UpdatedAt} {
		if value.Location() != time.UTC {
			t.Errorf("CreateEndpoint() %s location = %v, want UTC", name, value.Location())
		}
	}
}

func TestCreateEndpointNormalizesOnlyMatchingDefaultPorts(t *testing.T) {
	tests := []struct {
		name string
		url  string
		want string
	}{
		{name: "http default", url: "HTTP://EXAMPLE.COM:80/health", want: "http://example.com/health"},
		{name: "https default", url: "HTTPS://EXAMPLE.COM:443/health", want: "https://example.com/health"},
		{name: "http numeric default", url: "http://EXAMPLE.COM:00080/health", want: "http://example.com/health"},
		{name: "https numeric default", url: "https://EXAMPLE.COM:00443/health", want: "https://example.com/health"},
		{name: "http nondefault", url: "http://EXAMPLE.COM:443/health", want: "http://example.com:443/health"},
		{name: "https nondefault", url: "https://EXAMPLE.COM:80/health", want: "https://example.com:80/health"},
		{name: "numeric nondefault", url: "https://EXAMPLE.COM:00080/health", want: "https://example.com:80/health"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fx := newEndpointRepositoryFixture(t)
			created, err := fx.repo.CreateEndpoint(context.Background(), domain.CreateEndpointParams{
				URL: tt.url, IntervalSeconds: 5, ExpectedStatusCode: 100,
			})
			if err != nil {
				t.Fatalf("CreateEndpoint() error = %v", err)
			}
			if created.NormalizedURL != tt.want {
				t.Errorf("CreateEndpoint() NormalizedURL = %q, want %q", created.NormalizedURL, tt.want)
			}
		})
	}
}

func TestCreateEndpointRejectsCredentialsWithoutPersistingOrEchoingThem(t *testing.T) {
	fx := newEndpointRepositoryFixture(t)
	_, err := fx.repo.CreateEndpoint(context.Background(), domain.CreateEndpointParams{
		URL: "https://private-user:super-secret@example.com/health", IntervalSeconds: 30, ExpectedStatusCode: 200,
	})
	if err == nil {
		t.Fatal("CreateEndpoint() error = nil, want embedded-credentials rejection")
	}
	if strings.Contains(err.Error(), "private-user") || strings.Contains(err.Error(), "super-secret") {
		t.Errorf("CreateEndpoint() error disclosed submitted credentials: %q", err)
	}
	if fx.countAllEndpoints() != 0 {
		t.Error("CreateEndpoint() persisted a credential-bearing endpoint")
	}
}

func TestCreateEndpointRejectsInvalidExplicitPortsWithoutPersisting(t *testing.T) {
	tests := []struct {
		name string
		url  string
	}{
		{name: "zero", url: "https://example.com:0/health"},
		{name: "zero padded zero", url: "https://example.com:00000/health"},
		{name: "above maximum", url: "https://example.com:65536/health"},
		{name: "empty", url: "https://example.com:/health"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fx := newEndpointRepositoryFixture(t)
			_, err := fx.repo.CreateEndpoint(context.Background(), domain.CreateEndpointParams{
				URL: tt.url, IntervalSeconds: 30, ExpectedStatusCode: 200,
			})
			if err == nil {
				t.Fatal("CreateEndpoint() error = nil, want invalid-port rejection")
			}
			if fx.countAllEndpoints() != 0 {
				t.Error("CreateEndpoint() persisted an endpoint with an invalid port")
			}
		})
	}
}

func TestCreateEndpointAcceptsOptionalName(t *testing.T) {
	fx := newEndpointRepositoryFixture(t)
	created, err := fx.repo.CreateEndpoint(context.Background(), domain.CreateEndpointParams{
		Name: "  \t ", URL: "https://nameless.example.com/health",
		IntervalSeconds: 30, ExpectedStatusCode: 200,
	})
	if err != nil {
		t.Fatalf("CreateEndpoint() error = %v", err)
	}
	if created.Name != "" {
		t.Errorf("CreateEndpoint() Name = %q, want empty", created.Name)
	}
}

func TestCreateEndpointValidatesDirectCallerInput(t *testing.T) {
	valid120Runes := strings.Repeat("界", 120)
	tests := []struct {
		name   string
		params domain.CreateEndpointParams
		ok     bool
	}{
		{name: "120 Unicode characters", params: domain.CreateEndpointParams{Name: valid120Runes, URL: "https://valid-name.example", IntervalSeconds: 5, ExpectedStatusCode: 599}, ok: true},
		{name: "121 Unicode characters", params: domain.CreateEndpointParams{Name: valid120Runes + "界", URL: "https://long-name.example", IntervalSeconds: 5, ExpectedStatusCode: 200}},
		{name: "empty host", params: domain.CreateEndpointParams{URL: "https:///health", IntervalSeconds: 5, ExpectedStatusCode: 200}},
		{name: "missing scheme", params: domain.CreateEndpointParams{URL: "example.com/health", IntervalSeconds: 5, ExpectedStatusCode: 200}},
		{name: "interval below", params: domain.CreateEndpointParams{URL: "https://interval-low.example", IntervalSeconds: 4, ExpectedStatusCode: 200}},
		{name: "interval above", params: domain.CreateEndpointParams{URL: "https://interval-high.example", IntervalSeconds: 86401, ExpectedStatusCode: 200}},
		{name: "status below", params: domain.CreateEndpointParams{URL: "https://status-low.example", IntervalSeconds: 5, ExpectedStatusCode: 99}},
		{name: "status above", params: domain.CreateEndpointParams{URL: "https://status-high.example", IntervalSeconds: 5, ExpectedStatusCode: 600}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fx := newEndpointRepositoryFixture(t)
			_, err := fx.repo.CreateEndpoint(context.Background(), tt.params)
			if tt.ok && err != nil {
				t.Fatalf("CreateEndpoint() error = %v", err)
			}
			if !tt.ok && err == nil {
				t.Fatal("CreateEndpoint() error = nil, want validation error")
			}
		})
	}
}

func TestCreateEndpointDuplicateNormalizedURLConflicts(t *testing.T) {
	fx := newEndpointRepositoryFixture(t)
	first := domain.CreateEndpointParams{Name: "payments", URL: "HTTPS://Example.COM:443/health", IntervalSeconds: 30, ExpectedStatusCode: 200}
	second := domain.CreateEndpointParams{Name: "payments-copy", URL: "https://example.com/health#other", IntervalSeconds: 30, ExpectedStatusCode: 200}
	if _, err := fx.repo.CreateEndpoint(context.Background(), first); err != nil {
		t.Fatalf("first CreateEndpoint() error = %v", err)
	}

	_, err := fx.repo.CreateEndpoint(context.Background(), second)
	if !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("duplicate CreateEndpoint() error = %v, want ErrConflict", err)
	}
}

func TestCreateEndpointDuplicateNumericDefaultPortConflicts(t *testing.T) {
	fx := newEndpointRepositoryFixture(t)
	first := domain.CreateEndpointParams{URL: "https://example.com:443/health", IntervalSeconds: 30, ExpectedStatusCode: 200}
	second := domain.CreateEndpointParams{URL: "HTTPS://EXAMPLE.COM:00443/health", IntervalSeconds: 30, ExpectedStatusCode: 200}
	if _, err := fx.repo.CreateEndpoint(context.Background(), first); err != nil {
		t.Fatalf("first CreateEndpoint() error = %v", err)
	}

	_, err := fx.repo.CreateEndpoint(context.Background(), second)
	if !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("numeric-default duplicate CreateEndpoint() error = %v, want ErrConflict", err)
	}
}

func TestGetEndpointReturnsCreatedEndpointAndMapsAbsentRow(t *testing.T) {
	fx := newEndpointRepositoryFixture(t)
	created, err := fx.repo.CreateEndpoint(context.Background(), domain.CreateEndpointParams{
		Name: "catalog", URL: "https://catalog.example/ready", IntervalSeconds: 45, ExpectedStatusCode: 201,
	})
	if err != nil {
		t.Fatalf("CreateEndpoint() error = %v", err)
	}

	got, err := fx.repo.GetEndpoint(context.Background(), created.ID)
	if err != nil {
		t.Fatalf("GetEndpoint() error = %v", err)
	}
	if got != created {
		t.Errorf("GetEndpoint() = %#v, want %#v", got, created)
	}

	_, err = fx.repo.GetEndpoint(context.Background(), uuid.New())
	if !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("absent GetEndpoint() error = %v, want ErrNotFound", err)
	}
}

func TestListEndpointsUsesStableKeysetPagination(t *testing.T) {
	fx := newEndpointRepositoryFixture(t)
	older := time.Date(2026, 8, 15, 8, 0, 0, 0, time.UTC)
	tied := time.Date(2026, 8, 15, 9, 0, 0, 0, time.UTC)
	ids := []uuid.UUID{
		uuid.MustParse("00000000-0000-0000-0000-000000000001"),
		uuid.MustParse("00000000-0000-0000-0000-000000000002"),
		uuid.MustParse("00000000-0000-0000-0000-000000000003"),
		uuid.MustParse("00000000-0000-0000-0000-000000000004"),
	}
	fx.seedEndpointAt(ids[0], older)
	fx.seedEndpointAt(ids[1], tied)
	fx.seedEndpointAt(ids[2], tied)
	fx.seedEndpointAt(ids[3], tied)

	first, err := fx.repo.ListEndpoints(context.Background(), 2)
	if err != nil {
		t.Fatalf("first ListEndpoints() error = %v", err)
	}
	if len(first) != 2 || first[0].ID != ids[3] || first[1].ID != ids[2] {
		t.Fatalf("first ListEndpoints() IDs = %v, want [%s %s]", endpointIDs(first), ids[3], ids[2])
	}

	second, err := fx.repo.ListEndpoints(context.Background(), 2)
	if err != nil {
		t.Fatalf("second ListEndpoints() error = %v", err)
	}
	if len(second) != 2 || second[0].ID != ids[3] || second[1].ID != ids[2] {
		t.Fatalf("second ListEndpoints() IDs = %v, want [%s %s]", endpointIDs(second), ids[3], ids[2])
	}
}

func TestDisablePreservesStateTimestampHistoryAndInvalidatesLease(t *testing.T) {
	fx := newEndpointRepositoryFixture(t)
	checkedAt := time.Date(2026, 8, 15, 10, 0, 0, 0, time.UTC)
	endpoint := fx.seedEndpointWithState(true, domain.HealthHealthy, checkedAt)
	fx.seedResult(endpoint.ID)
	fx.seedTransition(endpoint.ID)
	fx.seedLease(endpoint.ID, "pod-a", time.Now().Add(15*time.Second))

	disabled, err := fx.repo.DisableEndpoint(context.Background(), endpoint.ID)
	if err != nil {
		t.Fatalf("DisableEndpoint() error = %v", err)
	}
	if disabled.Enabled || disabled.DisabledAt == nil {
		t.Errorf("DisableEndpoint() enabled/disabled_at = (%v, %v)", disabled.Enabled, disabled.DisabledAt)
	}
	if disabled.LeaseOwner != nil || disabled.LeaseToken != nil || disabled.LeaseUntil != nil {
		t.Errorf("DisableEndpoint() lease tuple = (%v, %v, %v), want nil", disabled.LeaseOwner, disabled.LeaseToken, disabled.LeaseUntil)
	}
	if disabled.CurrentState != domain.HealthHealthy || disabled.LastCheckedAt == nil || !disabled.LastCheckedAt.Equal(checkedAt) {
		t.Errorf("DisableEndpoint() state/timestamp = (%q, %v), want (healthy, %v)", disabled.CurrentState, disabled.LastCheckedAt, checkedAt)
	}
	if fx.countRows("check_results", endpoint.ID) != 1 || fx.countTransitions(endpoint.ID) != 1 {
		t.Error("DisableEndpoint() removed history or transitions")
	}
}

func TestDisableEndpointReturnsNotFound(t *testing.T) {
	fx := newEndpointRepositoryFixture(t)
	_, err := fx.repo.DisableEndpoint(context.Background(), uuid.New())
	if !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("DisableEndpoint() error = %v, want ErrNotFound", err)
	}
}

func TestDisableEndpointRepeatedCallPreservesOriginalDisabledTimestamp(t *testing.T) {
	fx := newEndpointRepositoryFixture(t)
	endpoint := fx.seedEndpoint(false)
	if endpoint.DisabledAt == nil {
		t.Fatal("seeded disabled endpoint has nil DisabledAt")
	}

	disabled, err := fx.repo.DisableEndpoint(context.Background(), endpoint.ID)
	if err != nil {
		t.Fatalf("DisableEndpoint() error = %v", err)
	}
	if disabled.Enabled || disabled.DisabledAt == nil || !disabled.DisabledAt.Equal(*endpoint.DisabledAt) {
		t.Errorf("repeated DisableEndpoint() disabled_at = %v, want original %v", disabled.DisabledAt, endpoint.DisabledAt)
	}
	if !disabled.UpdatedAt.Equal(endpoint.UpdatedAt) {
		t.Errorf("repeated DisableEndpoint() updated_at = %v, want unchanged %v", disabled.UpdatedAt, endpoint.UpdatedAt)
	}
}

func TestDisableEndpointRepeatedCallClearsStaleLeaseAndPreservesStateAndHistory(t *testing.T) {
	fx := newEndpointRepositoryFixture(t)
	checkedAt := time.Date(2026, 8, 15, 10, 0, 0, 0, time.UTC)
	endpoint := fx.seedEndpointWithState(false, domain.HealthUnhealthy, checkedAt)
	if endpoint.DisabledAt == nil {
		t.Fatal("seeded disabled endpoint has nil DisabledAt")
	}
	fx.seedResult(endpoint.ID)
	fx.seedTransition(endpoint.ID)
	fx.seedLease(endpoint.ID, "stale-pod", fx.databaseNow().Add(time.Hour))
	before, err := fx.repo.GetEndpoint(context.Background(), endpoint.ID)
	if err != nil {
		t.Fatalf("GetEndpoint() before repeated disable error = %v", err)
	}
	if before.LeaseOwner == nil || before.LeaseToken == nil || before.LeaseUntil == nil {
		t.Fatal("seeded disabled endpoint does not have a complete lease tuple")
	}

	disabled, err := fx.repo.DisableEndpoint(context.Background(), endpoint.ID)
	if err != nil {
		t.Fatalf("DisableEndpoint() error = %v", err)
	}
	if disabled.Enabled || disabled.DisabledAt == nil || !disabled.DisabledAt.Equal(*endpoint.DisabledAt) {
		t.Errorf("repeated DisableEndpoint() disabled_at = %v, want original %v", disabled.DisabledAt, endpoint.DisabledAt)
	}
	if disabled.LeaseOwner != nil || disabled.LeaseToken != nil || disabled.LeaseUntil != nil {
		t.Errorf("repeated DisableEndpoint() lease tuple = (%v, %v, %v), want nil", disabled.LeaseOwner, disabled.LeaseToken, disabled.LeaseUntil)
	}
	if disabled.CurrentState != domain.HealthUnhealthy || disabled.LastCheckedAt == nil || !disabled.LastCheckedAt.Equal(checkedAt) {
		t.Errorf("repeated DisableEndpoint() state/timestamp = (%q, %v), want (unhealthy, %v)", disabled.CurrentState, disabled.LastCheckedAt, checkedAt)
	}
	if !disabled.UpdatedAt.After(before.UpdatedAt) {
		t.Errorf("repeated DisableEndpoint() updated_at = %v, want after stale-lease row %v", disabled.UpdatedAt, before.UpdatedAt)
	}
	if fx.countRows("check_results", endpoint.ID) != 1 || fx.countTransitions(endpoint.ID) != 1 {
		t.Error("repeated DisableEndpoint() changed history or transitions")
	}
}

func TestEnablePreservesStateTimestampHistoryAndSchedulesImmediateCheck(t *testing.T) {
	fx := newEndpointRepositoryFixture(t)
	checkedAt := time.Date(2026, 8, 15, 10, 0, 0, 0, time.UTC)
	endpoint := fx.seedEndpointWithState(false, domain.HealthUnhealthy, checkedAt)
	fx.seedResult(endpoint.ID)
	fx.seedTransition(endpoint.ID)
	fx.seedLease(endpoint.ID, "stale-pod", time.Now().Add(15*time.Second))
	before := fx.databaseNow()

	enabled, err := fx.repo.EnableEndpoint(context.Background(), endpoint.ID)
	after := fx.databaseNow()
	if err != nil {
		t.Fatalf("EnableEndpoint() error = %v", err)
	}
	if !enabled.Enabled || enabled.DisabledAt != nil {
		t.Errorf("EnableEndpoint() enabled/disabled_at = (%v, %v)", enabled.Enabled, enabled.DisabledAt)
	}
	if enabled.LeaseOwner != nil || enabled.LeaseToken != nil || enabled.LeaseUntil != nil {
		t.Errorf("EnableEndpoint() lease tuple = (%v, %v, %v), want nil", enabled.LeaseOwner, enabled.LeaseToken, enabled.LeaseUntil)
	}
	if enabled.CurrentState != domain.HealthUnhealthy || enabled.LastCheckedAt == nil || !enabled.LastCheckedAt.Equal(checkedAt) {
		t.Errorf("EnableEndpoint() state/timestamp = (%q, %v), want (unhealthy, %v)", enabled.CurrentState, enabled.LastCheckedAt, checkedAt)
	}
	if enabled.NextCheckAt.Before(before) || enabled.NextCheckAt.After(after) {
		t.Errorf("EnableEndpoint() NextCheckAt = %v, want immediate", enabled.NextCheckAt)
	}
	if fx.countRows("check_results", endpoint.ID) != 1 || fx.countTransitions(endpoint.ID) != 1 {
		t.Error("EnableEndpoint() changed history or transitions")
	}
}

func TestEnableEndpointReturnsNotFound(t *testing.T) {
	fx := newEndpointRepositoryFixture(t)
	_, err := fx.repo.EnableEndpoint(context.Background(), uuid.New())
	if !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("EnableEndpoint() error = %v, want ErrNotFound", err)
	}
}

func TestEnableEndpointRepeatedCallConflictsWithoutClearingLeaseOrRescheduling(t *testing.T) {
	fx := newEndpointRepositoryFixture(t)
	endpoint := fx.seedEndpoint(false)
	if _, err := fx.repo.EnableEndpoint(context.Background(), endpoint.ID); err != nil {
		t.Fatalf("first EnableEndpoint() error = %v", err)
	}
	nextCheckAt := time.Date(2026, 8, 16, 10, 0, 0, 0, time.UTC)
	leaseUntil := nextCheckAt.Add(15 * time.Second)
	leaseToken := uuid.New()
	fx.setScheduleAndLease(endpoint.ID, nextCheckAt, "pod-active", leaseToken, leaseUntil)

	_, err := fx.repo.EnableEndpoint(context.Background(), endpoint.ID)
	if !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("second EnableEndpoint() error = %v, want ErrConflict", err)
	}
	got, err := fx.repo.GetEndpoint(context.Background(), endpoint.ID)
	if err != nil {
		t.Fatalf("GetEndpoint() after repeated enable error = %v", err)
	}
	if !got.NextCheckAt.Equal(nextCheckAt) || got.LeaseOwner == nil || *got.LeaseOwner != "pod-active" || got.LeaseToken == nil || *got.LeaseToken != leaseToken || got.LeaseUntil == nil || !got.LeaseUntil.Equal(leaseUntil) {
		t.Errorf("repeated EnableEndpoint() mutated schedule/lease: %#v", got)
	}
}

func TestEndpointConcurrentEnableAndDeleteSerializeWithoutResurrection(t *testing.T) {
	fx := newEndpointRepositoryFixture(t)
	endpoint := fx.seedEndpoint(false)
	barrier := fx.lockEndpoint(endpoint.ID)

	type lifecycleResult struct {
		operation string
		err       error
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	var wg sync.WaitGroup
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})
	start := make(chan struct{})
	started := make(chan struct{}, 2)
	results := make(chan lifecycleResult, 2)

	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		started <- struct{}{}
		_, err := fx.repo.EnableEndpoint(ctx, endpoint.ID)
		results <- lifecycleResult{operation: "enable", err: err}
	}()
	go func() {
		defer wg.Done()
		<-start
		started <- struct{}{}
		err := fx.repo.DeleteEndpoint(ctx, endpoint.ID)
		results <- lifecycleResult{operation: "delete", err: err}
	}()
	close(start)
	receiveWithin(t, started)
	receiveWithin(t, started)
	fx.waitForRepositoryLockWaiters(2)
	if err := barrier.Commit(); err != nil {
		t.Fatalf("release endpoint lock barrier: %v", err)
	}

	first := receiveWithin(t, results)
	second := receiveWithin(t, results)
	byOperation := map[string]error{first.operation: first.err, second.operation: second.err}
	if byOperation["enable"] == nil {
		if !errors.Is(byOperation["delete"], domain.ErrEndpointEnabled) {
			t.Fatalf("enable won with delete error %v, want ErrEndpointEnabled", byOperation["delete"])
		}
		got, err := fx.repo.GetEndpoint(context.Background(), endpoint.ID)
		if err != nil || !got.Enabled {
			t.Fatalf("enable won but endpoint state = %#v, error %v", got, err)
		}
		return
	}
	if !errors.Is(byOperation["enable"], domain.ErrNotFound) || byOperation["delete"] != nil {
		t.Fatalf("delete-win results = enable %v, delete %v; want ErrNotFound and nil", byOperation["enable"], byOperation["delete"])
	}
	if fx.countRows("endpoints", endpoint.ID) != 0 {
		t.Error("endpoint was resurrected after delete won the enable/delete race")
	}
}

func TestEndpointConcurrentDeletesSerializeToOneSuccessAndOneNotFound(t *testing.T) {
	fx := newEndpointRepositoryFixture(t)
	endpoint := fx.seedEndpoint(false)
	barrier := fx.lockEndpoint(endpoint.ID)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	var wg sync.WaitGroup
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})
	start := make(chan struct{})
	started := make(chan struct{}, 2)
	results := make(chan error, 2)
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			started <- struct{}{}
			results <- fx.repo.DeleteEndpoint(ctx, endpoint.ID)
		}()
	}
	close(start)
	receiveWithin(t, started)
	receiveWithin(t, started)
	fx.waitForRepositoryLockWaiters(2)
	if err := barrier.Commit(); err != nil {
		t.Fatalf("release endpoint lock barrier: %v", err)
	}

	errs := []error{receiveWithin(t, results), receiveWithin(t, results)}
	successes, notFound := 0, 0
	for _, err := range errs {
		switch {
		case err == nil:
			successes++
		case errors.Is(err, domain.ErrNotFound):
			notFound++
		default:
			t.Fatalf("concurrent DeleteEndpoint() unexpected error = %v", err)
		}
	}
	if successes != 1 || notFound != 1 {
		t.Fatalf("concurrent DeleteEndpoint() outcomes = %v, want one nil and one ErrNotFound", errs)
	}
	if fx.countRows("endpoints", endpoint.ID) != 0 {
		t.Error("endpoint exists after two concurrent deletes")
	}
}

func TestDeleteEndpointRequiresDisabledEndpoint(t *testing.T) {
	fx := newEndpointRepositoryFixture(t)
	endpoint := fx.seedEndpoint(true)

	err := fx.repo.DeleteEndpoint(context.Background(), endpoint.ID)
	if !errors.Is(err, domain.ErrEndpointEnabled) {
		t.Fatalf("DeleteEndpoint() error = %v, want ErrEndpointEnabled", err)
	}
	if fx.countRows("endpoints", endpoint.ID) != 1 {
		t.Error("DeleteEndpoint() removed enabled endpoint")
	}
}

func TestDeleteEndpointRemovesConfigurationResultsAndTransitions(t *testing.T) {
	fx := newEndpointRepositoryFixture(t)
	endpoint := fx.seedEndpoint(false)
	fx.seedResult(endpoint.ID)
	fx.seedTransition(endpoint.ID)

	if err := fx.repo.DeleteEndpoint(context.Background(), endpoint.ID); err != nil {
		t.Fatalf("DeleteEndpoint() error = %v", err)
	}
	if fx.countRows("endpoints", endpoint.ID) != 0 || fx.countRows("check_results", endpoint.ID) != 0 || fx.countTransitions(endpoint.ID) != 0 {
		t.Error("DeleteEndpoint() did not cascade configuration, results, and transitions")
	}
}

func TestDeleteEndpointReturnsNotFoundAfterDeletion(t *testing.T) {
	fx := newEndpointRepositoryFixture(t)
	endpoint := fx.seedEndpoint(false)
	if err := fx.repo.DeleteEndpoint(context.Background(), endpoint.ID); err != nil {
		t.Fatalf("first DeleteEndpoint() error = %v", err)
	}

	err := fx.repo.DeleteEndpoint(context.Background(), endpoint.ID)
	if !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("second DeleteEndpoint() error = %v, want ErrNotFound", err)
	}
}

func TestDeleteEndpointRollsBackWhenContextIsCanceled(t *testing.T) {
	fx := newEndpointRepositoryFixture(t)
	endpoint := fx.seedEndpoint(false)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := fx.repo.DeleteEndpoint(ctx, endpoint.ID)
	if err == nil {
		t.Fatal("DeleteEndpoint() error = nil, want canceled context")
	}
	if fx.countRows("endpoints", endpoint.ID) != 1 {
		t.Error("DeleteEndpoint() changed row after canceled transaction")
	}
}

func endpointIDs(endpoints []domain.Endpoint) []uuid.UUID {
	ids := make([]uuid.UUID, len(endpoints))
	for i := range endpoints {
		ids[i] = endpoints[i].ID
	}
	return ids
}
