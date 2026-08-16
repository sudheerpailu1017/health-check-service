//go:build e2e

package e2e

import (
	"io"
	"net/http"
	"testing"
	"time"
)

func TestServiceHappyPathLifecycle(t *testing.T) {
	f := newServiceFixture(t)
	created := f.createEndpoint(t, f.target.url(), 5, http.StatusOK)

	healthy := f.waitForState(t, created.ID, "healthy", 15*time.Second)
	initialHistory := f.waitForHistoryCount(t, created.ID, 1, 15*time.Second)
	if got := initialHistory.Items[0].State; got != "healthy" {
		t.Fatalf("initial history state = %q, want healthy", got)
	}
	if got := initialHistory.Items[0].StatusCode; got == nil || *got != http.StatusOK {
		t.Fatalf("initial history status = %v, want 200", got)
	}

	f.target.setStatus(http.StatusServiceUnavailable)
	unhealthy := f.waitForState(t, created.ID, "unhealthy", 15*time.Second)
	if unhealthy.LastCheckedAt == nil {
		t.Fatal("unhealthy endpoint last_checked_at = nil")
	}
	if !unhealthy.LastCheckedAt.After(*healthy.LastCheckedAt) {
		t.Fatalf("unhealthy last_checked_at = %v, want after %v", *unhealthy.LastCheckedAt, *healthy.LastCheckedAt)
	}
	transitions := f.waitForTransitionCount(t, created.ID, 2, 15*time.Second)
	if transitions.Items[0].FromState != "healthy" || transitions.Items[0].ToState != "unhealthy" {
		t.Fatalf("latest transition = %s -> %s, want healthy -> unhealthy", transitions.Items[0].FromState, transitions.Items[0].ToState)
	}

	disabled := f.disableEndpoint(t, created.ID)
	if disabled.Enabled {
		t.Fatal("disabled endpoint is still enabled")
	}
	if disabled.LastCheckedAt == nil || !disabled.LastCheckedAt.Equal(*unhealthy.LastCheckedAt) {
		t.Fatalf("disabled last_checked_at = %v, want %v", disabled.LastCheckedAt, unhealthy.LastCheckedAt)
	}
	historyBeforePause := f.listHistory(t, created.ID)
	time.Sleep(6 * time.Second)
	historyAfterPause := f.listHistory(t, created.ID)
	if len(historyAfterPause.Items) != len(historyBeforePause.Items) {
		t.Fatalf("history count changed while disabled: before=%d after=%d", len(historyBeforePause.Items), len(historyAfterPause.Items))
	}

	f.target.setStatus(http.StatusOK)
	enabled := f.enableEndpoint(t, created.ID)
	if !enabled.Enabled {
		t.Fatal("enabled endpoint is not enabled")
	}
	if enabled.CurrentState != "unhealthy" {
		t.Fatalf("enable current_state = %q, want preserved unhealthy", enabled.CurrentState)
	}
	if enabled.LastCheckedAt == nil || !enabled.LastCheckedAt.Equal(*unhealthy.LastCheckedAt) {
		t.Fatalf("enable last_checked_at = %v, want preserved %v", enabled.LastCheckedAt, unhealthy.LastCheckedAt)
	}
	recovered := f.waitForState(t, created.ID, "healthy", 15*time.Second)
	if recovered.LastCheckedAt == nil || !recovered.LastCheckedAt.After(*unhealthy.LastCheckedAt) {
		t.Fatalf("recovered last_checked_at = %v, want after %v", recovered.LastCheckedAt, unhealthy.LastCheckedAt)
	}
	transitions = f.waitForTransitionCount(t, created.ID, 3, 15*time.Second)
	if transitions.Items[0].FromState != "unhealthy" || transitions.Items[0].ToState != "healthy" {
		t.Fatalf("latest transition = %s -> %s, want unhealthy -> healthy", transitions.Items[0].FromState, transitions.Items[0].ToState)
	}

	_ = f.disableEndpoint(t, created.ID)
	f.deleteEndpoint(t, created.ID)

	requireStatus(t, f.request(t, http.MethodGet, "/api/v1/endpoints/"+created.ID, nil), http.StatusNotFound)
	requireStatus(t, f.request(t, http.MethodGet, "/api/v1/endpoints/"+created.ID+"/history", nil), http.StatusNotFound)
	requireStatus(t, f.request(t, http.MethodGet, "/api/v1/endpoints/"+created.ID+"/transitions", nil), http.StatusNotFound)
	if got := f.endpointRowCount(t, created.ID); got != 0 {
		t.Fatalf("endpoint row count = %d, want 0", got)
	}
	if got := f.resultRowCount(t, created.ID); got != 0 {
		t.Fatalf("result row count = %d, want 0", got)
	}
	if got := f.transitionRowCount(t, created.ID); got != 0 {
		t.Fatalf("transition row count = %d, want 0", got)
	}
}

func TestServiceMarksWrongExpectedStatusUnhealthy(t *testing.T) {
	f := newServiceFixture(t)
	created := f.createEndpoint(t, f.target.url(), 5, http.StatusNoContent)

	unhealthy := f.waitForState(t, created.ID, "unhealthy", 15*time.Second)
	if unhealthy.LastCheckedAt == nil {
		t.Fatal("wrong-status endpoint last_checked_at = nil")
	}
	history := f.waitForHistoryCount(t, created.ID, 1, 15*time.Second)
	latest := history.Items[0]
	if latest.StatusCode == nil || *latest.StatusCode != http.StatusOK {
		t.Fatalf("wrong-status latest status = %v, want 200", latest.StatusCode)
	}
	if latest.State != "unhealthy" || latest.ErrorType != "none" {
		t.Fatalf("wrong-status latest result = state %q error_type %q, want unhealthy/none", latest.State, latest.ErrorType)
	}
}

func TestServiceMarksTimeoutUnhealthy(t *testing.T) {
	f := newServiceFixture(t)
	f.target.setDelay(6 * time.Second)
	created := f.createEndpoint(t, f.target.url(), 5, http.StatusOK)

	unhealthy := f.waitForState(t, created.ID, "unhealthy", 15*time.Second)
	if unhealthy.LastCheckedAt == nil {
		t.Fatal("timeout endpoint last_checked_at = nil")
	}
	history := f.waitForHistoryCount(t, created.ID, 1, 15*time.Second)
	latest := history.Items[0]
	if latest.StatusCode != nil {
		t.Fatalf("timeout latest status = %v, want nil", latest.StatusCode)
	}
	if latest.State != "unhealthy" || latest.ErrorType != "timeout" {
		t.Fatalf("timeout latest result = state %q error_type %q, want unhealthy/timeout", latest.State, latest.ErrorType)
	}
}

func TestServiceMarksDNSFailureUnhealthy(t *testing.T) {
	f := newDNSFailureFixture(t)
	created := f.createEndpoint(t, f.targetURL(), 5, http.StatusOK)

	healthy := f.waitForHistoryCount(t, created.ID, 1, 20*time.Second)
	latestHealthy := healthy.Items[0]
	if latestHealthy.State != "healthy" {
		t.Fatalf("initial DNS-backed result state = %q, want healthy", latestHealthy.State)
	}
	if latestHealthy.StatusCode == nil || *latestHealthy.StatusCode != http.StatusOK {
		t.Fatalf("initial DNS-backed result status = %v, want 200", latestHealthy.StatusCode)
	}

	f.disableDNS(t)
	history := f.waitForHistoryCount(t, created.ID, 2, 20*time.Second)
	latest := history.Items[0]
	if latest.StatusCode != nil {
		t.Fatalf("DNS-failure latest status = %v, want nil", latest.StatusCode)
	}
	if latest.State != "unhealthy" || latest.ErrorType != "dns" {
		t.Fatalf("DNS-failure latest result = state %q error_type %q, want unhealthy/dns", latest.State, latest.ErrorType)
	}
}

func TestServiceReadinessRecoversAfterDatabasePause(t *testing.T) {
	f, databaseProxy := newServiceFixtureWithDatabaseProxy(t)
	created := f.createEndpoint(t, f.target.url(), 5, http.StatusOK)
	initial := f.waitForHistoryCount(t, created.ID, 1, 15*time.Second)

	// Docker Desktop published-port proxies can keep answering after
	// `docker pause`/`stop`, so readiness is failed by closing the local
	// TCP proxy in front of PostgreSQL instead of freezing the container.
	databaseProxy.Block()
	waitForStatusCode(t, f.baseURL+"/readyz", http.StatusServiceUnavailable, 10*time.Second)
	waitForStatusCode(t, f.baseURL+"/healthz", http.StatusOK, 5*time.Second)

	databaseProxy.Unblock()
	waitForStatusCode(t, f.baseURL+"/readyz", http.StatusOK, 15*time.Second)
	recovered := f.waitForHistoryCount(t, created.ID, len(initial.Items)+1, 20*time.Second)
	if len(recovered.Items) <= len(initial.Items) {
		t.Fatalf("history count after DB recovery = %d, want > %d", len(recovered.Items), len(initial.Items))
	}
}

func waitForStatusCode(t *testing.T, rawURL string, want int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp, err := http.Get(rawURL)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == want {
				return
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("%s did not return %d within %s", rawURL, want, timeout)
}
