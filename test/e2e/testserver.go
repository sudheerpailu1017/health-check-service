//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	_ "github.com/jackc/pgx/v5/stdlib"
)

type serviceFixture struct {
	t       *testing.T
	db      *sql.DB
	baseURL string
	token   string
	command *exec.Cmd
	runDone chan error
	target  *controllableTarget
}

type dnsFailureFixture struct {
	*serviceFixture
	dnsControlURL string
	targetDNSURL  string
}

type controllableTarget struct {
	server  *http.Server
	baseURL string
	mu      sync.Mutex
	status  int
	delay   time.Duration
}

func newControllableTarget(t *testing.T) *controllableTarget {
	t.Helper()
	address := privateBindAddress(t)
	listener, err := net.Listen("tcp", address)
	if err != nil {
		t.Fatalf("listen controllable target: %v", err)
	}
	target := &controllableTarget{status: http.StatusOK, baseURL: "http://" + listener.Addr().String()}
	target.server = &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		target.mu.Lock()
		status := target.status
		delay := target.delay
		target.mu.Unlock()
		if delay > 0 {
			time.Sleep(delay)
		}
		w.WriteHeader(status)
		_, _ = w.Write([]byte(http.StatusText(status)))
	})}
	go func() { _ = target.server.Serve(listener) }()
	t.Cleanup(func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = target.server.Shutdown(shutdownCtx)
	})
	return target
}

func (tgt *controllableTarget) setStatus(status int) {
	tgt.mu.Lock()
	tgt.status = status
	tgt.delay = 0
	tgt.mu.Unlock()
}

func (tgt *controllableTarget) setDelay(delay time.Duration) {
	tgt.mu.Lock()
	tgt.delay = delay
	tgt.mu.Unlock()
}

func (tgt *controllableTarget) url() string { return tgt.baseURL }

func (tgt *controllableTarget) port() string {
	_, port, err := net.SplitHostPort(strings.TrimPrefix(tgt.baseURL, "http://"))
	if err != nil {
		return ""
	}
	return port
}

func newServiceFixture(t *testing.T) *serviceFixture {
	t.Helper()
	db, databaseURL := openCleanDatabaseURL(t)
	applyNumberedSQLScripts(t, db, filepath.Join("..", "..", "migrations"))
	return startServiceFixture(t, db, databaseURL)
}

func newServiceFixtureWithDatabaseProxy(t *testing.T) (*serviceFixture, *databaseProxy) {
	t.Helper()
	db, databaseURL := openCleanDatabaseURL(t)
	applyNumberedSQLScripts(t, db, filepath.Join("..", "..", "migrations"))

	upstream, err := url.Parse(databaseURL)
	if err != nil {
		t.Fatalf("parse database URL for proxy: %v", err)
	}
	proxy := startDatabaseProxy(t, upstream.Host)
	fixture := startServiceFixture(t, db, rewriteDatabaseHostPort(databaseURL, proxy.Address()))
	return fixture, proxy
}

func startServiceFixture(t *testing.T, db *sql.DB, databaseURL string) *serviceFixture {
	t.Helper()
	target := newControllableTarget(t)
	token := strings.Repeat("b", 32)
	address := reserveTCPAddress(t)
	binary := buildBinary(t)
	command := exec.Command(binary)
	command.Dir = filepath.Join("..", "..")
	command.Env = append(os.Environ(),
		"HTTP_ADDRESS="+address,
		"DATABASE_URL="+databaseURL,
		"API_BEARER_TOKEN="+token,
		"WORKER_COUNT=4",
		"MAX_CLAIM_BATCH_SIZE=4",
		"REQUEST_TIMEOUT=5s",
		"SHUTDOWN_TIMEOUT=10s",
		"POLL_JITTER=0s",
	)
	var stderr bytes.Buffer
	command.Stdout = io.Discard
	command.Stderr = &stderr
	if err := command.Start(); err != nil {
		t.Fatalf("start service binary: %v", err)
	}
	runDone := make(chan error, 1)
	go func() { runDone <- command.Wait() }()

	baseURL := "http://" + address
	waitForHTTPReady(t, baseURL)

	fx := &serviceFixture{
		t: t, db: db, baseURL: baseURL, token: token, command: command, runDone: runDone, target: target,
	}
	t.Cleanup(func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = command.Process.Signal(os.Interrupt)
		select {
		case err := <-runDone:
			if err != nil {
				t.Errorf("service process error: %v\nstderr=%s", err, stderr.String())
			}
		case <-shutdownCtx.Done():
			_ = command.Process.Kill()
			t.Errorf("timed out waiting for service shutdown\nstderr=%s", stderr.String())
		}
	})
	return fx
}

func newDNSFailureFixture(t *testing.T) *dnsFailureFixture {
	t.Helper()
	db, databaseURL := openCleanDatabaseURL(t)
	applyNumberedSQLScripts(t, db, filepath.Join("..", "..", "migrations"))

	target := newWildcardTarget(t)
	token := strings.Repeat("b", 32)
	apiPort := reserveHostPort(t)
	dnsControlPort := reserveHostPort(t)
	linuxServiceBinary := buildLinuxBinary(t, "./cmd/health-check-service", "health-check-service")
	linuxDNSBinary := buildLinuxBinary(t, "./test/e2e/dnsserver", "dns-e2e-server")

	networkName := "hc-e2e-" + shortID()
	runDockerCommand(t, "network", "create", networkName)
	t.Cleanup(func() {
		runDockerBestEffort("network", "rm", networkName)
		if err := db.Close(); err != nil {
			t.Errorf("close e2e db: %v", err)
		}
	})

	hostGateway := dockerHostGatewayIP(t, networkName)
	dnsContainerName := "hc-e2e-dns-" + shortID()
	serviceContainerName := "hc-e2e-service-" + shortID()

	runDockerCommand(t,
		"run", "-d",
		"--name", dnsContainerName,
		"--user", "root",
		"--network", networkName,
		"--entrypoint", "/dns-e2e-server",
		"-p", net.JoinHostPort("127.0.0.1", dnsControlPort)+":8080",
		"-v", linuxDNSBinary+":/dns-e2e-server:ro",
		"-e", "DNS_HOST=dns-e2e.test",
		"-e", "ANSWER_IP="+hostGateway,
		"postgres:18-alpine",
	)
	t.Cleanup(func() {
		runDockerBestEffort("rm", "-f", dnsContainerName)
	})

	dnsIP := waitForContainerIPv4(t, dnsContainerName)
	containerDatabaseURL := rewriteDatabaseHost(databaseURL, "host.docker.internal")
	runDockerCommand(t,
		"run", "-d",
		"--name", serviceContainerName,
		"--network", networkName,
		"--dns", dnsIP,
		"--add-host", "host.docker.internal:host-gateway",
		"--entrypoint", "/health-check-service",
		"-p", net.JoinHostPort("127.0.0.1", apiPort)+":8080",
		"-v", linuxServiceBinary+":/health-check-service:ro",
		"-e", "HTTP_ADDRESS=0.0.0.0:8080",
		"-e", "DATABASE_URL="+containerDatabaseURL,
		"-e", "API_BEARER_TOKEN="+token,
		"-e", "WORKER_COUNT=4",
		"-e", "MAX_CLAIM_BATCH_SIZE=4",
		"-e", "REQUEST_TIMEOUT=5s",
		"-e", "SHUTDOWN_TIMEOUT=10s",
		"-e", "POLL_JITTER=0s",
		"postgres:18-alpine",
	)
	t.Cleanup(func() {
		runDockerBestEffort("rm", "-f", serviceContainerName)
	})

	baseURL := "http://127.0.0.1:" + apiPort
	waitForHTTPReady(t, baseURL)

	return &dnsFailureFixture{
		serviceFixture: &serviceFixture{
			t:       t,
			db:      db,
			baseURL: baseURL,
			token:   token,
			target:  target,
		},
		dnsControlURL: "http://127.0.0.1:" + dnsControlPort,
		targetDNSURL:  fmt.Sprintf("http://dns-e2e.test:%s", target.port()),
	}
}

func (f *dnsFailureFixture) targetURL() string {
	return f.targetDNSURL
}

func (f *dnsFailureFixture) disableDNS(t *testing.T) {
	t.Helper()
	request, err := http.NewRequest(http.MethodPost, f.dnsControlURL+"/disable", nil)
	if err != nil {
		t.Fatalf("build DNS disable request: %v", err)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("disable DNS server: %v", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusNoContent {
		body, _ := io.ReadAll(response.Body)
		t.Fatalf("disable DNS server status = %d, want 204, body=%s", response.StatusCode, string(body))
	}
}

func reserveTCPAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve TCP address: %v", err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("release reserved TCP address: %v", err)
	}
	return address
}

func reserveHostPort(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve host port: %v", err)
	}
	defer func() {
		if err := listener.Close(); err != nil {
			t.Fatalf("release reserved host port: %v", err)
		}
	}()
	_, port, err := net.SplitHostPort(listener.Addr().String())
	if err != nil {
		t.Fatalf("split reserved host port: %v", err)
	}
	return port
}

func privateBindAddress(t *testing.T) string {
	t.Helper()
	ip := privateIPv4Address(t)
	return net.JoinHostPort(ip, "0")
}

func newWildcardTarget(t *testing.T) *controllableTarget {
	t.Helper()
	listener, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		t.Fatalf("listen wildcard controllable target: %v", err)
	}
	target := &controllableTarget{status: http.StatusOK, baseURL: "http://" + listener.Addr().String()}
	target.server = &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		target.mu.Lock()
		status := target.status
		delay := target.delay
		target.mu.Unlock()
		if delay > 0 {
			time.Sleep(delay)
		}
		w.WriteHeader(status)
		_, _ = w.Write([]byte(http.StatusText(status)))
	})}
	go func() { _ = target.server.Serve(listener) }()
	t.Cleanup(func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = target.server.Shutdown(shutdownCtx)
	})
	return target
}

func privateIPv4Address(t *testing.T) string {
	t.Helper()
	interfaces, err := net.Interfaces()
	if err != nil {
		t.Fatalf("list interfaces: %v", err)
	}
	for _, iface := range interfaces {
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
			continue
		}
		addrs, err := iface.Addrs()
		if err != nil {
			continue
		}
		for _, addr := range addrs {
			ipNet, ok := addr.(*net.IPNet)
			if !ok || ipNet.IP == nil {
				continue
			}
			ip := ipNet.IP.To4()
			if ip == nil {
				continue
			}
			if ip[0] == 10 || ip[0] == 172 && ip[1] >= 16 && ip[1] <= 31 || ip[0] == 192 && ip[1] == 168 {
				return ip.String()
			}
		}
	}
	t.Fatal("no private non-loopback IPv4 address found for e2e target")
	return ""
}

func buildBinary(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "health-check-service")
	command := exec.Command("go", "build", "-o", path, "./cmd/health-check-service")
	command.Dir = filepath.Join("..", "..")
	command.Env = append(os.Environ(), "GOCACHE=/private/tmp/hcs-gocache")
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("build service binary: %v\n%s", err, string(output))
	}
	return path
}

func buildLinuxBinary(t *testing.T, pkgPath, name string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	command := exec.Command("go", "build", "-o", path, pkgPath)
	command.Dir = filepath.Join("..", "..")
	command.Env = append(os.Environ(),
		"GOCACHE=/private/tmp/hcs-gocache",
		"CGO_ENABLED=0",
		"GOOS=linux",
		"GOARCH=arm64",
	)
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("build linux binary %s: %v\n%s", pkgPath, err, string(output))
	}
	return path
}

func waitForHTTPReady(t *testing.T, baseURL string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := http.Get(baseURL + "/healthz")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("service at %s did not become ready", baseURL)
}

func (f *serviceFixture) request(t *testing.T, method, path string, body any) *http.Response {
	t.Helper()
	var payload io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal request body: %v", err)
		}
		payload = bytes.NewReader(encoded)
	}
	req, err := http.NewRequest(method, f.baseURL+path, payload)
	if err != nil {
		t.Fatalf("build request %s %s: %v", method, path, err)
	}
	req.Header.Set("Authorization", "Bearer "+f.token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request %s %s: %v", method, path, err)
	}
	return resp
}

func decodeJSON[T any](t *testing.T, resp *http.Response) T {
	t.Helper()
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response body: %v", err)
	}
	var value T
	if err := json.Unmarshal(body, &value); err != nil {
		t.Fatalf("decode JSON %s: %v\nbody=%s", resp.Request.URL.Path, err, string(body))
	}
	return value
}

func requireStatus(t *testing.T, resp *http.Response, want int) {
	t.Helper()
	if resp.StatusCode != want {
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		t.Fatalf("%s %s status = %d, want %d, body=%s", resp.Request.Method, resp.Request.URL.Path, resp.StatusCode, want, string(body))
	}
}

type endpointResponse struct {
	ID                 string     `json:"id"`
	Name               string     `json:"name,omitempty"`
	URL                string     `json:"url"`
	IntervalSeconds    int        `json:"interval_seconds"`
	ExpectedStatusCode int        `json:"expected_status_code"`
	Enabled            bool       `json:"enabled"`
	DisabledAt         *time.Time `json:"disabled_at,omitempty"`
	LastCheckedAt      *time.Time `json:"last_checked_at,omitempty"`
	CurrentState       string     `json:"current_state"`
	NextCheckAt        time.Time  `json:"next_check_at"`
	CreatedAt          time.Time  `json:"created_at"`
	UpdatedAt          time.Time  `json:"updated_at"`
}

type historyItem struct {
	ID           string    `json:"id"`
	ScheduledFor time.Time `json:"scheduled_for"`
	CheckedAt    time.Time `json:"checked_at"`
	StatusCode   *int      `json:"status_code"`
	LatencyMS    int64     `json:"latency_ms"`
	State        string    `json:"state"`
	ErrorType    string    `json:"error_type"`
}

type historyPage struct {
	Items      []historyItem `json:"items"`
	NextCursor string        `json:"next_cursor,omitempty"`
}

type transitionItem struct {
	ID             string    `json:"id"`
	ScheduledFor   time.Time `json:"scheduled_for"`
	TransitionedAt time.Time `json:"transitioned_at"`
	FromState      string    `json:"from_state"`
	ToState        string    `json:"to_state"`
}

type transitionPage struct {
	Items      []transitionItem `json:"items"`
	NextCursor string           `json:"next_cursor,omitempty"`
}

func (f *serviceFixture) createEndpoint(t *testing.T, targetURL string, intervalSeconds, expectedStatus int) endpointResponse {
	t.Helper()
	resp := f.request(t, http.MethodPost, "/api/v1/endpoints", map[string]any{
		"url":                  targetURL,
		"interval_seconds":     intervalSeconds,
		"expected_status_code": expectedStatus,
	})
	requireStatus(t, resp, http.StatusCreated)
	return decodeJSON[endpointResponse](t, resp)
}

func (f *serviceFixture) getEndpoint(t *testing.T, id string) endpointResponse {
	t.Helper()
	resp := f.request(t, http.MethodGet, "/api/v1/endpoints/"+id, nil)
	requireStatus(t, resp, http.StatusOK)
	return decodeJSON[endpointResponse](t, resp)
}

func (f *serviceFixture) disableEndpoint(t *testing.T, id string) endpointResponse {
	t.Helper()
	resp := f.request(t, http.MethodPost, "/api/v1/endpoints/"+id+"/disable", nil)
	requireStatus(t, resp, http.StatusOK)
	return decodeJSON[endpointResponse](t, resp)
}

func (f *serviceFixture) enableEndpoint(t *testing.T, id string) endpointResponse {
	t.Helper()
	resp := f.request(t, http.MethodPost, "/api/v1/endpoints/"+id+"/enable", nil)
	requireStatus(t, resp, http.StatusOK)
	return decodeJSON[endpointResponse](t, resp)
}

func (f *serviceFixture) deleteEndpoint(t *testing.T, id string) {
	t.Helper()
	resp := f.request(t, http.MethodDelete, "/api/v1/endpoints/"+id, nil)
	requireStatus(t, resp, http.StatusNoContent)
	_ = resp.Body.Close()
}

func (f *serviceFixture) listHistory(t *testing.T, id string) historyPage {
	t.Helper()
	resp := f.request(t, http.MethodGet, "/api/v1/endpoints/"+id+"/history", nil)
	requireStatus(t, resp, http.StatusOK)
	return decodeJSON[historyPage](t, resp)
}

func (f *serviceFixture) listTransitions(t *testing.T, id string) transitionPage {
	t.Helper()
	resp := f.request(t, http.MethodGet, "/api/v1/endpoints/"+id+"/transitions", nil)
	requireStatus(t, resp, http.StatusOK)
	return decodeJSON[transitionPage](t, resp)
}

func (f *serviceFixture) waitForState(t *testing.T, id string, want string, timeout time.Duration) endpointResponse {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last endpointResponse
	for time.Now().Before(deadline) {
		last = f.getEndpoint(t, id)
		if last.CurrentState == want && last.LastCheckedAt != nil {
			return last
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("endpoint %s state = %q, want %q within %v", id, last.CurrentState, want, timeout)
	return endpointResponse{}
}

func (f *serviceFixture) waitForHistoryCount(t *testing.T, id string, atLeast int, timeout time.Duration) historyPage {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var page historyPage
	for time.Now().Before(deadline) {
		page = f.listHistory(t, id)
		if len(page.Items) >= atLeast {
			return page
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("history count for %s = %d, want at least %d within %v", id, len(page.Items), atLeast, timeout)
	return historyPage{}
}

func (f *serviceFixture) waitForTransitionCount(t *testing.T, id string, atLeast int, timeout time.Duration) transitionPage {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var page transitionPage
	for time.Now().Before(deadline) {
		page = f.listTransitions(t, id)
		if len(page.Items) >= atLeast {
			return page
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("transition count for %s = %d, want at least %d within %v", id, len(page.Items), atLeast, timeout)
	return transitionPage{}
}

func (f *serviceFixture) endpointRowCount(t *testing.T, id string) int {
	t.Helper()
	var count int
	if err := f.db.QueryRow(`SELECT count(*) FROM endpoints WHERE id = $1`, id).Scan(&count); err != nil {
		t.Fatalf("count endpoint rows: %v", err)
	}
	return count
}

func (f *serviceFixture) resultRowCount(t *testing.T, id string) int {
	t.Helper()
	var count int
	if err := f.db.QueryRow(`SELECT count(*) FROM check_results WHERE endpoint_id = $1`, id).Scan(&count); err != nil {
		t.Fatalf("count result rows: %v", err)
	}
	return count
}

func (f *serviceFixture) transitionRowCount(t *testing.T, id string) int {
	t.Helper()
	var count int
	if err := f.db.QueryRow(`SELECT count(*) FROM state_transitions WHERE endpoint_id = $1`, id).Scan(&count); err != nil {
		t.Fatalf("count transition rows: %v", err)
	}
	return count
}

func openCleanDatabaseURL(t *testing.T) (*sql.DB, string) {
	t.Helper()
	raw := os.Getenv("TEST_DATABASE_URL")
	if strings.TrimSpace(raw) == "" {
		t.Fatal("set TEST_DATABASE_URL to a disposable PostgreSQL database")
	}
	admin, err := sql.Open("pgx", raw)
	if err != nil {
		t.Fatalf("open test database administrator connection: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	if err := admin.PingContext(ctx); err != nil {
		_ = admin.Close()
		t.Fatalf("ping test database administrator connection: %v", err)
	}
	schema := "hc_e2e_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, err := admin.ExecContext(ctx, `CREATE SCHEMA `+schema); err != nil {
		_ = admin.Close()
		t.Fatalf("create isolated PostgreSQL schema %s: %v", schema, err)
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		t.Fatalf("parse TEST_DATABASE_URL: %v", err)
	}
	query := parsed.Query()
	query.Set("options", "-csearch_path="+schema+",public")
	parsed.RawQuery = query.Encode()
	schemaURL := parsed.String()
	db, err := sql.Open("pgx", schemaURL)
	if err != nil {
		t.Fatalf("open isolated PostgreSQL schema: %v", err)
	}
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("ping isolated PostgreSQL schema: %v", err)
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

func applyNumberedSQLScripts(t *testing.T, db *sql.DB, directory string) {
	t.Helper()
	entries, err := os.ReadDir(directory)
	if err != nil {
		t.Fatalf("read prerequisite SQL directory %s: %v", directory, err)
	}
	applied := 0
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") || len(entry.Name()) < 4 || entry.Name()[3] != '_' {
			continue
		}
		contents, err := os.ReadFile(filepath.Join(directory, entry.Name()))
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

func runDockerCommand(t *testing.T, args ...string) string {
	t.Helper()
	command := exec.Command("docker", args...)
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("docker %s: %v\n%s", strings.Join(args, " "), err, string(output))
	}
	return strings.TrimSpace(string(output))
}

func runDockerBestEffort(args ...string) {
	command := exec.Command("docker", args...)
	_, _ = command.CombinedOutput()
}

func dockerHostGatewayIP(t *testing.T, networkName string) string {
	t.Helper()
	output := runDockerCommand(t,
		"run", "--rm",
		"--network", networkName,
		"--add-host", "host.docker.internal:host-gateway",
		"postgres:18-alpine",
		"sh", "-lc", "grep -m1 'host.docker.internal' /etc/hosts | awk '{print $1}'",
	)
	for _, line := range strings.Split(output, "\n") {
		line = strings.TrimSpace(line)
		if ip := net.ParseIP(line); ip != nil && ip.To4() != nil {
			return ip.String()
		}
	}
	t.Fatalf("resolve Docker host-gateway IP from output: %q", output)
	return ""
}

func dockerContainerIP(t *testing.T, name string) string {
	t.Helper()
	ip := strings.TrimSpace(runDockerCommand(t,
		"inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", name,
	))
	if parsed := net.ParseIP(ip); parsed == nil || parsed.To4() == nil {
		t.Fatalf("container %s IPv4 = %q, want IPv4", name, ip)
	}
	return ip
}

func waitForContainerIPv4(t *testing.T, name string) string {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	var lastStatus, lastIP string
	for time.Now().Before(deadline) {
		lastStatus = strings.TrimSpace(runDockerCommand(t, "inspect", "-f", "{{.State.Status}}", name))
		lastIP = strings.TrimSpace(runDockerCommand(t,
			"inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", name,
		))
		if parsed := net.ParseIP(lastIP); lastStatus == "running" && parsed != nil && parsed.To4() != nil {
			return lastIP
		}
		if lastStatus == "exited" || lastStatus == "dead" {
			logs := runDockerCommand(t, "logs", name)
			t.Fatalf("container %s status=%s ip=%q before DNS wiring; logs:\n%s", name, lastStatus, lastIP, logs)
		}
		time.Sleep(50 * time.Millisecond)
	}
	logs := runDockerBestEffortOutput("logs", name)
	t.Fatalf("container %s did not receive IPv4 within timeout (status=%s ip=%q); logs:\n%s", name, lastStatus, lastIP, logs)
	return ""
}

func runDockerBestEffortOutput(args ...string) string {
	command := exec.Command("docker", args...)
	output, _ := command.CombinedOutput()
	return strings.TrimSpace(string(output))
}

type databaseProxy struct {
	t        *testing.T
	upstream string
	mu       sync.Mutex
	listener net.Listener
	conns    map[net.Conn]struct{}
	blocked  bool
}

func startDatabaseProxy(t *testing.T, upstream string) *databaseProxy {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen database proxy: %v", err)
	}
	proxy := &databaseProxy{
		t:        t,
		upstream: upstream,
		listener: listener,
		conns:    make(map[net.Conn]struct{}),
	}
	go proxy.acceptLoop()
	t.Cleanup(func() {
		proxy.mu.Lock()
		defer proxy.mu.Unlock()
		proxy.closeConnectionsLocked()
		_ = proxy.listener.Close()
	})
	return proxy
}

func (p *databaseProxy) Address() string {
	return p.listener.Addr().String()
}

func (p *databaseProxy) Block() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.blocked = true
	p.closeConnectionsLocked()
}

func (p *databaseProxy) Unblock() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.blocked = false
}

func (p *databaseProxy) closeConnectionsLocked() {
	for conn := range p.conns {
		_ = conn.Close()
		delete(p.conns, conn)
	}
}

func (p *databaseProxy) acceptLoop() {
	for {
		client, err := p.listener.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		if p.blocked {
			p.mu.Unlock()
			_ = client.Close()
			continue
		}
		p.conns[client] = struct{}{}
		p.mu.Unlock()
		go p.proxyConnection(client)
	}
}

func (p *databaseProxy) proxyConnection(client net.Conn) {
	defer func() {
		_ = client.Close()
		p.mu.Lock()
		delete(p.conns, client)
		p.mu.Unlock()
	}()
	upstream, err := net.DialTimeout("tcp", p.upstream, 2*time.Second)
	if err != nil {
		return
	}
	defer upstream.Close()

	errCh := make(chan struct{}, 2)
	go func() {
		_, _ = io.Copy(upstream, client)
		errCh <- struct{}{}
	}()
	go func() {
		_, _ = io.Copy(client, upstream)
		errCh <- struct{}{}
	}()
	<-errCh
}

func rewriteDatabaseHostPort(rawURL, hostPort string) string {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return rawURL
	}
	parsed.Host = hostPort
	return parsed.String()
}

func rewriteDatabaseHost(rawURL, host string) string {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return rawURL
	}
	port := parsed.Port()
	if port == "" {
		port = "5432"
	}
	parsed.Host = net.JoinHostPort(host, port)
	return parsed.String()
}

func shortID() string {
	return strings.ReplaceAll(uuid.NewString()[:8], "-", "")
}

func mustPortNumber(t *testing.T, value string) int {
	t.Helper()
	port, err := strconv.Atoi(value)
	if err != nil || port <= 0 {
		t.Fatalf("parse port %q: %v", value, err)
	}
	return port
}
