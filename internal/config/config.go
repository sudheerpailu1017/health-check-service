// Package config loads and validates process configuration.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	defaultHTTPAddress       = ":8080"
	defaultWorkerCount       = 20
	defaultMaxClaimBatchSize = 20
	defaultRequestTimeout    = 5 * time.Second
	fixedLeaseDuration       = 15 * time.Second
	defaultPollInterval      = time.Second
	defaultPollJitter        = 200 * time.Millisecond
	minimumEmptyPollBackoff  = time.Second
	defaultEmptyPollBackoff  = 2 * time.Second
	defaultDBRetryInitial    = 200 * time.Millisecond
	defaultDBRetryMax        = 2 * time.Second
	defaultShutdownTimeout   = 10 * time.Second
)

// Config contains all process settings after environment validation.
type Config struct {
	HTTP    struct{ Address string }
	Checker struct {
		WorkerCount, MaxClaimBatchSize, OutboundRPS   int
		RequestTimeout, LeaseDuration                 time.Duration
		PollInterval, PollJitter, EmptyPollMaxBackoff time.Duration
		DBRetryInitial, DBRetryMax                    time.Duration
	}
	Database struct {
		URL                                    string
		MaxOpenConnections, MaxIdleConnections int
	}
	Auth     struct{ BearerToken string }
	Shutdown struct{ Timeout time.Duration }
}

// Load reads configuration from the process environment and rejects unsafe
// combinations before the service begins accepting work.
func Load() (Config, error) {
	var cfg Config

	cfg.HTTP.Address = stringEnv("HTTP_ADDRESS", defaultHTTPAddress)
	cfg.Database.URL = strings.TrimSpace(os.Getenv("DATABASE_URL"))
	cfg.Auth.BearerToken = os.Getenv("API_BEARER_TOKEN")

	var err error
	if cfg.Checker.WorkerCount, err = intEnv("WORKER_COUNT", defaultWorkerCount); err != nil {
		return Config{}, err
	}
	if cfg.Checker.OutboundRPS, err = intEnv("OUTBOUND_RPS", 0); err != nil {
		return Config{}, err
	}
	if cfg.Checker.MaxClaimBatchSize, err = intEnv("MAX_CLAIM_BATCH_SIZE", defaultMaxClaimBatchSize); err != nil {
		return Config{}, err
	}
	if cfg.Checker.RequestTimeout, err = durationEnv("REQUEST_TIMEOUT", defaultRequestTimeout); err != nil {
		return Config{}, err
	}
	cfg.Checker.LeaseDuration = fixedLeaseDuration
	if cfg.Checker.PollInterval, err = durationEnv("POLL_INTERVAL", defaultPollInterval); err != nil {
		return Config{}, err
	}
	if cfg.Checker.PollJitter, err = durationEnv("POLL_JITTER", defaultPollJitter); err != nil {
		return Config{}, err
	}
	if cfg.Checker.EmptyPollMaxBackoff, err = durationEnv("EMPTY_POLL_MAX_BACKOFF", defaultEmptyPollBackoff); err != nil {
		return Config{}, err
	}
	if cfg.Checker.DBRetryInitial, err = durationEnv("DB_RETRY_INITIAL", defaultDBRetryInitial); err != nil {
		return Config{}, err
	}
	if cfg.Checker.DBRetryMax, err = durationEnv("DB_RETRY_MAX", defaultDBRetryMax); err != nil {
		return Config{}, err
	}
	if cfg.Shutdown.Timeout, err = durationEnv("SHUTDOWN_TIMEOUT", defaultShutdownTimeout); err != nil {
		return Config{}, err
	}

	if cfg.Database.URL == "" {
		return Config{}, fmt.Errorf("database URL is required")
	}
	if utf8.RuneCountInString(cfg.Auth.BearerToken) < 32 {
		return Config{}, fmt.Errorf("API bearer token must be at least 32 characters")
	}
	if cfg.Checker.WorkerCount <= 0 {
		return Config{}, fmt.Errorf("worker count must be positive")
	}
	if cfg.Checker.OutboundRPS < 0 {
		return Config{}, fmt.Errorf("outbound RPS must be >= 0")
	}
	if cfg.Checker.MaxClaimBatchSize <= 0 {
		return Config{}, fmt.Errorf("maximum claim batch size must be positive")
	}
	if cfg.Checker.RequestTimeout <= 0 {
		return Config{}, fmt.Errorf("request timeout must be positive")
	}
	if cfg.Checker.RequestTimeout >= cfg.Checker.LeaseDuration {
		return Config{}, fmt.Errorf("request timeout must be shorter than lease duration")
	}
	if cfg.Checker.PollInterval != defaultPollInterval {
		return Config{}, fmt.Errorf("poll interval must be 1s")
	}
	if cfg.Checker.PollJitter < 0 || cfg.Checker.PollJitter > defaultPollJitter {
		return Config{}, fmt.Errorf("poll jitter must be between 0s and 200ms")
	}
	if cfg.Checker.EmptyPollMaxBackoff < minimumEmptyPollBackoff || cfg.Checker.EmptyPollMaxBackoff > defaultEmptyPollBackoff {
		return Config{}, fmt.Errorf("empty poll maximum backoff must be between 1s and 2s")
	}
	if cfg.Checker.DBRetryInitial < defaultDBRetryInitial || cfg.Checker.DBRetryInitial > defaultDBRetryMax || cfg.Checker.DBRetryMax < defaultDBRetryInitial || cfg.Checker.DBRetryMax > defaultDBRetryMax || cfg.Checker.DBRetryInitial > cfg.Checker.DBRetryMax {
		return Config{}, fmt.Errorf("database retry durations must be between 200ms and 2s and ordered")
	}
	if cfg.Shutdown.Timeout <= 0 {
		return Config{}, fmt.Errorf("shutdown timeout must be positive")
	}

	cfg.Database.MaxOpenConnections = cfg.Checker.WorkerCount + 5
	cfg.Database.MaxIdleConnections = 5
	return cfg, nil
}

func stringEnv(name, fallback string) string {
	if value, ok := os.LookupEnv(name); ok {
		return value
	}
	return fallback
}

func intEnv(name string, fallback int) (int, error) {
	value := stringEnv(name, "")
	if value == "" {
		return fallback, nil
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		return 0, fmt.Errorf("%s must be an integer: %w", name, err)
	}
	return parsed, nil
}

func durationEnv(name string, fallback time.Duration) (time.Duration, error) {
	value := stringEnv(name, "")
	if value == "" {
		return fallback, nil
	}
	parsed, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("%s must be a duration: %w", name, err)
	}
	return parsed, nil
}
