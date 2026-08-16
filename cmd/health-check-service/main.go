package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/zap"

	"github.com/sudheerpailu/health-check-service/internal/api"
	"github.com/sudheerpailu/health-check-service/internal/checker"
	"github.com/sudheerpailu/health-check-service/internal/config"
	"github.com/sudheerpailu/health-check-service/internal/observability"
	"github.com/sudheerpailu/health-check-service/internal/scheduler"
	"github.com/sudheerpailu/health-check-service/internal/store"
	"github.com/sudheerpailu/health-check-service/internal/store/postgres"
)

var version = "dev"

const schedulerSnapshotInterval = 30 * time.Second

func main() {
	os.Exit(mainWithArgs(os.Args[1:], os.Stdout, os.Stderr))
}

func mainWithArgs(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("health-check-service", flag.ContinueOnError)
	flags.SetOutput(stderr)
	showVersion := flags.Bool("version", false, "print version and exit")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	if *showVersion {
		fmt.Fprintf(stdout, "health-check-service %s\n", version)
		return 0
	}
	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintf(stderr, "configuration error: %v\n", err)
		return 1
	}
	if err := run(context.Background(), newRunDependencies(cfg)); err != nil {
		fmt.Fprintf(stderr, "runtime error: %v\n", err)
		return 1
	}
	return 0
}

type runtimeStore interface {
	store.Store
	Stats() sql.DBStats
	Close() error
}

type runtimeChecker interface {
	store.Checker
	CloseIdleConnections()
}

type runtimePool interface {
	scheduler.DispatcherPool
	Start(context.Context)
	StopAccepting()
	Drain(context.Context) error
}

type runtimeDispatcher interface {
	Run(context.Context) error
	StopAndWait(context.Context) error
}

type runtimeHTTPServer interface {
	ListenAndServe() error
	Shutdown(context.Context) error
	Close() error
}

type runDependencies struct {
	config config.Config

	newLogger         func() (*zap.Logger, error)
	openStore         func(context.Context, config.Config) (runtimeStore, error)
	newMetrics        func() (*observability.Metrics, http.Handler, error)
	newChecker        func(time.Duration, *observability.Metrics, *zap.Logger) (runtimeChecker, error)
	runtimeOwner      func() (string, error)
	newPool           func(config.Config, runtimeChecker, runtimeStore, *observability.Metrics, *zap.Logger) (runtimePool, error)
	newDispatcher     func(config.Config, runtimeStore, runtimePool, *observability.Metrics, *zap.Logger, string) (runtimeDispatcher, error)
	newRouter         func(store.Store, string, *zap.Logger, *observability.Logger, http.Handler, func() bool, func(bool)) http.Handler
	newServer         func(string, http.Handler) runtimeHTTPServer
	newMetricsHandler func(*observability.Metrics) http.Handler
	signalSource      func() (<-chan struct{}, func())
	recordEvent       func(string)
	readiness         *atomic.Bool
}

func newRunDependencies(cfg config.Config) runDependencies {
	return runDependencies{
		config: cfg,
		newLogger: func() (*zap.Logger, error) {
			return zap.NewProduction()
		},
		openStore: func(ctx context.Context, cfg config.Config) (runtimeStore, error) {
			return postgres.Open(ctx, struct {
				URL                                    string
				MaxOpenConnections, MaxIdleConnections int
			}{
				URL:                cfg.Database.URL,
				MaxOpenConnections: cfg.Database.MaxOpenConnections,
				MaxIdleConnections: cfg.Database.MaxIdleConnections,
			})
		},
		newMetrics: func() (*observability.Metrics, http.Handler, error) {
			registry := prometheus.NewRegistry()
			metrics, err := observability.NewMetrics(registry)
			if err != nil {
				return nil, nil, err
			}
			return metrics, promhttp.HandlerFor(registry, promhttp.HandlerOpts{}), nil
		},
		newChecker: func(timeout time.Duration, metrics *observability.Metrics, logger *zap.Logger) (runtimeChecker, error) {
			return checker.New(timeout, metrics, logger)
		},
		runtimeOwner: scheduler.RuntimeOwner,
		newPool: func(cfg config.Config, checker runtimeChecker, repo runtimeStore, metrics *observability.Metrics, logger *zap.Logger) (runtimePool, error) {
			return scheduler.NewPool(scheduler.PoolConfig{
				WorkerCount:           cfg.Checker.WorkerCount,
				OutboundRPS:           cfg.Checker.OutboundRPS,
				RequestTimeout:        cfg.Checker.RequestTimeout,
				MinPersistenceBackoff: cfg.Checker.DBRetryInitial,
				MaxPersistenceBackoff: cfg.Checker.DBRetryMax,
			}, checker, repo, metrics, logger)
		},
		newDispatcher: func(cfg config.Config, repo runtimeStore, pool runtimePool, metrics *observability.Metrics, logger *zap.Logger, owner string) (runtimeDispatcher, error) {
			return scheduler.NewDispatcher(scheduler.DispatcherConfig{
				MaxClaimBatchSize: cfg.Checker.MaxClaimBatchSize,
				LeaseDuration:     cfg.Checker.LeaseDuration,
				PollInterval:      cfg.Checker.PollInterval,
				MaxJitter:         cfg.Checker.PollJitter,
				MaxEmptyDelay:     cfg.Checker.EmptyPollMaxBackoff,
				MinDBRetryDelay:   cfg.Checker.DBRetryInitial,
				MaxDBRetryDelay:   cfg.Checker.DBRetryMax,
				Owner:             owner,
			}, repo, pool, scheduler.WithDispatcherObservability(metrics, logger))
		},
		newRouter: func(repo store.Store, bearer string, logger *zap.Logger, eventLogger *observability.Logger, metricsHandler http.Handler, isShuttingDown func() bool, dbProbeResult func(bool)) http.Handler {
			return api.NewRouter(api.Dependencies{
				Store:          repo,
				BearerToken:    bearer,
				Logger:         logger,
				EventLogger:    eventLogger,
				MetricsHandler: metricsHandler,
				DBProbeResult:  dbProbeResult,
				IsShuttingDown: isShuttingDown,
			})
		},
		newServer: func(address string, handler http.Handler) runtimeHTTPServer {
			return &http.Server{Addr: address, Handler: handler}
		},
		newMetricsHandler: func(metrics *observability.Metrics) http.Handler {
			return promhttp.HandlerFor(prometheus.NewRegistry(), promhttp.HandlerOpts{})
		},
		signalSource: func() (<-chan struct{}, func()) {
			channel := make(chan struct{}, 1)
			signals := make(chan os.Signal, 1)
			stop := make(chan struct{})
			signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
			done := make(chan struct{})
			go func() {
				defer close(done)
				select {
				case <-signals:
					channel <- struct{}{}
				case <-stop:
				}
			}()
			return channel, func() {
				signal.Stop(signals)
				close(stop)
				<-done
			}
		},
		recordEvent: func(string) {},
		readiness: func() *atomic.Bool {
			value := &atomic.Bool{}
			value.Store(true)
			return value
		}(),
	}
}

func run(parent context.Context, deps runDependencies) error {
	logger, err := deps.newLogger()
	if err != nil {
		return fmt.Errorf("construct logger: %w", err)
	}
	eventLogger := observability.NewLogger(logger)
	defer func() {
		_ = eventLogger.Sync()
	}()

	startupCtx, cancelStartup := context.WithTimeout(parent, 10*time.Second)
	defer cancelStartup()
	repo, err := deps.openStore(startupCtx, deps.config)
	if err != nil {
		return err
	}
	storeClosed := false
	defer func() {
		if !storeClosed {
			_ = repo.Close()
		}
	}()
	if err := repo.VerifySchema(startupCtx); err != nil {
		return err
	}

	metrics, metricsHandler, err := deps.newMetrics()
	if err != nil {
		return fmt.Errorf("construct metrics: %w", err)
	}
	checkClient, err := deps.newChecker(deps.config.Checker.RequestTimeout, metrics, logger)
	if err != nil {
		return fmt.Errorf("construct checker: %w", err)
	}
	owner, err := deps.runtimeOwner()
	if err != nil {
		return fmt.Errorf("resolve runtime owner: %w", err)
	}
	pool, err := deps.newPool(deps.config, checkClient, repo, metrics, logger)
	if err != nil {
		return fmt.Errorf("construct pool: %w", err)
	}
	dispatcher, err := deps.newDispatcher(deps.config, repo, pool, metrics, logger, owner)
	if err != nil {
		return fmt.Errorf("construct dispatcher: %w", err)
	}
	metrics.SetDBUp(true)
	metrics.ObserveDBStats(repo.Stats())
	defer startSchedulerSnapshotLoop(parent, repo, metrics, eventLogger)()
	shuttingDown := deps.readiness
	if metricsHandler == nil {
		metricsHandler = deps.newMetricsHandler(metrics)
	}
	router := deps.newRouter(repo, deps.config.Auth.BearerToken, logger, eventLogger, metricsHandler, func() bool {
		return !shuttingDown.Load()
	}, metrics.SetDBUp)
	server := deps.newServer(deps.config.HTTP.Address, router)
	processCtx, cancelProcess := context.WithCancel(parent)
	workerCtx, cancelWorker := context.WithCancel(context.Background())
	defer cancelProcess()
	defer cancelWorker()

	pool.Start(workerCtx)

	dispatcherErr := make(chan error, 1)
	go func() { dispatcherErr <- dispatcher.Run(processCtx) }()

	serverErr := make(chan error, 1)
	go func() { serverErr <- server.ListenAndServe() }()
	signals, stopSignals := deps.signalSource()
	defer stopSignals()

	select {
	case err := <-dispatcherErr:
		if err != nil && !errors.Is(err, context.Canceled) {
			return err
		}
	case err := <-serverErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	case <-signals:
	}

	shuttingDown.Store(false)
	deps.recordEvent("readiness_false")
	deps.recordEvent("shutdown_started")
	eventLogger.ShutdownStarted(observability.ShutdownStartedFields{Deadline: deps.config.Shutdown.Timeout})

	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), deps.config.Shutdown.Timeout)
	defer cancelShutdown()
	stopErr := dispatcher.StopAndWait(shutdownCtx)
	if stopErr != nil && !errors.Is(stopErr, context.DeadlineExceeded) && !errors.Is(stopErr, context.Canceled) {
		return stopErr
	}
	pool.StopAccepting()

	var wg sync.WaitGroup
	var serverShutdownErr error
	var drainErr error
	wg.Add(2)
	go func() {
		defer wg.Done()
		serverShutdownErr = server.Shutdown(shutdownCtx)
	}()
	go func() {
		defer wg.Done()
		drainErr = pool.Drain(shutdownCtx)
	}()
	wg.Wait()

	timedOut := errors.Is(shutdownCtx.Err(), context.DeadlineExceeded) ||
		errors.Is(serverShutdownErr, context.DeadlineExceeded) ||
		errors.Is(drainErr, context.DeadlineExceeded) ||
		errors.Is(stopErr, context.DeadlineExceeded)
	if timedOut {
		deps.recordEvent("worker_cancel")
	}
	_ = server.Close()
	cancelProcess()
	cancelWorker()
	checkClient.CloseIdleConnections()
	storeClosed = true
	if err := repo.Close(); err != nil {
		return err
	}
	deps.recordEvent("shutdown_complete")
	eventLogger.ShutdownComplete(observability.ShutdownCompleteFields{Deadline: deps.config.Shutdown.Timeout, TimedOut: timedOut})
	return nil
}

func startSchedulerSnapshotLoop(parent context.Context, repo runtimeStore, metrics *observability.Metrics, logger *observability.Logger) func() {
	if metrics == nil || repo == nil {
		return func() {}
	}
	snapshotStore, ok := repo.(store.SchedulerSnapshotStore)
	if !ok {
		return func() {}
	}
	sampler, err := observability.NewSchedulerSampler(snapshotStore, metrics, depsSnapshotTimeout())
	if err != nil {
		return func() {}
	}
	ctx, cancel := context.WithCancel(parent)
	sample := func() {
		if err := sampler.Sample(ctx); err != nil {
			metrics.SetDBUp(false)
			logger.DatabaseUnavailable(observability.DatabaseUnavailableFields{
				Operation: "scheduler_snapshot",
				ErrorType: "internal",
			})
			return
		}
		metrics.SetDBUp(true)
		metrics.ObserveDBStats(repo.Stats())
	}
	sample()
	ticker := time.NewTicker(schedulerSnapshotInterval)
	go func() {
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				sample()
			case <-ctx.Done():
				return
			}
		}
	}()
	return cancel
}

func depsSnapshotTimeout() time.Duration {
	return 5 * time.Second
}
