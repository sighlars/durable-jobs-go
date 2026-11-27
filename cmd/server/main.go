package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"jobs/internal/api"
	"jobs/internal/metrics"
	"jobs/internal/store"
	"jobs/internal/worker"
)

type config struct {
	port              string
	databaseURL       string
	maxConns          int32
	authToken         string
	maxInFlight       int
	workerConcurrency int
}

func loadConfig() config {
	return config{
		port:              envOr("PORT", "8080"),
		databaseURL:       os.Getenv("DATABASE_URL"),
		maxConns:          int32(envInt("DB_MAX_CONNS", 10)),
		authToken:         os.Getenv("API_TOKEN"),
		maxInFlight:       envInt("MAX_IN_FLIGHT", 64),
		workerConcurrency: envInt("WORKER_CONCURRENCY", 4),
	}
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return fallback
}

func main() {
	cfg := loadConfig()
	if cfg.databaseURL == "" {
		slog.Error("DATABASE_URL is required")
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	poolCfg, err := pgxpool.ParseConfig(cfg.databaseURL)
	if err != nil {
		slog.Error("invalid DATABASE_URL", "err", err)
		os.Exit(1)
	}
	// Pool size is the single choke point protecting Postgres and this box. (DECISIONS #1)
	poolCfg.MaxConns = cfg.maxConns
	poolCfg.MinConns = 1
	poolCfg.MaxConnLifetime = 30 * time.Minute
	poolCfg.MaxConnIdleTime = 5 * time.Minute

	// pgxpool.NewWithConfig does not connect eagerly, so the API boots even if the DB
	// is down: it starts degraded, /readyz reports not-ready, and recovers later.
	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		slog.Error("create pool", "err", err)
		os.Exit(1)
	}
	defer pool.Close()

	st := store.NewPostgresStore(pool)
	m := metrics.New()

	var schemaReady atomic.Bool
	schemaDone := make(chan struct{})
	go ensureSchema(ctx, pool, &schemaReady, schemaDone)

	// Start bounded worker pool once schema is applied.
	workerCfg := worker.DefaultConfig()
	workerCfg.Concurrency = cfg.workerConcurrency
	workerPool := worker.NewPool(st, workerCfg, m)
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		select {
		case <-schemaDone:
			if ctx.Err() != nil {
				return
			}
			slog.Info("worker pool starting", "concurrency", workerCfg.Concurrency)
			workerPool.Run(ctx)
		case <-ctx.Done():
		}
	}()

	ready := func(ctx context.Context) error {
		if !schemaReady.Load() {
			return errors.New("schema not ready")
		}
		return pool.Ping(ctx)
	}

	apiCfg := api.Config{
		AuthToken:   cfg.authToken,
		MaxInFlight: cfg.maxInFlight,
		Metrics:     m,
	}

	srv := &http.Server{
		Addr:              ":" + cfg.port,
		Handler:           api.NewServer(st, ready, apiCfg).Handler(),
		ReadHeaderTimeout: 5 * time.Second,  // Slowloris guard
		ReadTimeout:       15 * time.Second, // cap whole-request read
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second, // keep-alive reuse without leaking conns
	}

	go func() {
		slog.Info("listening", "addr", srv.Addr, "max_conns", cfg.maxConns, "max_in_flight", cfg.maxInFlight)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("listen failed", "err", err)
			stop()
		}
	}()

	<-ctx.Done()
	slog.Info("shutdown signal received")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		slog.Error("http graceful shutdown failed", "err", err)
	}

	// Wait for in-flight worker jobs to finish cleanly.
	<-workerDone
	slog.Info("stopped cleanly")
}

// ensureSchema retries migrations with capped backoff until they succeed.
func ensureSchema(ctx context.Context, pool *pgxpool.Pool, ready *atomic.Bool, done chan struct{}) {
	backoff := time.Second
	for {
		if err := store.Migrate(ctx, pool); err == nil {
			ready.Store(true)
			close(done)
			slog.Info("schema ready")
			return
		} else {
			slog.Warn("schema not ready, retrying", "err", err, "backoff", backoff.String())
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		if backoff < 30*time.Second {
			backoff *= 2
		}
	}
}
