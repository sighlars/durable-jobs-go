package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"jobs/internal/metrics"
	"jobs/internal/store"
)

// Handler executes a single claimed job. Returning a non-nil error triggers
// bounded retry with exponential backoff until max_attempts is reached.
type Handler func(ctx context.Context, job store.Job) error

// Config controls the bounded worker pool and lease behavior.
type Config struct {
	Concurrency   int
	PollInterval  time.Duration
	LeaseDuration time.Duration
	JobTimeout    time.Duration
	BaseBackoff   time.Duration
	MaxBackoff    time.Duration
}

func DefaultConfig() Config {
	return Config{
		Concurrency:   4,
		PollInterval:  250 * time.Millisecond,
		LeaseDuration: 30 * time.Second,
		JobTimeout:    15 * time.Second,
		BaseBackoff:   500 * time.Millisecond,
		MaxBackoff:    30 * time.Second,
	}
}

// Pool runs a fixed number of worker goroutines that claim and execute jobs.
type Pool struct {
	store    store.Store
	cfg      Config
	handlers map[string]Handler
	fallback Handler
	metrics  *metrics.Metrics
}

func NewPool(st store.Store, cfg Config, m *metrics.Metrics) *Pool {
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 1
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 250 * time.Millisecond
	}
	if cfg.LeaseDuration <= 0 {
		cfg.LeaseDuration = 30 * time.Second
	}
	if cfg.JobTimeout <= 0 {
		cfg.JobTimeout = 15 * time.Second
	}
	if cfg.BaseBackoff <= 0 {
		cfg.BaseBackoff = 500 * time.Millisecond
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = 30 * time.Second
	}
	if m == nil {
		m = metrics.New()
	}

	p := &Pool{
		store:    st,
		cfg:      cfg,
		handlers: make(map[string]Handler),
		metrics:  m,
	}
	p.Register("echo", defaultEchoHandler)
	p.Register("sleep", defaultSleepHandler)
	p.Register("fail", defaultFailHandler)
	p.fallback = defaultEchoHandler
	return p
}

// Register binds a job payload "type" to a Handler.
func (p *Pool) Register(jobType string, h Handler) {
	p.handlers[jobType] = h
}

// Run starts the bounded worker goroutines and blocks until ctx is cancelled
// and all in-flight jobs have finished.
func (p *Pool) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for i := range p.cfg.Concurrency {
		workerID := fmt.Sprintf("worker-%d", i+1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			p.runWorker(ctx, workerID)
		}()
	}
	wg.Wait()
}

func (p *Pool) runWorker(ctx context.Context, workerID string) {
	for {
		if ctx.Err() != nil {
			return
		}

		job, err := p.store.ClaimJob(ctx, workerID, p.cfg.LeaseDuration)
		if err != nil {
			if errors.Is(err, store.ErrNoJobAvailable) || errors.Is(err, context.Canceled) {
				if !sleepContext(ctx, p.cfg.PollInterval) {
					return
				}
				continue
			}
			slog.Warn("claim job failed", "worker", workerID, "err", err)
			if !sleepContext(ctx, p.cfg.PollInterval) {
				return
			}
			continue
		}

		p.executeOne(ctx, workerID, job)
	}
}

func (p *Pool) executeOne(parentCtx context.Context, workerID string, job store.Job) {
	p.metrics.WorkersActive.Add(1)
	defer p.metrics.WorkersActive.Add(-1)

	execCtx, cancel := context.WithTimeout(parentCtx, p.cfg.JobTimeout)
	defer cancel()

	// Renew lease periodically while the job is running.
	stopRenew := make(chan struct{})
	renewDone := make(chan struct{})
	go func() {
		defer close(renewDone)
		interval := p.cfg.LeaseDuration / 3
		if interval < 50*time.Millisecond {
			interval = 50 * time.Millisecond
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-stopRenew:
				return
			case <-execCtx.Done():
				return
			case <-ticker.C:
				if err := p.store.RenewLease(execCtx, job.ID, workerID, p.cfg.LeaseDuration); err != nil {
					return
				}
			}
		}
	}()

	h := p.resolveHandler(job)
	runErr := h(execCtx, job)

	close(stopRenew)
	<-renewDone

	// Use a short detached context for final state persistence so a shutdown
	// signal mid-flight still records completion/failure if DB is reachable.
	persistCtx, persistCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer persistCancel()

	if runErr == nil {
		if err := p.store.CompleteJob(persistCtx, job.ID, workerID); err != nil {
			slog.Error("complete job failed", "worker", workerID, "job_id", job.ID, "err", err)
			return
		}
		p.metrics.JobsCompletedTotal.Add(1)
		slog.Info("job completed", "worker", workerID, "job_id", job.ID, "title", job.Title)
		return
	}

	delay := p.backoffDelay(job.Attempts)
	finalStatus, err := p.store.FailJob(persistCtx, job.ID, workerID, runErr.Error(), delay)
	if err != nil {
		slog.Error("fail job update failed", "worker", workerID, "job_id", job.ID, "err", err)
		return
	}
	if finalStatus == store.StatusFailed {
		p.metrics.JobsFailedTotal.Add(1)
		slog.Warn("job permanently failed", "worker", workerID, "job_id", job.ID, "attempts", job.Attempts+1, "err", runErr)
	} else {
		p.metrics.JobsRetriedTotal.Add(1)
		slog.Warn("job scheduled for retry", "worker", workerID, "job_id", job.ID, "attempts", job.Attempts+1, "retry_in", delay, "err", runErr)
	}
}

func (p *Pool) resolveHandler(job store.Job) Handler {
	var meta struct {
		Type string `json:"type"`
	}
	if len(job.Payload) > 0 && json.Unmarshal(job.Payload, &meta) == nil && meta.Type != "" {
		if h, ok := p.handlers[meta.Type]; ok {
			return h
		}
	}
	return p.fallback
}

func (p *Pool) backoffDelay(attempts int) time.Duration {
	delay := p.cfg.BaseBackoff
	for range attempts {
		delay *= 2
		if delay >= p.cfg.MaxBackoff {
			delay = p.cfg.MaxBackoff
			break
		}
	}
	// Add up to 25% jitter to prevent retry storms.
	if delay > 0 {
		jitter := time.Duration(rand.Int64N(int64(delay/4) + 1))
		delay += jitter
	}
	return delay
}

func sleepContext(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func defaultEchoHandler(_ context.Context, _ store.Job) error {
	return nil
}

func defaultSleepHandler(ctx context.Context, job store.Job) error {
	var args struct {
		DurationMs int `json:"duration_ms"`
	}
	_ = json.Unmarshal(job.Payload, &args)
	if args.DurationMs <= 0 {
		args.DurationMs = 100
	}
	if !sleepContext(ctx, time.Duration(args.DurationMs)*time.Millisecond) {
		return ctx.Err()
	}
	return nil
}

func defaultFailHandler(_ context.Context, job store.Job) error {
	var args struct {
		Error string `json:"error"`
	}
	_ = json.Unmarshal(job.Payload, &args)
	if args.Error == "" {
		args.Error = "simulated failure"
	}
	return errors.New(args.Error)
}
