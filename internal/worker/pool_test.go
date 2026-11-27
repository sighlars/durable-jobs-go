package worker

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"jobs/internal/metrics"
	"jobs/internal/store"
)

func TestPool_ExecutesAndCompletesJob(t *testing.T) {
	st := store.NewMemoryStore()
	m := metrics.New()
	cfg := Config{
		Concurrency:   2,
		PollInterval:  10 * time.Millisecond,
		LeaseDuration: time.Second,
		JobTimeout:    time.Second,
		BaseBackoff:   10 * time.Millisecond,
		MaxBackoff:    50 * time.Millisecond,
	}
	pool := NewPool(st, cfg, m)

	j, _, err := st.CreateJob(context.Background(), store.CreateJobParams{
		Title:   "echo-task",
		Payload: json.RawMessage(`{"type":"echo"}`),
	})
	if err != nil {
		t.Fatalf("create job: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		pool.Run(ctx)
		close(done)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		got, err := st.GetJob(context.Background(), j.ID)
		if err == nil && got.Status == store.StatusDone {
			cancel()
			<-done
			if m.JobsCompletedTotal.Load() != 1 {
				t.Fatalf("JobsCompletedTotal = %d, want 1", m.JobsCompletedTotal.Load())
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done
	t.Fatal("job did not reach done state before timeout")
}

func TestPool_RetriesThenFails(t *testing.T) {
	st := store.NewMemoryStore()
	m := metrics.New()
	cfg := Config{
		Concurrency:   1,
		PollInterval:  10 * time.Millisecond,
		LeaseDuration: time.Second,
		JobTimeout:    time.Second,
		BaseBackoff:   5 * time.Millisecond,
		MaxBackoff:    20 * time.Millisecond,
	}
	pool := NewPool(st, cfg, m)

	var calls atomic.Int32
	pool.Register("flaky", func(_ context.Context, _ store.Job) error {
		calls.Add(1)
		return errors.New("downstream 503")
	})

	j, _, err := st.CreateJob(context.Background(), store.CreateJobParams{
		Title:       "retry-me",
		Payload:     json.RawMessage(`{"type":"flaky"}`),
		MaxAttempts: 3,
	})
	if err != nil {
		t.Fatalf("create job: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		pool.Run(ctx)
		close(done)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		got, err := st.GetJob(context.Background(), j.ID)
		if err == nil && got.Status == store.StatusFailed {
			cancel()
			<-done
			if calls.Load() != 3 {
				t.Fatalf("calls = %d, want 3", calls.Load())
			}
			if got.Attempts != 3 {
				t.Fatalf("attempts = %d, want 3", got.Attempts)
			}
			if got.LastError == nil || *got.LastError != "downstream 503" {
				t.Fatalf("last_error = %v, want downstream 503", got.LastError)
			}
			if m.JobsFailedTotal.Load() != 1 || m.JobsRetriedTotal.Load() != 2 {
				t.Fatalf("metrics mismatch: failed=%d retried=%d", m.JobsFailedTotal.Load(), m.JobsRetriedTotal.Load())
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done
	t.Fatal("job did not reach failed state before timeout")
}

func TestPool_GracefulShutdownWaitsForInFlight(t *testing.T) {
	st := store.NewMemoryStore()
	cfg := Config{
		Concurrency:   1,
		PollInterval:  10 * time.Millisecond,
		LeaseDuration: time.Second,
		JobTimeout:    time.Second,
		BaseBackoff:   10 * time.Millisecond,
		MaxBackoff:    50 * time.Millisecond,
	}
	pool := NewPool(st, cfg, nil)

	started := make(chan struct{})
	release := make(chan struct{})
	pool.Register("hold", func(_ context.Context, _ store.Job) error {
		close(started)
		<-release
		return nil
	})

	j, _, err := st.CreateJob(context.Background(), store.CreateJobParams{
		Title:   "inflight",
		Payload: json.RawMessage(`{"type":"hold"}`),
	})
	if err != nil {
		t.Fatalf("create job: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		pool.Run(ctx)
		close(done)
	}()

	<-started
	cancel() // trigger shutdown while job is in flight

	select {
	case <-done:
		t.Fatal("pool exited before in-flight job completed")
	case <-time.After(30 * time.Millisecond):
	}

	close(release)
	<-done

	got, err := st.GetJob(context.Background(), j.ID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if got.Status != store.StatusDone {
		t.Fatalf("status = %s, want done", got.Status)
	}
}
