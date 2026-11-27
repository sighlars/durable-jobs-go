package store

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestMemoryStore_Idempotency(t *testing.T) {
	st := NewMemoryStore()
	ctx := context.Background()
	key := "req-123"

	first, created, err := st.CreateJob(ctx, CreateJobParams{
		Title:          "send-email",
		IdempotencyKey: &key,
	})
	if err != nil {
		t.Fatalf("first create: %v", err)
	}
	if !created {
		t.Fatal("expected created=true on first call")
	}

	second, created, err := st.CreateJob(ctx, CreateJobParams{
		Title:          "send-email",
		IdempotencyKey: &key,
	})
	if err != nil {
		t.Fatalf("second create: %v", err)
	}
	if created {
		t.Fatal("expected created=false on idempotent replay")
	}
	if second.ID != first.ID {
		t.Fatalf("id mismatch: got %s, want %s", second.ID, first.ID)
	}
}

func TestMemoryStore_ClaimRetryAndFail(t *testing.T) {
	st := NewMemoryStore()
	ctx := context.Background()

	j, _, err := st.CreateJob(ctx, CreateJobParams{
		Title:       "flaky-job",
		MaxAttempts: 2,
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}

	claimed, err := st.ClaimJob(ctx, "w1", time.Second)
	if err != nil {
		t.Fatalf("claim 1: %v", err)
	}
	if claimed.ID != j.ID || claimed.Status != StatusRunning {
		t.Fatalf("unexpected claimed job: %+v", claimed)
	}

	// Completing with wrong worker should fail with ErrLeaseLost.
	if err := st.CompleteJob(ctx, j.ID, "w2"); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("CompleteJob wrong worker: got %v, want ErrLeaseLost", err)
	}

	// First failure schedules retry.
	status, err := st.FailJob(ctx, j.ID, "w1", "boom 1", 0)
	if err != nil {
		t.Fatalf("fail 1: %v", err)
	}
	if status != StatusPending {
		t.Fatalf("status after 1st fail = %s, want pending", status)
	}

	// Re-claim and fail again -> terminal failed.
	if _, err := st.ClaimJob(ctx, "w2", time.Second); err != nil {
		t.Fatalf("claim 2: %v", err)
	}
	status, err = st.FailJob(ctx, j.ID, "w2", "boom 2", 0)
	if err != nil {
		t.Fatalf("fail 2: %v", err)
	}
	if status != StatusFailed {
		t.Fatalf("status after 2nd fail = %s, want failed", status)
	}

	if _, err := st.ClaimJob(ctx, "w1", time.Second); !errors.Is(err, ErrNoJobAvailable) {
		t.Fatalf("expected ErrNoJobAvailable, got %v", err)
	}
}

func TestMemoryStore_ExpiredLeaseRecovery(t *testing.T) {
	st := NewMemoryStore()
	ctx := context.Background()

	j, _, err := st.CreateJob(ctx, CreateJobParams{Title: "crash-test"})
	if err != nil {
		t.Fatalf("create: %v", err)
	}

	// Claim with a tiny lease that expires immediately.
	if _, err := st.ClaimJob(ctx, "dead-worker", 1*time.Millisecond); err != nil {
		t.Fatalf("claim: %v", err)
	}
	time.Sleep(5 * time.Millisecond)

	recovered, err := st.ClaimJob(ctx, "live-worker", time.Second)
	if err != nil {
		t.Fatalf("recover claim: %v", err)
	}
	if recovered.ID != j.ID || *recovered.LeaseOwner != "live-worker" {
		t.Fatalf("expected live-worker to take over lease, got %+v", recovered)
	}
}
