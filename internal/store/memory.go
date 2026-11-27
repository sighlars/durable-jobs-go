package store

import (
	"context"
	"encoding/json"
	"sort"
	"sync"
	"time"

	"github.com/google/uuid"
)

// MemoryStore is the thread-safe in-memory Store implementation for tests and local runs.
type MemoryStore struct {
	mu      sync.RWMutex
	jobs    map[string]Job
	byIdem  map[string]string
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		jobs:   make(map[string]Job),
		byIdem: make(map[string]string),
	}
}

func (m *MemoryStore) Ping(context.Context) error { return nil }

func cloneJob(j Job) Job {
	if j.Payload != nil {
		p := make(json.RawMessage, len(j.Payload))
		copy(p, j.Payload)
		j.Payload = p
	}
	return j
}

func (m *MemoryStore) ListJobs(_ context.Context, status string, limit int) ([]Job, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	jobs := make([]Job, 0, len(m.jobs))
	for _, j := range m.jobs {
		if status != "" && j.Status != status {
			continue
		}
		jobs = append(jobs, cloneJob(j))
	}
	sort.Slice(jobs, func(i, k int) bool { return jobs[i].CreatedAt.After(jobs[k].CreatedAt) })
	if limit > 0 && len(jobs) > limit {
		jobs = jobs[:limit]
	}
	return jobs, nil
}

func (m *MemoryStore) GetJob(_ context.Context, id string) (Job, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	j, ok := m.jobs[id]
	if !ok {
		return Job{}, ErrNotFound
	}
	return cloneJob(j), nil
}

func (m *MemoryStore) CreateJob(_ context.Context, params CreateJobParams) (Job, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if params.IdempotencyKey != nil {
		if existingID, ok := m.byIdem[*params.IdempotencyKey]; ok {
			if j, exists := m.jobs[existingID]; exists {
				return cloneJob(j), false, nil
			}
		}
	}

	payload := params.Payload
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}
	maxAttempts := params.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = 3
	}
	now := nowUTC()
	var idemCopy *string
	if params.IdempotencyKey != nil {
		v := *params.IdempotencyKey
		idemCopy = &v
	}

	j := Job{
		ID:             uuid.NewString(),
		Title:          params.Title,
		Status:         StatusPending,
		Payload:        payload,
		IdempotencyKey: idemCopy,
		Attempts:       0,
		MaxAttempts:    maxAttempts,
		NextRunAt:      now,
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	m.jobs[j.ID] = j
	if idemCopy != nil {
		m.byIdem[*idemCopy] = j.ID
	}
	return cloneJob(j), true, nil
}

func (m *MemoryStore) UpdateJob(_ context.Context, id string, title, status *string) (Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, ok := m.jobs[id]
	if !ok {
		return Job{}, ErrNotFound
	}
	if title != nil {
		j.Title = *title
	}
	if status != nil {
		j.Status = *status
	}
	j.UpdatedAt = nowUTC()
	m.jobs[id] = j
	return cloneJob(j), nil
}

func (m *MemoryStore) DeleteJob(_ context.Context, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, ok := m.jobs[id]
	if !ok {
		return ErrNotFound
	}
	if j.IdempotencyKey != nil {
		delete(m.byIdem, *j.IdempotencyKey)
	}
	delete(m.jobs, id)
	return nil
}

func (m *MemoryStore) ClaimJob(_ context.Context, workerID string, leaseDuration time.Duration) (Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := nowUTC()
	var best *Job
	for _, j := range m.jobs {
		claimable := (j.Status == StatusPending && !j.NextRunAt.After(now)) ||
			(j.Status == StatusRunning && j.LeaseExpiresAt != nil && j.LeaseExpiresAt.Before(now))
		if !claimable {
			continue
		}
		if best == nil ||
			j.NextRunAt.Before(best.NextRunAt) ||
			(j.NextRunAt.Equal(best.NextRunAt) && j.CreatedAt.Before(best.CreatedAt)) {
			candidate := j
			best = &candidate
		}
	}
	if best == nil {
		return Job{}, ErrNoJobAvailable
	}

	exp := now.Add(leaseDuration)
	owner := workerID
	best.Status = StatusRunning
	best.LeaseOwner = &owner
	best.LeaseExpiresAt = &exp
	best.UpdatedAt = now
	m.jobs[best.ID] = *best
	return cloneJob(*best), nil
}

func (m *MemoryStore) CompleteJob(_ context.Context, id, workerID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	j, ok := m.jobs[id]
	if !ok || j.Status != StatusRunning || j.LeaseOwner == nil || *j.LeaseOwner != workerID {
		return ErrLeaseLost
	}
	j.Status = StatusDone
	j.LeaseOwner = nil
	j.LeaseExpiresAt = nil
	j.UpdatedAt = nowUTC()
	m.jobs[id] = j
	return nil
}

func (m *MemoryStore) FailJob(_ context.Context, id, workerID, errMsg string, retryDelay time.Duration) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	j, ok := m.jobs[id]
	if !ok || j.Status != StatusRunning || j.LeaseOwner == nil || *j.LeaseOwner != workerID {
		return "", ErrLeaseLost
	}

	now := nowUTC()
	j.Attempts++
	msg := errMsg
	j.LastError = &msg
	j.LeaseOwner = nil
	j.LeaseExpiresAt = nil
	j.UpdatedAt = now

	if j.Attempts >= j.MaxAttempts {
		j.Status = StatusFailed
	} else {
		j.Status = StatusPending
		j.NextRunAt = now.Add(retryDelay)
	}
	m.jobs[id] = j
	return j.Status, nil
}

func (m *MemoryStore) RenewLease(_ context.Context, id, workerID string, leaseDuration time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	j, ok := m.jobs[id]
	if !ok || j.Status != StatusRunning || j.LeaseOwner == nil || *j.LeaseOwner != workerID {
		return ErrLeaseLost
	}
	now := nowUTC()
	exp := now.Add(leaseDuration)
	j.LeaseExpiresAt = &exp
	j.UpdatedAt = now
	m.jobs[id] = j
	return nil
}

var _ Store = (*MemoryStore)(nil)
