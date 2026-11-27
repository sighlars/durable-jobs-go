package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"jobs/internal/metrics"
	"jobs/internal/store"
)

func newTestServer() http.Handler {
	st := store.NewMemoryStore()
	ready := func(context.Context) error { return nil }
	return NewServer(st, ready, Config{}).Handler()
}

func do(t *testing.T, h http.Handler, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestCreateJob_Valid(t *testing.T) {
	h := newTestServer()
	rec := do(t, h, http.MethodPost, "/jobs", `{"title":"  deploy the thing  ","payload":{"type":"echo"},"max_attempts":5}`)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201 (body: %s)", rec.Code, rec.Body.String())
	}

	var job store.Job
	if err := json.NewDecoder(rec.Body).Decode(&job); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if job.ID == "" {
		t.Error("id is empty")
	}
	if job.Status != store.StatusPending {
		t.Errorf("status = %q, want pending", job.Status)
	}
	if job.Title != "deploy the thing" {
		t.Errorf("title = %q, want trimmed %q", job.Title, "deploy the thing")
	}
	if job.MaxAttempts != 5 {
		t.Errorf("max_attempts = %d, want 5", job.MaxAttempts)
	}
	if job.CreatedAt.IsZero() {
		t.Error("created_at is zero")
	}
}

func TestCreateJob_Idempotency(t *testing.T) {
	h := newTestServer()

	req1 := httptest.NewRequest(http.MethodPost, "/jobs", strings.NewReader(`{"title":"once"}`))
	req1.Header.Set("Idempotency-Key", "abc-123")
	rec1 := httptest.NewRecorder()
	h.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusCreated {
		t.Fatalf("first status = %d, want 201", rec1.Code)
	}

	req2 := httptest.NewRequest(http.MethodPost, "/jobs", strings.NewReader(`{"title":"once"}`))
	req2.Header.Set("Idempotency-Key", "abc-123")
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("replay status = %d, want 200", rec2.Code)
	}

	var j1, j2 store.Job
	_ = json.NewDecoder(rec1.Body).Decode(&j1)
	_ = json.NewDecoder(rec2.Body).Decode(&j2)
	if j1.ID != j2.ID {
		t.Fatalf("replay ID = %s, want %s", j2.ID, j1.ID)
	}
}

func TestCreateJob_BadInput(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{"empty title", `{"title":""}`},
		{"whitespace only", `{"title":"   "}`},
		{"missing title", `{}`},
		{"unknown field", `{"title":"x","bogus":1}`},
		{"malformed json", `{"title":`},
		{"non-object payload", `{"title":"x","payload":[1,2]}`},
		{"too many attempts", `{"title":"x","max_attempts":99}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newTestServer()
			rec := do(t, h, http.MethodPost, "/jobs", tc.body)
			if rec.Code != http.StatusBadRequest {
				t.Errorf("status = %d, want 400 (body: %s)", rec.Code, rec.Body.String())
			}
		})
	}
}

func TestCreateJob_BodyTooLarge(t *testing.T) {
	h := newTestServer()
	big := strings.Repeat("a", (1<<20)+100) // > 1 MiB limit
	rec := do(t, h, http.MethodPost, "/jobs", `{"title":"`+big+`"}`)
	if rec.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want 400", rec.Code)
	}
}

func TestCRUDAndStatusFilter(t *testing.T) {
	h := newTestServer()

	rec := do(t, h, http.MethodPost, "/jobs", `{"title":"job-1"}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create status = %d", rec.Code)
	}
	var created store.Job
	_ = json.NewDecoder(rec.Body).Decode(&created)

	// Get
	rec = do(t, h, http.MethodGet, "/jobs/"+created.ID, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("get status = %d, want 200", rec.Code)
	}

	// Patch status -> done
	rec = do(t, h, http.MethodPatch, "/jobs/"+created.ID, `{"status":"done"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("patch status = %d, want 200", rec.Code)
	}

	// List filtered by status=done
	rec = do(t, h, http.MethodGet, "/jobs?status=done", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("list status = %d, want 200", rec.Code)
	}
	var list []store.Job
	_ = json.NewDecoder(rec.Body).Decode(&list)
	if len(list) != 1 || list[0].ID != created.ID {
		t.Fatalf("unexpected filtered list: %+v", list)
	}

	// Delete
	rec = do(t, h, http.MethodDelete, "/jobs/"+created.ID, "")
	if rec.Code != http.StatusNoContent {
		t.Fatalf("delete status = %d, want 204", rec.Code)
	}

	// Get after delete -> 404
	rec = do(t, h, http.MethodGet, "/jobs/"+created.ID, "")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("get deleted status = %d, want 404", rec.Code)
	}
}

func TestAuthAndProbes(t *testing.T) {
	st := store.NewMemoryStore()
	h := NewServer(st, func(context.Context) error { return nil }, Config{AuthToken: "secret-token"}).Handler()

	// Probes stay open without auth.
	if rec := do(t, h, http.MethodGet, "/healthz", ""); rec.Code != http.StatusOK {
		t.Fatalf("/healthz = %d, want 200", rec.Code)
	}
	if rec := do(t, h, http.MethodGet, "/metrics", ""); rec.Code != http.StatusOK {
		t.Fatalf("/metrics = %d, want 200", rec.Code)
	}

	// /jobs requires Bearer token.
	if rec := do(t, h, http.MethodGet, "/jobs", ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthed /jobs = %d, want 401", rec.Code)
	}

	req := httptest.NewRequest(http.MethodGet, "/jobs", nil)
	req.Header.Set("Authorization", "Bearer secret-token")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("authed /jobs = %d, want 200", rec.Code)
	}
}

func TestReadyz_DegradedReturns503(t *testing.T) {
	st := store.NewMemoryStore()
	h := NewServer(st, func(context.Context) error { return errors.New("db down") }, Config{}).Handler()

	rec := do(t, h, http.MethodGet, "/readyz", "")
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("/readyz = %d, want 503", rec.Code)
	}
}

func TestLoadShedding_Returns429(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	slowStore := &blockingStore{
		MemoryStore: store.NewMemoryStore(),
		onList: func() {
			close(entered)
			<-release
		},
	}

	m := metrics.New()
	h := NewServer(slowStore, func(context.Context) error { return nil }, Config{
		MaxInFlight: 1,
		Metrics:     m,
	}).Handler()

	done1 := make(chan int, 1)
	go func() {
		rec := do(t, h, http.MethodGet, "/jobs", "")
		done1 <- rec.Code
	}()

	<-entered
	rec2 := do(t, h, http.MethodGet, "/jobs", "")
	if rec2.Code != http.StatusTooManyRequests {
		t.Fatalf("saturated status = %d, want 429", rec2.Code)
	}
	if m.HTTPLoadShedTotal.Load() != 1 {
		t.Fatalf("HTTPLoadShedTotal = %d, want 1", m.HTTPLoadShedTotal.Load())
	}

	close(release)
	if code := <-done1; code != http.StatusOK {
		t.Fatalf("first request status = %d, want 200", code)
	}
	// Give defer a moment to clear in-flight gauge if needed; just verify no panic.
	_ = time.Millisecond
}

type blockingStore struct {
	*store.MemoryStore
	onList func()
}

func (b *blockingStore) ListJobs(ctx context.Context, status string, limit int) ([]store.Job, error) {
	b.onList()
	return b.MemoryStore.ListJobs(ctx, status, limit)
}
