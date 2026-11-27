package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"jobs/internal/metrics"
	"jobs/internal/store"
)

const (
	maxBodyBytes   = 1 << 20 // 1 MiB — one request must never eat the box's RAM
	maxTitleLen    = 500
	maxIdemKeyLen  = 128
	maxJobAttempts = 20
)

// allowedStatuses is the app-level mirror of the DB CHECK constraint.
var allowedStatuses = map[string]bool{
	store.StatusPending: true,
	store.StatusRunning: true,
	store.StatusDone:    true,
	store.StatusFailed:  true,
}

// Config configures optional API protections and observability.
type Config struct {
	AuthToken   string
	MaxInFlight int
	Metrics     *metrics.Metrics
}

// Server holds the dependencies handlers need. It knows only the Store
// interface — no SQL, no pgx, no Postgres.
type Server struct {
	store     store.Store
	ready     func(context.Context) error
	authToken string
	sem       chan struct{}
	metrics   *metrics.Metrics
}

func NewServer(st store.Store, ready func(context.Context) error, cfg Config) *Server {
	maxInFlight := cfg.MaxInFlight
	if maxInFlight <= 0 {
		maxInFlight = 64
	}
	m := cfg.Metrics
	if m == nil {
		m = metrics.New()
	}
	return &Server{
		store:     st,
		ready:     ready,
		authToken: cfg.AuthToken,
		sem:       make(chan struct{}, maxInFlight),
		metrics:   m,
	}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	// Probes and metrics bypass auth and load-shedding semaphore.
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("GET /readyz", s.handleReadyz)
	mux.HandleFunc("GET /metrics", s.handleMetrics)

	// Job routes are protected by auth (when configured) and bounded concurrency.
	mux.Handle("POST /jobs", s.protect(http.HandlerFunc(s.handleCreate)))
	mux.Handle("GET /jobs", s.protect(http.HandlerFunc(s.handleList)))
	mux.Handle("GET /jobs/{id}", s.protect(http.HandlerFunc(s.handleGet)))
	mux.Handle("PATCH /jobs/{id}", s.protect(http.HandlerFunc(s.handleUpdate)))
	mux.Handle("DELETE /jobs/{id}", s.protect(http.HandlerFunc(s.handleDelete)))

	return s.observe(mux)
}

// --- middleware ---

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func (s *Server) observe(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		s.metrics.HTTPRequestsTotal.Add(1)
		s.metrics.HTTPInFlight.Add(1)
		defer s.metrics.HTTPInFlight.Add(-1)

		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)

		if rec.status >= 500 {
			s.metrics.HTTPServerErrors.Add(1)
		}
		slog.Debug("http request",
			"method", r.Method,
			"path", r.URL.Path,
			"status", rec.status,
			"duration_ms", time.Since(start).Milliseconds(),
		)
	})
}

func (s *Server) protect(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.authToken != "" && !s.authorized(r) {
			writeError(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		select {
		case s.sem <- struct{}{}:
			defer func() { <-s.sem }()
		default:
			s.metrics.HTTPLoadShedTotal.Add(1)
			w.Header().Set("Retry-After", "1")
			writeError(w, http.StatusTooManyRequests, "server busy, retry shortly")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) authorized(r *http.Request) bool {
	hdr := r.Header.Get("Authorization")
	const prefix = "Bearer "
	if !strings.HasPrefix(hdr, prefix) {
		return false
	}
	token := strings.TrimPrefix(hdr, prefix)
	return subtle.ConstantTimeCompare([]byte(token), []byte(s.authToken)) == 1
}

// --- helpers ---

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

func writeStoreError(w http.ResponseWriter, op string, err error) {
	slog.Error(op, "err", err)
	if errors.Is(err, context.DeadlineExceeded) {
		writeError(w, http.StatusServiceUnavailable, "database timeout, retry shortly")
		return
	}
	writeError(w, http.StatusInternalServerError, "could not "+op)
}

func decode(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	return dec.Decode(dst)
}

// validateTitle trims and enforces length. Empty and whitespace-only are rejected.
func validateTitle(raw string) (string, bool) {
	t := strings.TrimSpace(raw)
	if t == "" || len(t) > maxTitleLen {
		return "", false
	}
	return t, true
}

// --- handlers ---

// Liveness: process is alive. Never touches dependencies.
func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// Readiness: can we serve traffic right now (DB reachable, schema applied)?
func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.ready(ctx); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "not ready"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (s *Server) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	s.metrics.WritePrometheus(w)
}

func (s *Server) handleCreate(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Title          string          `json:"title"`
		Payload        json.RawMessage `json:"payload"`
		IdempotencyKey string          `json:"idempotency_key"`
		MaxAttempts    int             `json:"max_attempts"`
	}
	if err := decode(w, r, &in); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	title, ok := validateTitle(in.Title)
	if !ok {
		writeError(w, http.StatusBadRequest, "title must be 1..500 non-whitespace characters")
		return
	}

	if len(in.Payload) > 0 {
		var obj map[string]any
		if err := json.Unmarshal(in.Payload, &obj); err != nil || obj == nil {
			writeError(w, http.StatusBadRequest, "payload must be a JSON object")
			return
		}
	}

	idem := strings.TrimSpace(in.IdempotencyKey)
	if idem == "" {
		idem = strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	}
	if len(idem) > maxIdemKeyLen {
		writeError(w, http.StatusBadRequest, "idempotency_key must be <= 128 characters")
		return
	}
	var idemPtr *string
	if idem != "" {
		idemPtr = &idem
	}

	if in.MaxAttempts < 0 || in.MaxAttempts > maxJobAttempts {
		writeError(w, http.StatusBadRequest, "max_attempts must be 1..20")
		return
	}

	job, created, err := s.store.CreateJob(r.Context(), store.CreateJobParams{
		Title:          title,
		Payload:        in.Payload,
		IdempotencyKey: idemPtr,
		MaxAttempts:    in.MaxAttempts,
	})
	if err != nil {
		writeStoreError(w, "create job", err)
		return
	}

	if created {
		s.metrics.JobsCreatedTotal.Add(1)
		writeJSON(w, http.StatusCreated, job)
		return
	}
	s.metrics.JobsIdempotentTotal.Add(1)
	writeJSON(w, http.StatusOK, job)
}

func (s *Server) handleList(w http.ResponseWriter, r *http.Request) {
	limit := 50
	if v := r.URL.Query().Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 && n <= 500 {
			limit = n
		} else {
			writeError(w, http.StatusBadRequest, "limit must be 1..500")
			return
		}
	}
	status := r.URL.Query().Get("status")
	if status != "" && !allowedStatuses[status] {
		writeError(w, http.StatusBadRequest, "status must be one of: pending, running, done, failed")
		return
	}
	jobs, err := s.store.ListJobs(r.Context(), status, limit)
	if err != nil {
		writeStoreError(w, "list jobs", err)
		return
	}
	writeJSON(w, http.StatusOK, jobs)
}

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := uuid.Parse(id); err != nil {
		writeError(w, http.StatusBadRequest, "id must be a UUID")
		return
	}
	job, err := s.store.GetJob(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "job not found")
		return
	}
	if err != nil {
		writeStoreError(w, "get job", err)
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func (s *Server) handleUpdate(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := uuid.Parse(id); err != nil {
		writeError(w, http.StatusBadRequest, "id must be a UUID")
		return
	}
	var in struct {
		Title  *string `json:"title"`
		Status *string `json:"status"`
	}
	if err := decode(w, r, &in); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if in.Title != nil {
		title, ok := validateTitle(*in.Title)
		if !ok {
			writeError(w, http.StatusBadRequest, "title must be 1..500 non-whitespace characters")
			return
		}
		in.Title = &title
	}
	if in.Status != nil && !allowedStatuses[*in.Status] {
		writeError(w, http.StatusBadRequest, "status must be one of: pending, running, done, failed")
		return
	}
	job, err := s.store.UpdateJob(r.Context(), id, in.Title, in.Status)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "job not found")
		return
	}
	if err != nil {
		writeStoreError(w, "update job", err)
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := uuid.Parse(id); err != nil {
		writeError(w, http.StatusBadRequest, "id must be a UUID")
		return
	}
	err := s.store.DeleteJob(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "job not found")
		return
	}
	if err != nil {
		writeStoreError(w, "delete job", err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
