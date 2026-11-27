package metrics

import (
	"fmt"
	"io"
	"sync/atomic"
)

// Metrics holds lock-free atomic counters for the API and worker pool.
type Metrics struct {
	HTTPRequestsTotal   atomic.Int64
	HTTPInFlight        atomic.Int64
	HTTPLoadShedTotal   atomic.Int64
	HTTPServerErrors    atomic.Int64
	JobsCreatedTotal    atomic.Int64
	JobsIdempotentTotal atomic.Int64
	JobsCompletedTotal  atomic.Int64
	JobsRetriedTotal    atomic.Int64
	JobsFailedTotal     atomic.Int64
	WorkersActive       atomic.Int64
}

func New() *Metrics {
	return &Metrics{}
}

// WritePrometheus writes metrics in Prometheus text exposition format.
func (m *Metrics) WritePrometheus(w io.Writer) {
	lines := []struct {
		name string
		help string
		kind string
		val  int64
	}{
		{"jobs_http_requests_total", "Total HTTP requests handled.", "counter", m.HTTPRequestsTotal.Load()},
		{"jobs_http_in_flight", "Current HTTP requests in flight.", "gauge", m.HTTPInFlight.Load()},
		{"jobs_http_load_shed_total", "HTTP requests rejected with 429 due to saturation.", "counter", m.HTTPLoadShedTotal.Load()},
		{"jobs_http_server_errors_total", "HTTP 5xx responses.", "counter", m.HTTPServerErrors.Load()},
		{"jobs_created_total", "Total new jobs created.", "counter", m.JobsCreatedTotal.Load()},
		{"jobs_idempotent_replays_total", "Total duplicate job submissions served idempotently.", "counter", m.JobsIdempotentTotal.Load()},
		{"jobs_completed_total", "Total jobs completed successfully.", "counter", m.JobsCompletedTotal.Load()},
		{"jobs_retried_total", "Total job execution attempts scheduled for retry.", "counter", m.JobsRetriedTotal.Load()},
		{"jobs_failed_total", "Total jobs that reached terminal failed state.", "counter", m.JobsFailedTotal.Load()},
		{"jobs_workers_active", "Number of workers currently executing a job.", "gauge", m.WorkersActive.Load()},
	}
	for _, l := range lines {
		fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n%s %d\n", l.name, l.help, l.name, l.kind, l.name, l.val)
	}
}
