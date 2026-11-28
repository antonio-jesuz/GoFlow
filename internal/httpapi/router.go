// Package httpapi exposes GoFlow's REST API using the Chi router.
package httpapi

import (
	"context"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/antonio-jesuz/goflow/internal/domain"
	"github.com/antonio-jesuz/goflow/internal/metrics"
	"github.com/antonio-jesuz/goflow/internal/service"
)

// JobService is the subset of service.Service the HTTP layer needs.
type JobService interface {
	Create(ctx context.Context, in service.CreateInput) (*domain.Job, bool, error)
	Get(ctx context.Context, id uuid.UUID) (*domain.Job, error)
	List(ctx context.Context, f domain.ListFilter) ([]domain.Job, error)
}

// Deps are the router's dependencies.
type Deps struct {
	Jobs  JobService
	Ready func(ctx context.Context) error // readiness probe (DB, Redis, RabbitMQ)
	Log   *slog.Logger
}

// NewRouter builds the HTTP handler tree.
//
//	GET  /healthz           liveness
//	GET  /readyz            readiness (checks dependencies)
//	GET  /metrics           Prometheus metrics
//	POST /api/v1/jobs       create a job
//	GET  /api/v1/jobs       list jobs
//	GET  /api/v1/jobs/{id}  get a job
func NewRouter(d Deps) http.Handler {
	h := &handler{jobs: d.Jobs, ready: d.Ready, log: d.Log}

	r := chi.NewRouter()
	r.Use(
		middleware.RequestID,
		middleware.RealIP,
		requestLogger(d.Log),
		metricsMiddleware,
		middleware.Recoverer,
		middleware.Timeout(15*time.Second),
	)

	r.Get("/healthz", h.healthz)
	r.Get("/readyz", h.readyz)
	r.Handle("/metrics", promhttp.Handler())

	r.Route("/api/v1", func(r chi.Router) {
		r.Post("/jobs", h.createJob)
		r.Get("/jobs", h.listJobs)
		r.Get("/jobs/{id}", h.getJob)
	})
	return r
}

// requestLogger logs one structured line per request.
func requestLogger(log *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
			start := time.Now()
			next.ServeHTTP(ww, r)
			log.Info("http request",
				"method", r.Method, "path", r.URL.Path, "status", ww.Status(),
				"bytes", ww.BytesWritten(), "duration_ms", time.Since(start).Milliseconds(),
				"request_id", middleware.GetReqID(r.Context()))
		})
	}
}

// metricsMiddleware records request count and latency using the matched route
// pattern (not the raw path) to keep Prometheus label cardinality bounded.
func metricsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
		start := time.Now()
		next.ServeHTTP(ww, r)

		route := "unmatched"
		if rc := chi.RouteContext(r.Context()); rc != nil && rc.RoutePattern() != "" {
			route = rc.RoutePattern()
		}
		status := ww.Status()
		if status == 0 {
			status = http.StatusOK
		}
		metrics.HTTPRequests.WithLabelValues(r.Method, route, strconv.Itoa(status)).Inc()
		metrics.HTTPDuration.WithLabelValues(r.Method, route).Observe(time.Since(start).Seconds())
	})
}
