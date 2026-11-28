// Package metrics declares every Prometheus metric exposed by GoFlow.
// Metrics are registered on the default registry, which also provides the
// standard Go runtime and process collectors.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

const namespace = "goflow"

var (
	// HTTPRequests counts HTTP requests by method, route pattern and status code.
	HTTPRequests = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace, Name: "http_requests_total",
		Help: "Total HTTP requests handled by the API.",
	}, []string{"method", "route", "status"})

	// HTTPDuration observes HTTP request latency.
	HTTPDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: namespace, Name: "http_request_duration_seconds",
		Help:    "HTTP request latency in seconds.",
		Buckets: prometheus.DefBuckets,
	}, []string{"method", "route"})

	// JobsCreated counts jobs accepted by the API.
	JobsCreated = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace, Name: "jobs_created_total",
		Help: "Total jobs accepted by the API.",
	}, []string{"type"})

	// JobsProcessed counts job executions by outcome: succeeded, retried or failed.
	JobsProcessed = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace, Name: "jobs_processed_total",
		Help: "Total job executions by outcome (succeeded, retried, failed).",
	}, []string{"type", "outcome"})

	// JobDuration observes how long job handlers run.
	JobDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: namespace, Name: "job_duration_seconds",
		Help:    "Job handler execution time in seconds.",
		Buckets: []float64{0.01, 0.05, 0.1, 0.5, 1, 2.5, 5, 10, 30},
	}, []string{"type"})

	// JobsInFlight is the number of jobs currently executing in this process.
	JobsInFlight = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: namespace, Name: "jobs_in_flight",
		Help: "Jobs currently executing in this worker.",
	})
)
