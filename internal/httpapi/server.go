package httpapi

import (
	"encoding/json"
	"net/http"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/shedrachokonofua/gitlab-jetstream/internal/metrics"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/telemetry"
)

// ReadinessCheck reports live readiness for a single subsystem.
type ReadinessCheck func() bool

// Options configures the gitlab-stream HTTP API mux.
type Options struct {
	Metrics         *metrics.Metrics
	RegistryHandler http.Handler
	PGReady         ReadinessCheck
	NATSReady       ReadinessCheck
}

// NewMux wires /healthz, /readyz, /metrics, and optionally /registry.
func NewMux(opts Options) *http.ServeMux {
	mux := http.NewServeMux()

	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
	})

	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		pgOK := opts.PGReady == nil || opts.PGReady()
		natsOK := opts.NATSReady == nil || opts.NATSReady()
		status := http.StatusOK
		label := "ready"
		if !pgOK || !natsOK {
			status = http.StatusServiceUnavailable
			label = "not_ready"
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status": label,
			"pg":     pgOK,
			"nats":   natsOK,
		})
	})

	if opts.Metrics != nil && opts.Metrics.Registry != nil {
		mux.Handle("/metrics", promhttp.HandlerFor(opts.Metrics.Registry, promhttp.HandlerOpts{}))
	} else {
		mux.Handle("/metrics", promhttp.Handler())
	}

	if opts.RegistryHandler != nil {
		mux.Handle("/registry", telemetry.WrapRegistryHandler(opts.RegistryHandler))
	}

	return mux
}
