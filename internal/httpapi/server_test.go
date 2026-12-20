package httpapi

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/shedrachokonofua/gitlab-jetstream/internal/metrics"
)

func TestHealthReadyAndMetricsEndpoints(t *testing.T) {
	pgReady := false
	natsReady := true
	m := metrics.New()
	m.PGConnected.Set(0)
	m.NATSConnected.Set(1)

	mux := NewMux(Options{
		Metrics:   m,
		PGReady:   func() bool { return pgReady },
		NATSReady: func() bool { return natsReady },
	})

	// /healthz always 200
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/healthz expected 200, got %d", rec.Code)
	}

	// /readyz -> 503 while PG is not ready
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("/readyz expected 503 when PG down, got %d", rec.Code)
	}

	// /readyz -> 200 when both PG & NATS are ready
	pgReady = true
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/readyz expected 200 when both ready, got %d", rec.Code)
	}

	// /metrics exposes Prometheus metrics
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/metrics expected 200, got %d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "gitlab_stream_nats_connected 1") {
		t.Errorf("expected gitlab_stream_nats_connected metric in /metrics output")
	}
}
