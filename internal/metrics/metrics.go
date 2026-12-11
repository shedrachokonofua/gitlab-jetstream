package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
)

// Metrics holds all Prometheus collectors documented in DESIGN.md Section 7.4.
type Metrics struct {
	Registry *prometheus.Registry

	EventsPublishedTotal    *prometheus.CounterVec
	EventsDroppedTotal      *prometheus.CounterVec
	PublishErrorsTotal      *prometheus.CounterVec
	PGConnected             prometheus.Gauge
	NATSConnected           prometheus.Gauge
	PGWALLagBytes           prometheus.Gauge
	PGFlushedLSN            prometheus.Gauge
	PGReconnectsTotal       prometheus.Counter
	PGSlotResetsTotal       prometheus.Counter
	SchemaMismatchTotal     *prometheus.CounterVec
	LastEventTimestampSecs  prometheus.Gauge
	CacheEntities           *prometheus.GaugeVec
}

// New creates and registers all gitlab-stream metrics on a dedicated Prometheus registry.
func New() *Metrics {
	reg := prometheus.NewRegistry()

	m := &Metrics{
		Registry: reg,
		EventsPublishedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gitlab_stream_events_published_total",
			Help: "Total CloudEvents published to the configured sink.",
		}, []string{"source", "domain", "verb"}),

		EventsDroppedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gitlab_stream_events_dropped_total",
			Help: "Total candidate mutations or notifications dropped before publishing.",
		}, []string{"table", "reason"}),

		PublishErrorsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gitlab_stream_publish_errors_total",
			Help: "Total errors encountered while publishing events.",
		}, []string{"source"}),

		PGConnected: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "gitlab_stream_pg_connected",
			Help: "Whether the PostgreSQL logical replication stream is currently connected (0 or 1).",
		}),

		NATSConnected: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "gitlab_stream_nats_connected",
			Help: "Whether the NATS JetStream sink is currently connected (0 or 1).",
		}),

		PGWALLagBytes: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "gitlab_stream_pg_wal_lag_bytes",
			Help: "Difference in bytes between server WAL end LSN and last flushed LSN.",
		}),

		PGFlushedLSN: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "gitlab_stream_pg_flushed_lsn",
			Help: "Numeric value of the last PostgreSQL WAL LSN confirmed flushed after PubAck.",
		}),

		PGReconnectsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "gitlab_stream_pg_reconnects_total",
			Help: "Total PostgreSQL logical replication reconnect attempts.",
		}),

		PGSlotResetsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "gitlab_stream_pg_slot_resets_total",
			Help: "Total PostgreSQL replication slot resets after slot invalidation.",
		}),

		SchemaMismatchTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gitlab_stream_schema_mismatch_total",
			Help: "Columns expected by gitlab-stream that were missing or mismatched at startup.",
		}, []string{"table", "column"}),

		LastEventTimestampSecs: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "gitlab_stream_last_event_timestamp_seconds",
			Help: "Unix timestamp in seconds of the most recently published event.",
		}),

		CacheEntities: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "gitlab_stream_cache_entities",
			Help: "Current number of cached entities per kind.",
		}, []string{"kind"}),
	}

	reg.MustRegister(
		m.EventsPublishedTotal,
		m.EventsDroppedTotal,
		m.PublishErrorsTotal,
		m.PGConnected,
		m.NATSConnected,
		m.PGWALLagBytes,
		m.PGFlushedLSN,
		m.PGReconnectsTotal,
		m.PGSlotResetsTotal,
		m.SchemaMismatchTotal,
		m.LastEventTimestampSecs,
		m.CacheEntities,
	)

	return m
}
