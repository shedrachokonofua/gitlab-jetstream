package pgcdc

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/shedrachokonofua/gitlab-jetstream/internal/config"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/metrics"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/sink"
)

// SchemaMismatch records an expected table/column missing in the connected PostgreSQL database.
type SchemaMismatch struct {
	Table    string
	Column   string
	Optional bool
}

// VerifyReport summarizes the outcome of `gitlab-stream verify`.
type VerifyReport struct {
	PGVersion          string
	WALLevel           string
	HasReplicationRole bool
	PublicationExists  bool
	SlotExists         bool
	SlotActive         bool
	SlotWALStatus      string
	SchemaMismatches   []SchemaMismatch
	NATSConnected      bool
	NATSStreamFound    bool
	NATSStreamRequired bool
}

// OK returns true if all required preflight checks passed.
func (r VerifyReport) OK(natsMode string) bool {
	if r.WALLevel != "logical" || !r.HasReplicationRole || !r.PublicationExists {
		return false
	}
	for _, mm := range r.SchemaMismatches {
		if !mm.Optional {
			return false
		}
	}
	if natsMode == "nats" && (!r.NATSConnected || (r.NATSStreamRequired && !r.NATSStreamFound)) {
		return false
	}
	return true
}

// VerifySchema checks information_schema.columns against TableSpecs(), logs mismatches,
// and increments gitlab_stream_schema_mismatch_total{table,column}.
func VerifySchema(ctx context.Context, conn *pgx.Conn, includeJobs bool, m *metrics.Metrics, logger *slog.Logger) ([]SchemaMismatch, error) {
	existing, err := loadTableColumns(ctx, conn)
	if err != nil {
		return nil, fmt.Errorf("query information_schema.columns: %w", err)
	}

	var mismatches []SchemaMismatch
	for _, spec := range filterSpecs(TableSpecs(), includeJobs) {
		cols, tableExists := existing[spec.Name]
		if !tableExists {
			mismatches = append(mismatches, SchemaMismatch{
				Table:    spec.Name,
				Column:   "*",
				Optional: spec.Optional,
			})
			if m != nil {
				m.SchemaMismatchTotal.WithLabelValues(spec.Name, "*").Inc()
			}
			if logger != nil {
				logger.Warn("schema drift: expected table missing",
					"table", spec.Name, "optional", spec.Optional)
			}
			continue
		}
		for _, col := range spec.Columns {
			if !cols[col] {
				mismatches = append(mismatches, SchemaMismatch{
					Table:    spec.Name,
					Column:   col,
					Optional: spec.Optional,
				})
				if m != nil {
					m.SchemaMismatchTotal.WithLabelValues(spec.Name, col).Inc()
				}
				if logger != nil {
					logger.Warn("schema drift: expected column missing",
						"table", spec.Name, "column", col, "optional", spec.Optional)
				}
			}
		}
	}
	return mismatches, nil
}

// VerifyPreflight runs all read-only preflight checks for `gitlab-stream verify`.
func VerifyPreflight(ctx context.Context, cfg config.Config, m *metrics.Metrics, logger *slog.Logger) (VerifyReport, error) {
	var rep VerifyReport

	conn, err := pgx.Connect(ctx, cfg.Postgres.DSN)
	if err != nil {
		return rep, fmt.Errorf("connect PostgreSQL: %w", err)
	}
	defer func() { _ = conn.Close(ctx) }()

	if err := conn.QueryRow(ctx, `SELECT version(), current_setting('wal_level')`).Scan(&rep.PGVersion, &rep.WALLevel); err != nil {
		return rep, fmt.Errorf("query PG settings: %w", err)
	}

	if err := conn.QueryRow(ctx, `SELECT rolreplication OR rolsuper FROM pg_roles WHERE rolname = current_user`).Scan(&rep.HasReplicationRole); err != nil {
		return rep, fmt.Errorf("query role replication privilege: %w", err)
	}

	if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = $1)`, cfg.Postgres.Publication).Scan(&rep.PublicationExists); err != nil {
		return rep, fmt.Errorf("check publication %q: %w", cfg.Postgres.Publication, err)
	}

	var active bool
	var walStatus string
	err = conn.QueryRow(ctx, `SELECT active, COALESCE(wal_status, '') FROM pg_replication_slots WHERE slot_name = $1`, cfg.Postgres.SlotName).Scan(&active, &walStatus)
	if err == nil {
		rep.SlotExists = true
		rep.SlotActive = active
		rep.SlotWALStatus = walStatus
	}

	mismatches, err := VerifySchema(ctx, conn, cfg.Emit.JobsIncluded(), m, logger)
	if err != nil {
		return rep, err
	}
	rep.SchemaMismatches = mismatches

	if cfg.NATS.Mode == "nats" {
		rep.NATSStreamRequired = !cfg.NATS.ManageStreamEnabled()
		nc, err := sink.ConnectNATS(cfg.NATS, logger, nil, nil)
		if err != nil {
			return rep, fmt.Errorf("verify NATS connection: %w", err)
		}
		defer nc.Close()

		rep.NATSConnected = nc.IsConnected()
		js, err := jetstream.New(nc)
		if err != nil {
			return rep, fmt.Errorf("initialize JetStream client: %w", err)
		}
		if _, err := js.Stream(ctx, cfg.NATS.StreamName); err == nil {
			rep.NATSStreamFound = true
		} else if !errors.Is(err, jetstream.ErrStreamNotFound) {
			return rep, fmt.Errorf("lookup JetStream stream %q: %w", cfg.NATS.StreamName, err)
		}
	}

	return rep, nil
}
