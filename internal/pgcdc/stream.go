package pgcdc

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/shedrachokonofua/gitlab-jetstream/internal/config"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/metrics"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/sink"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/telemetry"
)

// Consumer streams PostgreSQL logical replication WAL via pgoutput, buffers transactions,
// publishes CloudEvents awaiting PubAck, and advances flushedLSN only after durable ack.
type Consumer struct {
	cfg           config.PostgresConfig
	emitCfg       config.EmitConfig
	handler       TxHandler
	slotResetter  SlotResetEventBuilder
	cacheRefresh  CacheRefresher
	sink          sink.Sink
	metrics           *metrics.Metrics
	logger            *slog.Logger
	connected         atomic.Bool
	cacheBootstrapped atomic.Bool
	flushedLSNVal     atomic.Uint64
}

// NewConsumer constructs a PostgreSQL CDC Consumer.
func NewConsumer(
	cfg config.PostgresConfig,
	emitCfg config.EmitConfig,
	handler TxHandler,
	slotResetter SlotResetEventBuilder,
	cacheRefresh CacheRefresher,
	outSink sink.Sink,
	m *metrics.Metrics,
	logger *slog.Logger,
) *Consumer {
	return &Consumer{
		cfg:          cfg,
		emitCfg:      emitCfg,
		handler:      handler,
		slotResetter: slotResetter,
		cacheRefresh: cacheRefresh,
		sink:         outSink,
		metrics:      m,
		logger:       logger,
	}
}

// Ready reports whether the PG replication stream is currently connected.
func (c *Consumer) Ready() bool {
	return c.connected.Load()
}

// MarkBootstrapped marks the initial cache bootstrap as already completed by the caller,
// so Consumer will skip an extra Refresh on initial connect.
func (c *Consumer) MarkBootstrapped() {
	c.cacheBootstrapped.Store(true)
}

// CacheBootstrapped reports whether initial cache bootstrap has completed.
func (c *Consumer) CacheBootstrapped() bool {
	return c.cacheBootstrapped.Load()
}

// FlushedLSN returns the last LSN confirmed flushed after PubAck.
func (c *Consumer) FlushedLSN() pglogrepl.LSN {
	return pglogrepl.LSN(c.flushedLSNVal.Load())
}

// Run runs the replication loop with exponential backoff reconnect until ctx is canceled.
func (c *Consumer) Run(ctx context.Context) error {
	minBackoff := c.cfg.ReconnectMinBackoff.Duration
	if minBackoff <= 0 {
		minBackoff = time.Second
	}
	maxBackoff := c.cfg.ReconnectMaxBackoff.Duration
	if maxBackoff < minBackoff {
		maxBackoff = 30 * time.Second
	}
	backoff := minBackoff

	attempt := 0
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if attempt > 0 {
			if c.metrics != nil {
				c.metrics.PGReconnectsTotal.Inc()
			}
			c.logger.Info("reconnecting to PostgreSQL logical replication", "attempt", attempt, "backoff", backoff)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(backoff):
			}
			backoff = nextReconnectBackoff(backoff, maxBackoff)
		}
		attempt++

		connectedFor, err := c.runOnce(ctx)
		c.setConnected(false)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			c.logger.Error("PostgreSQL replication session ended", "err", err, "connected_for", connectedFor)
		}
		// Reset exponential backoff once a session stayed healthy for at least minBackoff,
		// so sporadic disconnects over long uptimes do not pin reconnects at maxBackoff forever.
		if connectedFor >= minBackoff {
			backoff = minBackoff
		}
	}
}

func nextReconnectBackoff(current, maxBackoff time.Duration) time.Duration {
	next := current * 2
	if next <= 0 || next > maxBackoff {
		return maxBackoff
	}
	return next
}

func (c *Consumer) setConnected(v bool) {
	c.connected.Store(v)
	if c.metrics != nil {
		if v {
			c.metrics.PGConnected.Set(1)
		} else {
			c.metrics.PGConnected.Set(0)
		}
	}
}

func (c *Consumer) runOnce(ctx context.Context) (connectedFor time.Duration, err error) {
	var connectedAt time.Time
	defer func() {
		if !connectedAt.IsZero() {
			connectedFor = time.Since(connectedAt)
		}
	}()

	// 1. Dial replication connection (`replication=database`).
	replDSN, err := withReplicationParam(c.cfg.DSN)
	if err != nil {
		return 0, fmt.Errorf("build replication DSN: %w", err)
	}
	conn, err := pgconn.Connect(ctx, replDSN)
	if err != nil {
		return 0, fmt.Errorf("connect PG replication: %w", err)
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = conn.Close(closeCtx)
	}()

	sysIdent, err := pglogrepl.IdentifySystem(ctx, conn)
	if err != nil {
		return 0, fmt.Errorf("IDENTIFY_SYSTEM: %w", err)
	}
	c.logger.Info("connected to PostgreSQL replication",
		"system_id", sysIdent.SystemID,
		"timeline", sysIdent.Timeline,
		"xlog_pos", sysIdent.XLogPos.String(),
		"dbname", sysIdent.DBName,
	)

	// 2. Run startup schema verification now that PostgreSQL is reachable.
	if err := c.checkSchemaOnConnect(ctx); err != nil {
		c.logger.Warn("startup schema check returned error", "err", err)
	}

	// 3. Ensure slot exists or recover from slot invalidation.
	startLSN, err := c.ensureSlot(ctx, conn, sysIdent.XLogPos)
	if err != nil {
		return 0, err
	}

	// 4. Ensure initial metadata/transition cache bootstrap succeeded before streaming WAL.
	// If startup bootstrap failed because PostgreSQL was still coming up (e.g. VM/pod boot race),
	// retry here now that PG is reachable instead of streaming with an empty cold cache.
	if err := c.ensureCacheBootstrapped(ctx); err != nil {
		return 0, fmt.Errorf("deferred cache bootstrap: %w", err)
	}

	// 5. Start logical replication via pgoutput.
	pluginArgs := []string{
		"proto_version '1'",
		fmt.Sprintf("publication_names '%s'", c.cfg.Publication),
	}
	err = pglogrepl.StartReplication(ctx, conn, c.cfg.SlotName, startLSN, pglogrepl.StartReplicationOptions{
		PluginArgs: pluginArgs,
	})
	if err != nil {
		if isSlotInvalidatedError(err) {
			newLSN, resetErr := c.handleSlotReset(ctx, conn, err.Error())
			if resetErr != nil {
				return 0, fmt.Errorf("handle slot reset after StartReplication: %w", resetErr)
			}
			startLSN = newLSN
			// Retry StartReplication from the newly created slot's consistent point.
			if err = pglogrepl.StartReplication(ctx, conn, c.cfg.SlotName, startLSN, pglogrepl.StartReplicationOptions{
				PluginArgs: pluginArgs,
			}); err != nil {
				return 0, fmt.Errorf("StartReplication after slot reset: %w", err)
			}
		} else {
			return 0, fmt.Errorf("StartReplication: %w", err)
		}
	}

	connectedAt = time.Now()
	c.setConnected(true)
	c.logger.Info("logical replication started",
		"slot", c.cfg.SlotName,
		"publication", c.cfg.Publication,
		"start_lsn", startLSN.String(),
	)

	flushedLSN := startLSN
	if prev := pglogrepl.LSN(c.flushedLSNVal.Load()); prev > flushedLSN {
		flushedLSN = prev
	}
	serverWALEnd := sysIdent.XLogPos
	c.recordLSN(flushedLSN, serverWALEnd)

	relations := make(map[uint32]*pglogrepl.RelationMessage)
	var currentTx *Transaction

	statusInterval := c.cfg.StatusInterval.Duration
	if statusInterval <= 0 {
		statusInterval = 10 * time.Second
	}
	nextStatusDeadline := time.Now().Add(statusInterval)

	for {
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}

		if time.Now().After(nextStatusDeadline) {
			if err := c.sendStandbyStatus(ctx, conn, flushedLSN); err != nil {
				return 0, fmt.Errorf("send periodic StandbyStatusUpdate: %w", err)
			}
			nextStatusDeadline = time.Now().Add(statusInterval)
		}

		recvCtx, cancel := context.WithDeadline(ctx, nextStatusDeadline)
		rawMsg, err := conn.ReceiveMessage(recvCtx)
		cancel()
		if err != nil {
			if pgconn.Timeout(err) || errors.Is(err, context.DeadlineExceeded) {
				continue
			}
			if ctx.Err() != nil {
				return 0, ctx.Err()
			}
			return 0, fmt.Errorf("ReceiveMessage: %w", err)
		}

		if errMsg, ok := rawMsg.(*pgproto3.ErrorResponse); ok {
			return 0, fmt.Errorf("PG error response: %s (%s)", errMsg.Message, errMsg.Code)
		}

		copyData, ok := rawMsg.(*pgproto3.CopyData)
		if !ok || len(copyData.Data) == 0 {
			continue
		}

		switch copyData.Data[0] {
		case pglogrepl.PrimaryKeepaliveMessageByteID:
			pkm, err := pglogrepl.ParsePrimaryKeepaliveMessage(copyData.Data[1:])
			if err != nil {
				return 0, fmt.Errorf("parse PrimaryKeepaliveMessage: %w", err)
			}
			if pkm.ServerWALEnd > serverWALEnd {
				serverWALEnd = pkm.ServerWALEnd
			}
			// Only advance flushedLSN on idle keepalive if we are NOT inside an uncommitted tx.
			// Never acknowledge beyond un-acked buffered transaction data.
			if currentTx == nil && pkm.ServerWALEnd > flushedLSN {
				flushedLSN = pkm.ServerWALEnd
				c.recordLSN(flushedLSN, serverWALEnd)
			} else {
				c.recordLag(flushedLSN, serverWALEnd)
			}
			if pkm.ReplyRequested {
				if err := c.sendStandbyStatus(ctx, conn, flushedLSN); err != nil {
					return 0, fmt.Errorf("send reply StandbyStatusUpdate: %w", err)
				}
				nextStatusDeadline = time.Now().Add(statusInterval)
			}

		case pglogrepl.XLogDataByteID:
			xld, err := pglogrepl.ParseXLogData(copyData.Data[1:])
			if err != nil {
				return 0, fmt.Errorf("parse XLogData: %w", err)
			}
			if xld.ServerWALEnd > serverWALEnd {
				serverWALEnd = xld.ServerWALEnd
			}

			logicalMsg, err := pglogrepl.Parse(xld.WALData)
			if err != nil {
				return 0, fmt.Errorf("parse pgoutput message: %w", err)
			}

			switch msg := logicalMsg.(type) {
			case *pglogrepl.RelationMessage:
				relations[msg.RelationID] = msg

			case *pglogrepl.BeginMessage:
				currentTx = &Transaction{
					Xid:        msg.Xid,
					FinalLSN:   msg.FinalLSN,
					CommitTime: msg.CommitTime.UTC(),
				}

			case *pglogrepl.InsertMessage:
				if currentTx == nil {
					continue
				}
				if err := c.appendTuple(currentTx, relations, msg.RelationID, OpInsert, msg.Tuple); err != nil {
					return 0, err
				}

			case *pglogrepl.UpdateMessage:
				if currentTx == nil {
					continue
				}
				if err := c.appendTuple(currentTx, relations, msg.RelationID, OpUpdate, msg.NewTuple); err != nil {
					return 0, err
				}

			case *pglogrepl.DeleteMessage:
				if currentTx == nil {
					continue
				}
				if err := c.appendTuple(currentTx, relations, msg.RelationID, OpDelete, msg.OldTuple); err != nil {
					return 0, err
				}

			case *pglogrepl.CommitMessage:
				if currentTx != nil {
					if msg.TransactionEndLSN > currentTx.FinalLSN {
						currentTx.FinalLSN = msg.TransactionEndLSN
					}
					if !msg.CommitTime.IsZero() {
						currentTx.CommitTime = msg.CommitTime.UTC()
					}

					// Normalize and publish all events in this transaction BEFORE advancing flushedLSN.
					events := c.handler.NormalizeTx(*currentTx)
					if len(events) > 0 {
						txCtx, txSpan := telemetry.Tracer("gitlab-stream.pgcdc").Start(
							ctx,
							"pgcdc.commit",
							trace.WithSpanKind(trace.SpanKindConsumer),
							trace.WithAttributes(
								attribute.Int64("pgcdc.xid", int64(currentTx.Xid)),
								attribute.Int("pgcdc.event_count", len(events)),
							),
						)
						for _, ev := range events {
							if err := c.sink.Publish(txCtx, ev); err != nil {
								txSpan.RecordError(err)
								txSpan.SetStatus(codes.Error, err.Error())
								txSpan.End()
								// Do NOT advance flushedLSN; return error so PG replays the transaction on reconnect.
								return 0, fmt.Errorf("publish tx %d event %s: %w", currentTx.Xid, ev.ID, err)
							}
						}
						txSpan.End()
					}
					currentTx = nil
				}

				if msg.TransactionEndLSN > flushedLSN {
					flushedLSN = msg.TransactionEndLSN
				}
				c.recordLSN(flushedLSN, serverWALEnd)
				if err := c.sendStandbyStatus(ctx, conn, flushedLSN); err != nil {
					return 0, fmt.Errorf("send commit StandbyStatusUpdate: %w", err)
				}
				nextStatusDeadline = time.Now().Add(statusInterval)

			case *pglogrepl.TruncateMessage, *pglogrepl.TypeMessage, *pglogrepl.OriginMessage:
				// Safely ignored.
			}
		}
	}
}

func (c *Consumer) appendTuple(
	tx *Transaction,
	relations map[uint32]*pglogrepl.RelationMessage,
	relID uint32,
	op Op,
	tuple *pglogrepl.TupleData,
) error {
	if tuple == nil {
		return nil
	}
	rel, ok := relations[relID]
	if !ok {
		return fmt.Errorf("unknown relation OID %d", relID)
	}
	if c.cfg.MaxTxEvents > 0 && len(tx.Changes) >= c.cfg.MaxTxEvents {
		return fmt.Errorf("transaction %d exceeded max_tx_events (%d)", tx.Xid, c.cfg.MaxTxEvents)
	}

	cols := make(map[string]*string, len(tuple.Columns))
	for i, col := range tuple.Columns {
		if i >= len(rel.Columns) {
			break
		}
		colName := rel.Columns[i].Name
		switch col.DataType {
		case 'n': // SQL NULL
			cols[colName] = nil
		case 'u': // Unchanged TOAST value — omit so normalizer treats as unchanged
			continue
		case 't': // Text value
			val := string(col.Data)
			cols[colName] = &val
		}
	}

	tx.Changes = append(tx.Changes, RowChange{
		Table:   rel.RelationName,
		Op:      op,
		Columns: cols,
	})
	return nil
}

func (c *Consumer) ensureSlot(ctx context.Context, conn *pgconn.PgConn, currentWAL pglogrepl.LSN) (pglogrepl.LSN, error) {
	// Inspect slot status via regular SQL connection first so we detect invalidation cleanly.
	sqlConn, err := pgx.Connect(ctx, c.cfg.DSN)
	if err == nil {
		defer func() { _ = sqlConn.Close(ctx) }()
		var confirmedFlush, walStatus string
		err = sqlConn.QueryRow(ctx,
			`SELECT COALESCE(confirmed_flush_lsn::text, ''), COALESCE(wal_status, '') FROM pg_replication_slots WHERE slot_name = $1`,
			c.cfg.SlotName,
		).Scan(&confirmedFlush, &walStatus)
		if err == nil {
			if strings.EqualFold(walStatus, "lost") {
				return c.handleSlotReset(ctx, conn, "wal_status=lost")
			}
			if confirmedFlush != "" {
				if parsed, parseErr := pglogrepl.ParseLSN(confirmedFlush); parseErr == nil {
					return parsed, nil
				}
			}
			return 0, nil
		}
	}

	// Slot does not exist yet: create it via replication protocol.
	res, err := pglogrepl.CreateReplicationSlot(ctx, conn, c.cfg.SlotName, "pgoutput", pglogrepl.CreateReplicationSlotOptions{
		Temporary: false,
	})
	if err != nil {
		if strings.Contains(err.Error(), "already exists") || strings.Contains(err.Error(), "42710") {
			return 0, nil
		}
		return 0, fmt.Errorf("CreateReplicationSlot %q: %w", c.cfg.SlotName, err)
	}
	c.logger.Info("created PostgreSQL logical replication slot",
		"slot", c.cfg.SlotName,
		"consistent_point", res.ConsistentPoint,
	)
	if parsed, parseErr := pglogrepl.ParseLSN(res.ConsistentPoint); parseErr == nil {
		return parsed, nil
	}
	return currentWAL, nil
}

func (c *Consumer) handleSlotReset(ctx context.Context, conn *pgconn.PgConn, reason string) (pglogrepl.LSN, error) {
	c.logger.Warn("PostgreSQL replication slot invalidated; recreating slot and refreshing cache",
		"slot", c.cfg.SlotName,
		"reason", reason,
	)

	if err := pglogrepl.DropReplicationSlot(ctx, conn, c.cfg.SlotName, pglogrepl.DropReplicationSlotOptions{Wait: true}); err != nil {
		if !strings.Contains(err.Error(), "does not exist") {
			return 0, fmt.Errorf("drop invalidated slot %q: %w", c.cfg.SlotName, err)
		}
	}

	res, err := pglogrepl.CreateReplicationSlot(ctx, conn, c.cfg.SlotName, "pgoutput", pglogrepl.CreateReplicationSlotOptions{
		Temporary: false,
	})
	if err != nil {
		return 0, fmt.Errorf("recreate slot %q: %w", c.cfg.SlotName, err)
	}

	var newLSN pglogrepl.LSN
	if parsed, parseErr := pglogrepl.ParseLSN(res.ConsistentPoint); parseErr == nil {
		newLSN = parsed
	}
	// Reset cached flushedLSN immediately so no stale pre-reset LSN survives into the new slot session.
	c.flushedLSNVal.Store(uint64(newLSN))
	if c.metrics != nil {
		c.metrics.PGFlushedLSN.Set(float64(newLSN))
	}

	if c.cacheRefresh != nil {
		if err := c.cacheRefresh.Refresh(ctx); err != nil {
			c.cacheBootstrapped.Store(false)
			c.logger.Warn("cache refresh after slot reset failed", "err", err)
		} else {
			c.cacheBootstrapped.Store(true)
		}
	}

	if c.metrics != nil {
		c.metrics.PGSlotResetsTotal.Inc()
	}
	if c.slotResetter != nil && c.sink != nil {
		ev := c.slotResetter.BuildSlotResetEvent(c.cfg.SlotName, reason, time.Now().UTC())
		if err := c.sink.Publish(ctx, ev); err != nil {
			c.logger.Warn("failed to publish slot_reset event", "err", err)
		}
	}
	return newLSN, nil
}

func (c *Consumer) ensureCacheBootstrapped(ctx context.Context) error {
	if c.cacheRefresh == nil || c.cacheBootstrapped.Load() {
		return nil
	}
	if err := c.cacheRefresh.Refresh(ctx); err != nil {
		return err
	}
	c.cacheBootstrapped.Store(true)
	return nil
}

func (c *Consumer) checkSchemaOnConnect(ctx context.Context) error {
	sqlConn, err := pgx.Connect(ctx, c.cfg.DSN)
	if err != nil {
		return err
	}
	defer func() { _ = sqlConn.Close(ctx) }()
	_, err = VerifySchema(ctx, sqlConn, c.emitCfg.JobsIncluded(), c.metrics, c.logger)
	return err
}

func (c *Consumer) sendStandbyStatus(ctx context.Context, conn *pgconn.PgConn, flushedLSN pglogrepl.LSN) error {
	return pglogrepl.SendStandbyStatusUpdate(ctx, conn, pglogrepl.StandbyStatusUpdate{
		WALWritePosition: flushedLSN,
		WALFlushPosition: flushedLSN,
		WALApplyPosition: flushedLSN,
		ClientTime:       time.Now(),
	})
}

func (c *Consumer) recordLSN(flushed, serverEnd pglogrepl.LSN) {
	c.flushedLSNVal.Store(uint64(flushed))
	if c.metrics != nil {
		c.metrics.PGFlushedLSN.Set(float64(flushed))
	}
	c.recordLag(flushed, serverEnd)
}

func (c *Consumer) recordLag(flushed, serverEnd pglogrepl.LSN) {
	if c.metrics == nil {
		return
	}
	var lag uint64
	if serverEnd > flushed {
		lag = uint64(serverEnd - flushed)
	}
	c.metrics.PGWALLagBytes.Set(float64(lag))
}

func isSlotInvalidatedError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "no longer usable") ||
		strings.Contains(msg, "has been invalidated") ||
		strings.Contains(msg, "wal segment") && strings.Contains(msg, "removed")
}

func withReplicationParam(dsn string) (string, error) {
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		u, err := url.Parse(dsn)
		if err != nil {
			return "", err
		}
		q := u.Query()
		q.Set("replication", "database")
		u.RawQuery = q.Encode()
		return u.String(), nil
	}
	// Keyword/value DSN format.
	if strings.Contains(dsn, "replication=") {
		return dsn, nil
	}
	return strings.TrimSpace(dsn) + " replication=database", nil
}
