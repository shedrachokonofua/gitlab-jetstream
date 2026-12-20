package sink

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/shedrachokonofua/gitlab-jetstream/internal/config"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/event"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/metrics"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/telemetry"
)

type jetStreamPublisher interface {
	PublishMsg(ctx context.Context, msg *nats.Msg, opts ...jetstream.PublishOpt) (*jetstream.PubAck, error)
}

// NATSSink publishes CloudEvents to NATS JetStream with PubAck gating and Nats-Msg-Id dedup.
type NATSSink struct {
	nc      *nats.Conn
	js      jetStreamPublisher
	cfg     config.NATSConfig
	metrics *metrics.Metrics
	logger  *slog.Logger
	ready   atomic.Bool
}

// ConnectNATS dials NATS using the provided configuration (shared by serve, verify, and tail).
func ConnectNATS(cfg config.NATSConfig, logger *slog.Logger, onConnected, onDisconnected func()) (*nats.Conn, error) {
	opts := []nats.Option{
		nats.Name("gitlab-jetstream"),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(2 * time.Second),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			if onDisconnected != nil {
				onDisconnected()
			}
			if logger != nil {
				logger.Warn("nats disconnected", "err", err)
			}
		}),
		nats.ReconnectHandler(func(nc *nats.Conn) {
			if onConnected != nil {
				onConnected()
			}
			if logger != nil {
				logger.Info("nats reconnected", "url", nc.ConnectedUrl())
			}
		}),
		nats.ClosedHandler(func(_ *nats.Conn) {
			if onDisconnected != nil {
				onDisconnected()
			}
			if logger != nil {
				logger.Info("nats connection closed")
			}
		}),
	}

	if cfg.CredsFile != "" {
		opts = append(opts, nats.UserCredentials(cfg.CredsFile))
	} else if cfg.Token != "" {
		opts = append(opts, nats.Token(cfg.Token))
	} else if cfg.Username != "" {
		opts = append(opts, nats.UserInfo(cfg.Username, cfg.Password))
	}

	if cfg.TLS.Enabled || cfg.TLS.CAFile != "" || cfg.TLS.CertFile != "" {
		tlsCfg, err := buildTLSConfig(cfg.TLS)
		if err != nil {
			return nil, fmt.Errorf("configure NATS TLS: %w", err)
		}
		opts = append(opts, nats.Secure(tlsCfg))
	}

	nc, err := nats.Connect(cfg.URL, opts...)
	if err != nil {
		return nil, fmt.Errorf("connect NATS %q: %w", cfg.URL, err)
	}
	return nc, nil
}

func buildTLSConfig(cfg config.NATSTLSConfig) (*tls.Config, error) {
	tlsCfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: cfg.InsecureSkipVerify, //nolint:gosec // explicitly configured by operator
	}
	if cfg.CAFile != "" {
		pemBytes, err := os.ReadFile(cfg.CAFile)
		if err != nil {
			return nil, fmt.Errorf("read CA file %q: %w", cfg.CAFile, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("failed to parse CA PEM from %q", cfg.CAFile)
		}
		tlsCfg.RootCAs = pool
	}
	if cfg.CertFile != "" && cfg.KeyFile != "" {
		certFile, keyFile := cfg.CertFile, cfg.KeyFile
		// Validate keypair once at startup so misconfigurations fail fast.
		if _, err := tls.LoadX509KeyPair(certFile, keyFile); err != nil {
			return nil, fmt.Errorf("load client keypair: %w", err)
		}
		// Reload from disk on each TLS handshake so short-lived rotated client certs
		// (e.g. 24h mTLS certs) are picked up automatically on reconnect without restart.
		tlsCfg.GetClientCertificate = func(_ *tls.CertificateRequestInfo) (*tls.Certificate, error) {
			cert, err := tls.LoadX509KeyPair(certFile, keyFile)
			if err != nil {
				return nil, fmt.Errorf("reload client keypair: %w", err)
			}
			return &cert, nil
		}
	}
	return tlsCfg, nil
}

// NewNATSSink connects to NATS JetStream and optionally creates/updates the target stream.
func NewNATSSink(ctx context.Context, cfg config.NATSConfig, m *metrics.Metrics, logger *slog.Logger) (*NATSSink, error) {
	s := &NATSSink{
		cfg:     cfg,
		metrics: m,
		logger:  logger,
	}

	nc, err := ConnectNATS(cfg, logger,
		func() {
			s.ready.Store(true)
			if m != nil {
				m.NATSConnected.Set(1)
			}
		},
		func() {
			s.ready.Store(false)
			if m != nil {
				m.NATSConnected.Set(0)
			}
		},
	)
	if err != nil {
		if m != nil {
			m.NATSConnected.Set(0)
		}
		return nil, err
	}

	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, fmt.Errorf("initialize JetStream client: %w", err)
	}

	s.nc = nc
	s.js = js
	s.ready.Store(true)
	if m != nil {
		m.NATSConnected.Set(1)
	}

	if cfg.ManageStreamEnabled() {
		if err := EnsureStream(ctx, js, cfg); err != nil {
			nc.Close()
			return nil, err
		}
	} else {
		if _, err := js.Stream(ctx, cfg.StreamName); err != nil {
			nc.Close()
			return nil, fmt.Errorf("verify JetStream stream %q: %w", cfg.StreamName, err)
		}
	}

	return s, nil
}

// EnsureStream creates or verifies the JetStream stream matching DESIGN.md Section 3.4.
func EnsureStream(ctx context.Context, js jetstream.JetStream, cfg config.NATSConfig) error {
	streamCfg := jetstream.StreamConfig{
		Name:        cfg.StreamName,
		Subjects:    []string{cfg.SubjectPrefix + ".>"},
		Storage:     jetstream.FileStorage,
		Replicas:    cfg.Replicas,
		Retention:   jetstream.LimitsPolicy,
		MaxAge:      cfg.MaxAge.Duration,
		MaxBytes:    cfg.MaxBytes,
		Discard:     jetstream.DiscardOld,
		Duplicates:  cfg.DuplicateWindow.Duration,
		Compression: jetstream.S2Compression,
		AllowDirect: true,
	}

	_, err := js.Stream(ctx, cfg.StreamName)
	if err == nil {
		return nil
	}
	if !errors.Is(err, jetstream.ErrStreamNotFound) {
		return fmt.Errorf("lookup JetStream stream %q: %w", cfg.StreamName, err)
	}

	if _, err := js.CreateStream(ctx, streamCfg); err != nil {
		return fmt.Errorf("create JetStream stream %q: %w", cfg.StreamName, err)
	}
	return nil
}

// Publish serializes the CloudEvent, emits a PRODUCER span with W3C headers injected
// into the NATS message, and awaits a JetStream PubAck with Nats-Msg-Id dedup.
func (s *NATSSink) Publish(ctx context.Context, ev event.Envelope) error {
	spanName := "nats.publish"
	if ev.Domain != "" && ev.Verb != "" {
		spanName = fmt.Sprintf("publish %s.%s", ev.Domain, ev.Verb)
	}
	spanCtx, span := telemetry.Tracer("gitlab-jetstream.nats").Start(
		ctx,
		spanName,
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			attribute.String("messaging.system", "nats"),
			attribute.String("messaging.operation.name", "publish"),
			attribute.String("messaging.destination.name", ev.NATSSubject),
			attribute.String("messaging.message.id", ev.ID),
			attribute.String("gitlab.source_kind", ev.SourceKind),
			attribute.String("gitlab.domain", ev.Domain),
			attribute.String("gitlab.verb", ev.Verb),
		),
	)
	defer span.End()

	payload, err := ev.MarshalJSONBytes()
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return fmt.Errorf("marshal CloudEvent %s: %w", ev.ID, err)
	}

	msg := nats.NewMsg(ev.NATSSubject)
	msg.Data = payload
	for k, v := range ev.Headers() {
		msg.Header.Set(k, v)
	}
	telemetry.InjectNATSHeaders(spanCtx, msg.Header)

	pubCtx := spanCtx
	var cancel context.CancelFunc
	if s.cfg.PublishTimeout.Duration > 0 {
		pubCtx, cancel = context.WithTimeout(spanCtx, s.cfg.PublishTimeout.Duration)
		defer cancel()
	}

	if _, err := s.js.PublishMsg(pubCtx, msg, jetstream.WithMsgID(ev.ID)); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		if s.metrics != nil {
			s.metrics.PublishErrorsTotal.WithLabelValues(ev.SourceKind).Inc()
		}
		if s.logger != nil {
			s.logger.ErrorContext(spanCtx, "jetstream publish failed",
				"subject", ev.NATSSubject,
				"event_id", ev.ID,
				"err", err,
			)
		}
		return fmt.Errorf("jetstream publish %s (%s): %w", ev.NATSSubject, ev.ID, err)
	}

	if s.metrics != nil {
		s.metrics.EventsPublishedTotal.WithLabelValues(ev.SourceKind, ev.Domain, ev.Verb).Inc()
		s.metrics.LastEventTimestampSecs.Set(float64(ev.Time.Unix()))
	}
	return nil
}

// Ready reports whether the NATS connection is currently healthy.
func (s *NATSSink) Ready() bool {
	return s.ready.Load() && s.nc != nil && s.nc.IsConnected()
}

// Close drains and closes the NATS connection.
func (s *NATSSink) Close() error {
	s.ready.Store(false)
	if s.metrics != nil {
		s.metrics.NATSConnected.Set(0)
	}
	if s.nc != nil {
		_ = s.nc.Drain()
		s.nc.Close()
	}
	return nil
}
