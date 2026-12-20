package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/shedrachokonofua/gitlab-jetstream/internal/cache"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/config"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/event"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/httpapi"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/metrics"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/normalize"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/pgcdc"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/registry"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/sink"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/telemetry"
)

var version = "dev"

func main() {
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "gitlab-jetstream: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		printUsage(stderr)
		return errors.New("subcommand required (serve, bootstrap-sql, verify, tail, version)")
	}

	switch args[0] {
	case "serve":
		return runServe(args[1:], stdout, stderr)
	case "bootstrap-sql":
		return runBootstrapSQL(args[1:], stdout, stderr)
	case "verify":
		return runVerify(args[1:], stdout, stderr)
	case "tail":
		return runTail(args[1:], stdout, stderr)
	case "version", "--version", "-v":
		_, _ = fmt.Fprintf(stdout, "gitlab-jetstream %s\n", version)
		return nil
	case "help", "--help", "-h":
		printUsage(stdout)
		return nil
	default:
		printUsage(stderr)
		return fmt.Errorf("unknown subcommand %q", args[0])
	}
}

func printUsage(w io.Writer) {
	_, _ = fmt.Fprintln(w, `Usage: gitlab-jetstream <command> [flags]

Commands:
  serve           Run PostgreSQL CDC consumer, Registry webhook receiver, and /metrics HTTP server
  bootstrap-sql   Print idempotent PostgreSQL 15+ role, column grants, and publication SQL
  verify          Run read-only preflight checks against PostgreSQL and NATS JetStream
  tail            Stream live colorized CloudEvents from NATS JetStream
  version         Print binary version`)
}

func newLogger(cfg config.LogConfig, w io.Writer) *slog.Logger {
	var level slog.Level
	switch cfg.Level {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}
	opts := &slog.HandlerOptions{Level: level}
	if cfg.Format == "text" {
		return slog.New(telemetry.NewTraceHandler(slog.NewTextHandler(w, opts)))
	}
	return slog.New(telemetry.NewTraceHandler(slog.NewJSONHandler(w, opts)))
}

type pgCacheRefresher struct {
	dsn        string
	store      *cache.Store
	maxPerKind int
	logger     *slog.Logger
}

func (r pgCacheRefresher) Refresh(ctx context.Context) error {
	conn, err := pgx.Connect(ctx, r.dsn)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close(ctx) }()
	return pgcdc.BootstrapCache(ctx, conn, r.store, r.maxPerKind, r.logger)
}

func runServe(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	fs.SetOutput(stderr)
	configPath := fs.String("config", "", "Path to YAML configuration file")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, err := config.Load(*configPath)
	if err != nil {
		return err
	}

	logOut := stderr
	logger := newLogger(cfg.Log, logOut)
	m := metrics.New()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	shutdownTelemetry, err := telemetry.Setup(ctx, telemetry.DefaultServiceName, version)
	if err != nil {
		return fmt.Errorf("initialize telemetry: %w", err)
	}
	defer func() {
		if err := shutdownTelemetry(context.Background()); err != nil {
			logger.Warn("telemetry shutdown error", "err", err)
		}
	}()

	// 1. Initialize output sink.
	var outSink sink.Sink
	switch cfg.NATS.Mode {
	case "stdout":
		outSink = sink.NewStdoutSink(stdout, m)
	default:
		outSink, err = sink.NewNATSSink(ctx, cfg.NATS, m, logger)
		if err != nil {
			return fmt.Errorf("initialize NATS sink: %w", err)
		}
	}
	defer func() { _ = outSink.Close() }()

	// 2. Initialize metadata/transition cache and bootstrap from PostgreSQL.
	store := cache.NewStore(cfg.Cache.MaxEntriesPerKind, m)
	refresher := pgCacheRefresher{
		dsn:        cfg.Postgres.DSN,
		store:      store,
		maxPerKind: cfg.Cache.MaxEntriesPerKind,
		logger:     logger,
	}
	bootstrapped := false
	if err := refresher.Refresh(ctx); err != nil {
		logger.Warn("initial cache bootstrap deferred until PostgreSQL is reachable", "err", err)
	} else {
		bootstrapped = true
	}

	// 3. Initialize normalizer and PG CDC consumer.
	norm := normalize.New(cfg.GitLab.ExternalURL, cfg.NATS.SubjectPrefix, cfg.Emit, store, m)
	consumer := pgcdc.NewConsumer(
		cfg.Postgres,
		cfg.Emit,
		norm,
		norm,
		refresher,
		outSink,
		m,
		logger,
	)
	if bootstrapped {
		consumer.MarkBootstrapped()
	}

	// 4. Initialize HTTP server (/registry, /healthz, /readyz, /metrics).
	var regHandler http.Handler
	if cfg.HTTP.IsRegistryEnabled() {
		regHandler = registry.NewHandler(
			cfg.HTTP.RegistryBearerToken,
			cfg.GitLab.ExternalURL,
			cfg.NATS.SubjectPrefix,
			outSink,
			m,
			logger,
		)
	}
	mux := httpapi.NewMux(httpapi.Options{
		Metrics:         m,
		RegistryHandler: regHandler,
		PGReady:         consumer.Ready,
		NATSReady:       outSink.Ready,
	})
	httpSrv := &http.Server{
		Addr:         cfg.HTTP.ListenAddr,
		Handler:      mux,
		ReadTimeout:  cfg.HTTP.ReadTimeout.Duration,
		WriteTimeout: cfg.HTTP.WriteTimeout.Duration,
	}

	errCh := make(chan error, 2)
	go func() {
		logger.Info("starting HTTP server",
			"addr", cfg.HTTP.ListenAddr,
			"registry_enabled", cfg.HTTP.IsRegistryEnabled(),
		)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("HTTP server error: %w", err)
		}
	}()

	go func() {
		if err := consumer.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
			errCh <- fmt.Errorf("PG CDC consumer error: %w", err)
		}
	}()

	var runErr error
	select {
	case <-ctx.Done():
		logger.Info("shutdown signal received")
	case err := <-errCh:
		runErr = err
		stop()
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := httpSrv.Shutdown(shutdownCtx); err != nil {
		logger.Warn("HTTP server shutdown error", "err", err)
	}
	return runErr
}

func runBootstrapSQL(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("bootstrap-sql", flag.ContinueOnError)
	fs.SetOutput(stderr)
	role := fs.String("role", "gitlab_stream", "PostgreSQL role name")
	pub := fs.String("publication", "gitlab_stream_events", "PostgreSQL publication name")
	includeJobs := fs.Bool("include-jobs", true, "Include row-filtered p_ci_builds table in publication")
	if err := fs.Parse(args); err != nil {
		return err
	}

	sql, err := pgcdc.BootstrapSQL(pgcdc.BootstrapOptions{
		Role:        *role,
		Publication: *pub,
		IncludeJobs: *includeJobs,
	})
	if err != nil {
		return err
	}
	_, err = io.WriteString(stdout, sql)
	return err
}

func runVerify(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("verify", flag.ContinueOnError)
	fs.SetOutput(stderr)
	configPath := fs.String("config", "", "Path to YAML configuration file")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, err := config.Load(*configPath)
	if err != nil {
		return err
	}

	logger := newLogger(cfg.Log, stderr)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	rep, err := pgcdc.VerifyPreflight(ctx, cfg, nil, logger)
	if err != nil {
		return err
	}

	_, _ = fmt.Fprintf(stdout, "PostgreSQL version:  %s\n", rep.PGVersion)
	_, _ = fmt.Fprintf(stdout, "wal_level:           %s\n", rep.WALLevel)
	_, _ = fmt.Fprintf(stdout, "replication role:    %v\n", rep.HasReplicationRole)
	_, _ = fmt.Fprintf(stdout, "publication exists:  %v (%s)\n", rep.PublicationExists, cfg.Postgres.Publication)
	_, _ = fmt.Fprintf(stdout, "slot exists:         %v (%s, active=%v, wal_status=%s)\n", rep.SlotExists, cfg.Postgres.SlotName, rep.SlotActive, rep.SlotWALStatus)
	_, _ = fmt.Fprintf(stdout, "schema mismatches:   %d\n", len(rep.SchemaMismatches))
	for _, mm := range rep.SchemaMismatches {
		_, _ = fmt.Fprintf(stdout, "  - %s.%s (optional=%v)\n", mm.Table, mm.Column, mm.Optional)
	}
	if cfg.NATS.Mode == "nats" {
		_, _ = fmt.Fprintf(stdout, "NATS connected:      %v (%s / stream=%s found=%v)\n", rep.NATSConnected, cfg.NATS.URL, cfg.NATS.StreamName, rep.NATSStreamFound)
	}

	if !rep.OK(cfg.NATS.Mode) {
		return errors.New("preflight verification failed")
	}
	_, _ = fmt.Fprintln(stdout, "OK: all preflight checks passed")
	return nil
}

func runTail(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("tail", flag.ContinueOnError)
	fs.SetOutput(stderr)
	configPath := fs.String("config", "", "Path to YAML configuration file")
	deliver := fs.String("deliver", "new", "Deliver policy: new, last, all")
	rawJSON := fs.Bool("json", false, "Emit raw CloudEvents JSON lines")
	noColor := fs.Bool("no-color", false, "Disable ANSI colors")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, err := config.LoadForTail(*configPath)
	if err != nil {
		return err
	}
	if cfg.NATS.Mode != "nats" {
		return errors.New("tail requires nats.mode=nats")
	}

	subjectFilter := cfg.NATS.SubjectPrefix + ".>"
	if fs.NArg() > 0 && strings.TrimSpace(fs.Arg(0)) != "" {
		subjectFilter = strings.TrimSpace(fs.Arg(0))
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	nc, err := sink.ConnectNATS(cfg.NATS, nil, nil, nil)
	if err != nil {
		return err
	}
	defer nc.Close()

	js, err := jetstream.New(nc)
	if err != nil {
		return err
	}
	stream, err := js.Stream(ctx, cfg.NATS.StreamName)
	if err != nil {
		return fmt.Errorf("lookup stream %q: %w", cfg.NATS.StreamName, err)
	}

	var policy jetstream.DeliverPolicy
	switch strings.ToLower(*deliver) {
	case "all":
		policy = jetstream.DeliverAllPolicy
	case "last":
		policy = jetstream.DeliverLastPerSubjectPolicy
	default:
		policy = jetstream.DeliverNewPolicy
	}

	cons, err := stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
		AckPolicy:     jetstream.AckNonePolicy,
		DeliverPolicy: policy,
		FilterSubject: subjectFilter,
	})
	if err != nil {
		return fmt.Errorf("create ephemeral consumer on %q: %w", subjectFilter, err)
	}

	_, _ = fmt.Fprintf(stderr, "Tailing stream %s subject %q (deliver=%s)...\n", cfg.NATS.StreamName, subjectFilter, *deliver)

	cc, err := cons.Consume(func(msg jetstream.Msg) {
		if *rawJSON {
			_, _ = fmt.Fprintf(stdout, "%s\n", string(msg.Data()))
			return
		}
		var env event.Envelope
		if err := json.Unmarshal(msg.Data(), &env); err != nil {
			_, _ = fmt.Fprintf(stdout, "%s %s\n", msg.Subject(), string(msg.Data()))
			return
		}
		printPrettyEvent(stdout, msg.Subject(), env, !*noColor)
	})
	if err != nil {
		return fmt.Errorf("consume %q: %w", subjectFilter, err)
	}
	defer cc.Stop()

	<-ctx.Done()
	return nil
}

func printPrettyEvent(w io.Writer, natsSubject string, env event.Envelope, color bool) {
	ts := env.Time.UTC().Format("15:04:05.000")
	actor := "-"
	if rawActor, ok := env.Data["actor"].(map[string]any); ok {
		if u, ok := rawActor["username"].(string); ok && u != "" {
			actor = "@" + u
			if bot, ok := rawActor["is_bot"].(bool); ok && bot {
				actor += "[bot]"
			}
		}
	}
	summary := env.Subject
	if title, ok := env.Data["title"].(string); ok && title != "" {
		summary += " — " + title
	} else if ref, ok := env.Data["ref"].(string); ok && ref != "" {
		summary += " (" + ref + ")"
	} else if ip, ok := env.Data["ip_address"].(string); ok && ip != "" {
		summary += " ip=" + ip
	}

	if color {
		cyan := "\033[36m"
		green := "\033[32m"
		yellow := "\033[33m"
		dim := "\033[2m"
		reset := "\033[0m"
		_, _ = fmt.Fprintf(w, "%s%s%s %s%-44s%s %s%-16s%s %s%s%s\n",
			dim, ts, reset,
			cyan, natsSubject, reset,
			yellow, actor, reset,
			green, summary, reset,
		)
		return
	}
	_, _ = fmt.Fprintf(w, "%s %-44s %-16s %s\n", ts, natsSubject, actor, summary)
}
