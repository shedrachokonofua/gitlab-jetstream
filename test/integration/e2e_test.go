//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/shedrachokonofua/gitlab-jetstream/internal/cache"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/config"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/event"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/metrics"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/normalize"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/pgcdc"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/registry"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/sink"
)

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("allocate free port: %v", err)
	}
	defer func() { _ = ln.Close() }()
	return ln.Addr().(*net.TCPAddr).Port
}

func startNATS(t *testing.T) string {
	t.Helper()
	natsBin, err := exec.LookPath("nats-server")
	if err != nil {
		t.Fatalf("nats-server not found in PATH: %v", err)
	}
	port := freePort(t)
	storeDir := t.TempDir()

	cmd := exec.Command(natsBin, "-a", "127.0.0.1", "-p", fmt.Sprintf("%d", port), "-js", "-sd", storeDir)
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	if err := cmd.Start(); err != nil {
		t.Fatalf("start nats-server: %v", err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})

	url := fmt.Sprintf("nats://127.0.0.1:%d", port)
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		nc, err := nats.Connect(url, nats.Timeout(500*time.Millisecond))
		if err == nil {
			nc.Close()
			return url
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("nats-server failed to start: %s", out.String())
	return ""
}

func startPostgres17(t *testing.T) (adminDSN string, port int) {
	t.Helper()
	initdbBin, err := exec.LookPath("initdb")
	if err != nil {
		t.Fatalf("initdb (postgresql 17) not found in PATH: %v", err)
	}
	pgCtlBin, err := exec.LookPath("pg_ctl")
	if err != nil {
		t.Fatalf("pg_ctl not found in PATH: %v", err)
	}

	dataDir := filepath.Join(t.TempDir(), "pgdata")
	sockDir := t.TempDir()
	port = freePort(t)

	initCmd := exec.Command(initdbBin, "-D", dataDir, "-U", "postgres", "--auth=trust", "--no-locale", "-E", "UTF8")
	if out, err := initCmd.CombinedOutput(); err != nil {
		t.Fatalf("initdb failed: %v\n%s", err, string(out))
	}

	pgConf := filepath.Join(dataDir, "postgresql.conf")
	f, err := os.OpenFile(pgConf, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("open postgresql.conf: %v", err)
	}
	_, err = fmt.Fprintf(f, `
listen_addresses = '127.0.0.1'
port = %d
unix_socket_directories = '%s'
wal_level = logical
max_replication_slots = 4
max_wal_senders = 4
max_slot_wal_keep_size = '512MB'
`, port, sockDir)
	_ = f.Close()
	if err != nil {
		t.Fatalf("append postgresql.conf: %v", err)
	}

	pgHba := filepath.Join(dataDir, "pg_hba.conf")
	hbaContent := `
local   all             all                                     trust
local   replication     all                                     trust
host    all             all             127.0.0.1/32            trust
host    replication     all             127.0.0.1/32            trust
`
	if err := os.WriteFile(pgHba, []byte(hbaContent), 0o600); err != nil {
		t.Fatalf("write pg_hba.conf: %v", err)
	}

	logFile := filepath.Join(t.TempDir(), "postgres.log")
	startCmd := exec.Command(pgCtlBin, "-D", dataDir, "-l", logFile, "-w", "start")
	if out, err := startCmd.CombinedOutput(); err != nil {
		logBytes, _ := os.ReadFile(logFile)
		t.Fatalf("pg_ctl start failed: %v\n%s\n%s", err, string(out), string(logBytes))
	}
	t.Cleanup(func() {
		_ = exec.Command(pgCtlBin, "-D", dataDir, "-m", "immediate", "stop").Run()
	})

	adminDSN = fmt.Sprintf("postgres://postgres@127.0.0.1:%d/postgres?sslmode=disable", port)
	return adminDSN, port
}

// TestEndToEndPG17ToNATSJetStream verifies the entire gitlab-stream pipeline against a real
// PostgreSQL 17.x cluster (wal_level=logical) and a real nats-server -js instance:
//   - idempotent bootstrap-sql execution + least-privilege role enforcement
//   - column-filtered & row-filtered PG 15+ publication with publish_via_partition_root = true
//   - pgoutput WAL streaming -> intra-transaction joins -> CloudEvents 1.0 -> JetStream PubAck
//   - strict secret stripping (forbidden columns never cross replication or reach JetStream)
//   - PubAck-gated LSN advancement and Nats-Msg-Id deduplication
//   - Bearer-authenticated Container Registry webhook -> JetStream
func TestEndToEndPG17ToNATSJetStream(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	natsURL := startNATS(t)
	adminDSN, pgPort := startPostgres17(t)

	adminConn, err := pgx.Connect(ctx, adminDSN)
	if err != nil {
		t.Fatalf("connect PG admin: %v", err)
	}
	defer func() { _ = adminConn.Close(ctx) }()

	// Create synthetic GitLab tables (including secret/blob columns & partitioned CI tables).
	schemaSQL := `
CREATE TABLE public.users (
	id bigint PRIMARY KEY,
	username varchar,
	name varchar,
	user_type smallint DEFAULT 0,
	state varchar DEFAULT 'active',
	admin boolean DEFAULT false,
	external boolean DEFAULT false,
	updated_at timestamptz DEFAULT now(),
	encrypted_password varchar,
	email varchar,
	otp_secret text
);

CREATE TABLE public.namespaces (
	id bigint PRIMARY KEY,
	name varchar,
	path varchar,
	type varchar,
	parent_id bigint,
	visibility_level integer DEFAULT 0,
	owner_id bigint,
	created_at timestamptz DEFAULT now(),
	updated_at timestamptz DEFAULT now(),
	runners_token varchar
);

CREATE TABLE public.projects (
	id bigint PRIMARY KEY,
	name varchar,
	path varchar,
	namespace_id bigint,
	creator_id bigint,
	visibility_level integer DEFAULT 0,
	archived boolean DEFAULT false,
	pending_delete boolean DEFAULT false,
	created_at timestamptz DEFAULT now(),
	updated_at timestamptz DEFAULT now(),
	runners_token_encrypted varchar,
	import_url varchar
);

CREATE TABLE public.routes (
	id bigint PRIMARY KEY,
	source_id bigint,
	source_type varchar,
	path varchar,
	name varchar
);

CREATE TABLE public.events (
	id bigint PRIMARY KEY,
	project_id bigint,
	author_id bigint,
	action smallint,
	target_type varchar,
	target_id bigint,
	group_id bigint,
	created_at timestamptz DEFAULT now()
);

CREATE TABLE public.push_event_payloads (
	event_id bigint PRIMARY KEY,
	commit_count bigint,
	action smallint,
	ref_type smallint,
	commit_from bytea,
	commit_to bytea,
	ref text,
	commit_title varchar
);

CREATE TABLE public.merge_requests (
	id bigint PRIMARY KEY,
	iid integer,
	target_project_id bigint,
	source_project_id bigint,
	author_id bigint,
	updated_by_id bigint,
	title varchar,
	source_branch varchar,
	target_branch varchar,
	draft boolean DEFAULT false,
	squash boolean DEFAULT false,
	state_id smallint DEFAULT 1,
	merge_commit_sha varchar,
	created_at timestamptz DEFAULT now(),
	updated_at timestamptz DEFAULT now(),
	description_html text
);

CREATE TABLE public.merge_request_diffs (
	id bigint PRIMARY KEY,
	merge_request_id bigint,
	state varchar,
	diff_type smallint DEFAULT 1,
	base_commit_sha varchar,
	head_commit_sha varchar,
	start_commit_sha varchar,
	commits_count integer,
	files_count integer,
	created_at timestamptz DEFAULT now()
);

CREATE TABLE public.merge_request_diff_files (
	merge_request_diff_id bigint NOT NULL,
	relative_order integer NOT NULL,
	project_id bigint,
	new_path text,
	old_path text,
	new_file boolean DEFAULT false,
	deleted_file boolean DEFAULT false,
	renamed_file boolean DEFAULT false,
	"binary" boolean DEFAULT false,
	generated boolean DEFAULT false,
	diff text,
	PRIMARY KEY (merge_request_diff_id, relative_order)
);

CREATE TABLE public.p_ci_pipelines (
	id bigint NOT NULL,
	partition_id bigint NOT NULL,
	project_id bigint,
	user_id bigint,
	ref varchar,
	sha varchar,
	before_sha varchar,
	tag boolean DEFAULT false,
	status varchar,
	source smallint DEFAULT 1,
	duration integer DEFAULT 0,
	protected boolean DEFAULT false,
	failure_reason integer DEFAULT 0,
	merge_request_id bigint,
	yaml_errors text,
	created_at timestamptz DEFAULT now(),
	updated_at timestamptz DEFAULT now(),
	finished_at timestamptz,
	PRIMARY KEY (id, partition_id)
) PARTITION BY LIST (partition_id);
CREATE TABLE public.ci_pipelines_p100 PARTITION OF public.p_ci_pipelines FOR VALUES IN (100);

CREATE TABLE public.p_ci_builds (
	id bigint NOT NULL,
	partition_id bigint NOT NULL,
	project_id bigint,
	user_id bigint,
	commit_id bigint,
	runner_id bigint,
	name varchar,
	stage_idx integer,
	ref varchar,
	status varchar,
	exit_code smallint,
	failure_reason integer,
	allow_failure boolean DEFAULT false,
	retried boolean DEFAULT false,
	protected boolean DEFAULT false,
	queued_at timestamptz,
	started_at timestamptz,
	finished_at timestamptz,
	created_at timestamptz DEFAULT now(),
	updated_at timestamptz DEFAULT now(),
	token_encrypted varchar,
	PRIMARY KEY (id, partition_id)
) PARTITION BY LIST (partition_id);
CREATE TABLE public.ci_builds_p100 PARTITION OF public.p_ci_builds FOR VALUES IN (100);

CREATE TABLE public.personal_access_tokens (
	id bigint PRIMARY KEY,
	user_id bigint,
	name varchar,
	revoked boolean DEFAULT false,
	expires_at date,
	scopes text,
	impersonation boolean DEFAULT false,
	created_at timestamptz DEFAULT now(),
	updated_at timestamptz DEFAULT now(),
	token_digest varchar
);

CREATE TABLE public.personal_access_token_last_used_ips (
	id bigint PRIMARY KEY,
	personal_access_token_id bigint,
	ip_address inet,
	created_at timestamptz DEFAULT now()
);

CREATE TABLE public.ci_variables (
	id bigint PRIMARY KEY,
	project_id bigint,
	key varchar,
	environment_scope varchar DEFAULT '*',
	protected boolean DEFAULT false,
	masked boolean DEFAULT false,
	hidden boolean DEFAULT false,
	variable_type smallint DEFAULT 1,
	encrypted_value text,
	encrypted_value_salt varchar,
	encrypted_value_iv varchar
);
`
	if _, err := adminConn.Exec(ctx, schemaSQL); err != nil {
		t.Fatalf("create synthetic schema: %v", err)
	}

	// Build subset TableSpecs matching the tables created above PLUS a non-existent Optional table
	// (`agent_activity_events`) to verify to_regclass guards keep bootstrap SQL idempotent on older schemas.
	createdTables := map[string]bool{
		"users": true, "namespaces": true, "projects": true, "routes": true,
		"events": true, "push_event_payloads": true,
		"merge_requests": true, "merge_request_diffs": true, "merge_request_diff_files": true,
		"p_ci_pipelines": true, "p_ci_builds": true,
		"personal_access_tokens": true, "personal_access_token_last_used_ips": true,
		"ci_variables":          true,
		"agent_activity_events": true, // Optional: true and intentionally NOT created above
	}
	var subsetSpecs []pgcdc.TableSpec
	for _, s := range pgcdc.TableSpecs() {
		if createdTables[s.Name] {
			subsetSpecs = append(subsetSpecs, s)
		}
	}
	bootSQL := pgcdc.RenderBootstrapSQLForSpecs("gitlab_stream", "gitlab_stream_events", subsetSpecs)
	for runIdx := 1; runIdx <= 2; runIdx++ {
		if _, err := adminConn.Exec(ctx, bootSQL); err != nil {
			t.Fatalf("bootstrap SQL run %d failed: %v\n%s", runIdx, err, bootSQL)
		}
	}

	// Seed baseline metadata rows with secret values populated in excluded columns.
	seedSQL := `
INSERT INTO public.users (id, username, name, user_type, encrypted_password, email, otp_secret)
VALUES (2, 'alice', 'Alice', 0, 'SUPER_SECRET_PASSWORD_HASH', 'alice@secret.local', 'SUPER_SECRET_OTP');

INSERT INTO public.namespaces (id, name, path, type, runners_token)
VALUES (10, 'Acme', 'acme', 'Group', 'SUPER_SECRET_GROUP_RUNNER_TOKEN');

INSERT INTO public.projects (id, name, path, namespace_id, runners_token_encrypted, import_url)
VALUES (14, 'API', 'api', 10, 'SUPER_SECRET_PROJ_RUNNER_TOKEN', 'https://user:pass@secret.example/repo.git');

INSERT INTO public.routes (id, source_id, source_type, path, name)
VALUES (1, 14, 'Project', 'acme/api', 'Acme / API');
`
	if _, err := adminConn.Exec(ctx, seedSQL); err != nil {
		t.Fatalf("seed metadata: %v", err)
	}

	// Connect as least-privilege gitlab_stream role and verify forbidden column SELECT fails!
	roleDSN := fmt.Sprintf("postgres://gitlab_stream@127.0.0.1:%d/postgres?sslmode=disable", pgPort)
	roleConn, err := pgx.Connect(ctx, roleDSN)
	if err != nil {
		t.Fatalf("connect as gitlab_stream role: %v", err)
	}
	var dummy string
	if err := roleConn.QueryRow(ctx, `SELECT encrypted_password FROM public.users LIMIT 1`).Scan(&dummy); err == nil {
		t.Fatalf("SECURITY VIOLATION: gitlab_stream role must NOT have SELECT permission on users.encrypted_password")
	}

	// Bootstrap cache using least-privilege role.
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	m := metrics.New()
	store := cache.NewStore(1000, m)
	if err := pgcdc.BootstrapCache(ctx, roleConn, store, 1000, logger); err != nil {
		t.Fatalf("BootstrapCache failed: %v", err)
	}
	_ = roleConn.Close(ctx)

	if got := store.ResolveProjectPath(14); got != "acme/api" {
		t.Fatalf("bootstrapped project path = %q, want acme/api", got)
	}

	// Verify that VerifyPreflight is strictly read-only and does NOT create the GITLAB stream
	// even when manage_stream=true.
	verifyCfg := config.Defaults()
	verifyCfg.GitLab.ExternalURL = "https://gitlab.example.com"
	verifyCfg.Postgres.DSN = roleDSN
	verifyCfg.Postgres.Publication = "gitlab_stream_events"
	verifyCfg.Postgres.SlotName = "gitlab_stream"
	verifyCfg.NATS.URL = natsURL
	verifyCfg.NATS.StreamName = "GITLAB"
	verifyCfg.NATS.SubjectPrefix = "gitlab"
	verifyRep, err := pgcdc.VerifyPreflight(ctx, verifyCfg, nil, logger)
	if err != nil {
		t.Fatalf("VerifyPreflight failed: %v", err)
	}
	if !verifyRep.NATSConnected || verifyRep.NATSStreamFound {
		t.Fatalf("VerifyPreflight expected NATSConnected=true, NATSStreamFound=false (read-only), got %+v", verifyRep)
	}

	// Start real NATSSink against real nats-server -js (creates GITLAB stream with S2 + AllowDirect).
	natsCfg := config.Defaults().NATS
	natsCfg.URL = natsURL
	natsCfg.StreamName = "GITLAB"
	natsCfg.SubjectPrefix = "gitlab"
	natsCfg.Replicas = 1

	natsSink, err := sink.NewNATSSink(ctx, natsCfg, m, logger)
	if err != nil {
		t.Fatalf("NewNATSSink failed: %v", err)
	}
	defer func() { _ = natsSink.Close() }()

	// Start PG CDC Consumer.
	pgCfg := config.Defaults().Postgres
	pgCfg.DSN = roleDSN
	pgCfg.Publication = "gitlab_stream_events"
	pgCfg.SlotName = "gitlab_stream"
	pgCfg.StatusInterval = config.Duration{Duration: 500 * time.Millisecond}

	emitCfg := config.Defaults().Emit
	norm := normalize.New("https://gitlab.example.com", "gitlab", emitCfg, store, m)
	consumer := pgcdc.NewConsumer(pgCfg, emitCfg, norm, norm, nil, natsSink, m, logger)

	consumerCtx, consumerCancel := context.WithCancel(ctx)
	defer consumerCancel()
	consumerDone := make(chan error, 1)
	go func() {
		consumerDone <- consumer.Run(consumerCtx)
	}()

	// Wait until consumer reports Ready (logical replication slot active and streaming).
	deadline := time.Now().Add(10 * time.Second)
	for !consumer.Ready() && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if !consumer.Ready() {
		t.Fatal("PG CDC consumer did not become ready in time")
	}

	// Execute real SQL transactions across domains (including secret values in excluded columns!).
	mutations := []string{
		// Tx 1: Git push (events + push_event_payloads joined in one transaction)
		`BEGIN;
		 INSERT INTO public.events (id, project_id, author_id, action) VALUES (501, 14, 2, 5);
		 INSERT INTO public.push_event_payloads (event_id, commit_count, action, ref_type, commit_from, commit_to, ref, commit_title)
		 VALUES (501, 1, 2, 0, E'\\x001122', E'\\xdeadbeef', 'main', 'feat: ship stream');
		 COMMIT;`,

		// Tx 2: MR opened + diff + diff_files (with huge diff blob that MUST be stripped by PG!)
		`BEGIN;
		 INSERT INTO public.merge_requests (id, iid, target_project_id, author_id, title, source_branch, target_branch, draft, description_html)
		 VALUES (1419, 21, 14, 2, 'feat: e2e test', 'feat/e2e', 'main', false, '<p>HUGE_HTML_BLOB</p>');
		 INSERT INTO public.merge_request_diffs (id, merge_request_id, diff_type, commits_count, files_count)
		 VALUES (3001, 1419, 1, 1, 1);
		 INSERT INTO public.merge_request_diff_files (merge_request_diff_id, relative_order, project_id, new_path, old_path, new_file, diff)
		 VALUES (3001, 0, 14, 'main.go', 'main.go', true, 'HUGE_SECRET_DIFF_BLOB');
		 COMMIT;`,

		// Tx 3: Partitioned pipeline (running dropped -> failed emitted) + Partitioned builds (running filtered by PG row filter, failed delivered, token_encrypted stripped!)
		`BEGIN;
		 INSERT INTO public.p_ci_pipelines (id, partition_id, project_id, user_id, ref, sha, status)
		 VALUES (800, 100, 14, 2, 'main', 'deadbeef', 'running');
		 UPDATE public.p_ci_pipelines SET status = 'failed', duration = 12 WHERE id = 800 AND partition_id = 100;
		 INSERT INTO public.p_ci_builds (id, partition_id, project_id, user_id, commit_id, name, stage_idx, ref, status, exit_code, token_encrypted)
		 VALUES (901, 100, 14, 2, 800, 'should-be-filtered', 0, 'main', 'running', 0, 'SUPER_SECRET_BUILD_TOKEN_1');
		 INSERT INTO public.p_ci_builds (id, partition_id, project_id, user_id, commit_id, name, stage_idx, ref, status, exit_code, token_encrypted)
		 VALUES (902, 100, 14, 2, 800, 'go-test', 1, 'main', 'failed', 1, 'SUPER_SECRET_BUILD_TOKEN_2');
		 COMMIT;`,

		// Tx 4: Security PAT + new IP + CI variable (secrets stripped by PG!)
		`BEGIN;
		 INSERT INTO public.personal_access_tokens (id, user_id, name, revoked, scopes, token_digest)
		 VALUES (400, 2, 'ci-pat', false, 'api', 'SUPER_SECRET_PAT_DIGEST');
		 INSERT INTO public.personal_access_token_last_used_ips (id, personal_access_token_id, ip_address)
		 VALUES (401, 400, '198.51.100.7');
		 INSERT INTO public.ci_variables (id, project_id, key, environment_scope, protected, masked, encrypted_value, encrypted_value_salt, encrypted_value_iv)
		 VALUES (402, 14, 'API_SECRET', 'prod', true, true, 'SUPER_SECRET_CI_VALUE', 'SALT', 'IV');
		 COMMIT;`,

		// Tx 5: a new MR title, then a renamed project, which GitLab records in `routes`
		`UPDATE public.merge_requests SET title = title || ' (edited)';`,
		`UPDATE public.routes SET path = 'acme/gateway' WHERE source_type = 'Project' AND source_id = 14;`,
	}

	for i, sqlStmt := range mutations {
		if _, err := adminConn.Exec(ctx, sqlStmt); err != nil {
			t.Fatalf("execute mutation tx %d: %v", i+1, err)
		}
	}

	// Also test Registry HTTP webhook -> same JetStream stream.
	regHandler := registry.NewHandler("reg-bearer-secret", "https://gitlab.example.com", "gitlab", natsSink, m, logger)
	regReq := httptest.NewRequest(http.MethodPost, "/registry", bytes.NewBufferString(`{
		"events": [
			{"id":"reg-1","timestamp":"2026-12-11T13:10:00Z","action":"push","target":{"mediaType":"application/vnd.oci.image.manifest.v1+json","size":1024,"digest":"sha256:9999","repository":"acme/api","tag":"v1.0.0"},"actor":{"name":"alice"}},
			{"id":"reg-2","timestamp":"2026-12-11T13:10:01Z","action":"pull","target":{"repository":"acme/api","tag":"v1.0.0"}}
		]
	}`))
	regReq.Header.Set("Authorization", "Bearer reg-bearer-secret")
	regRec := httptest.NewRecorder()
	regHandler.ServeHTTP(regRec, regReq)
	if regRec.Code != http.StatusOK {
		t.Fatalf("registry webhook expected 200, got %d: %s", regRec.Code, regRec.Body.String())
	}

	// Read all messages from NATS JetStream stream GITLAB.
	nc, err := nats.Connect(natsURL)
	if err != nil {
		t.Fatalf("connect NATS verifier: %v", err)
	}
	defer nc.Close()

	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("jetstream verifier: %v", err)
	}
	stream, err := js.Stream(ctx, "GITLAB")
	if err != nil {
		t.Fatalf("get GITLAB stream: %v", err)
	}
	streamInfo, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("inspect GITLAB stream info: %v", err)
	}
	if streamInfo.Config.Compression != jetstream.S2Compression {
		t.Errorf("expected GITLAB stream Compression=S2Compression, got %v", streamInfo.Config.Compression)
	}
	if !streamInfo.Config.AllowDirect {
		t.Errorf("expected GITLAB stream AllowDirect=true")
	}

	wantSubjects := map[string]bool{
		"gitlab.acme.api.git.push":         false,
		"gitlab.acme.api.mr.opened":        false,
		"gitlab.acme.api.pipeline.failed":  false,
		"gitlab.acme.api.job.failed":       false,
		"gitlab.security.pat.created":      false,
		"gitlab.security.pat.new_ip":       false,
		"gitlab.admin.ci_variable.created": false,
		"gitlab.acme.api.registry.push":    false,
		"gitlab.acme.api.mr.edited":        false,
		"gitlab.admin.project.updated":     false,
	}

	cons, err := stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
		AckPolicy:     jetstream.AckExplicitPolicy,
		DeliverPolicy: jetstream.DeliverAllPolicy,
	})
	if err != nil {
		t.Fatalf("create verifier consumer: %v", err)
	}

	var firstEvent event.Envelope
	var allRawBodies strings.Builder
	collected := 0
	waitDeadline := time.Now().Add(15 * time.Second)

	for collected < len(wantSubjects) && time.Now().Before(waitDeadline) {
		batch, err := cons.Fetch(16, jetstream.FetchMaxWait(500*time.Millisecond))
		if err != nil {
			continue
		}
		for msg := range batch.Messages() {
			_ = msg.Ack()
			allRawBodies.Write(msg.Data())
			allRawBodies.WriteByte('\n')

			var env event.Envelope
			if err := json.Unmarshal(msg.Data(), &env); err != nil {
				t.Fatalf("invalid CloudEvents JSON on subject %q: %v", msg.Subject(), err)
			}
			if env.SpecVersion != "1.0" || env.DataContentType != "application/json" || env.ID == "" {
				t.Errorf("invalid CloudEvents envelope fields on %q: %+v", msg.Subject(), env)
			}
			if msg.Headers().Get("Ce-Specversion") != "1.0" || msg.Headers().Get("Nats-Msg-Id") != env.ID {
				t.Errorf("missing required CloudEvents/dedup NATS headers on %q: %+v", msg.Subject(), msg.Headers())
			}
			if firstEvent.ID == "" {
				firstEvent = env
				firstEvent.NATSSubject = msg.Subject()
				firstEvent.Domain = msg.Headers().Get("X-GitLab-Domain")
				firstEvent.Verb = msg.Headers().Get("X-GitLab-Verb")
				firstEvent.SourceKind = "pg"
			}
			if _, expected := wantSubjects[msg.Subject()]; expected && !wantSubjects[msg.Subject()] {
				wantSubjects[msg.Subject()] = true
				collected++
			}
		}
	}

	for subj, seen := range wantSubjects {
		if !seen {
			t.Errorf("did not receive expected JetStream event on subject %q", subj)
		}
	}

	// Verify NO forbidden secret or multi-MB blob ever appeared anywhere in JetStream!
	allPayloads := allRawBodies.String()
	for _, forbidden := range []string{
		"SUPER_SECRET_PASSWORD_HASH",
		"SUPER_SECRET_OTP",
		"SUPER_SECRET_GROUP_RUNNER_TOKEN",
		"SUPER_SECRET_PROJ_RUNNER_TOKEN",
		"SUPER_SECRET_BUILD_TOKEN_1",
		"SUPER_SECRET_BUILD_TOKEN_2",
		"SUPER_SECRET_PAT_DIGEST",
		"SUPER_SECRET_CI_VALUE",
		"HUGE_SECRET_DIFF_BLOB",
		"HUGE_HTML_BLOB",
		"should-be-filtered",
	} {
		if strings.Contains(allPayloads, forbidden) {
			t.Fatalf("SECURITY/FILTER VIOLATION: %q appeared in JetStream stream payloads!", forbidden)
		}
	}

	// Verify FlushedLSN advanced after PubAck.
	if consumer.FlushedLSN() == 0 {
		t.Errorf("expected consumer FlushedLSN > 0 after committed transactions")
	}

	// Verify JetStream Nats-Msg-Id deduplication on duplicate re-publish.
	infoBefore, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("stream info before dedup: %v", err)
	}
	if err := natsSink.Publish(ctx, firstEvent); err != nil {
		t.Fatalf("re-publish duplicate event: %v", err)
	}
	infoAfter, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("stream info after dedup: %v", err)
	}
	if infoAfter.State.Msgs != infoBefore.State.Msgs {
		t.Errorf("expected Nats-Msg-Id deduplication to keep stream msg count at %d, got %d",
			infoBefore.State.Msgs, infoAfter.State.Msgs)
	}

	consumerCancel()
	if err := <-consumerDone; err != nil && !errors.Is(err, context.Canceled) {
		t.Errorf("unexpected consumer shutdown error: %v", err)
	}
}

// TestCrashRestartDoesNotLoseStateTransitions reproduces the real crash/restart race:
//  1. Consumer 1 streams normally and advances confirmed_flush_lsn, then stops ("crashes").
//  2. While Consumer 1 is down, p_ci_pipelines, ci_refs, and deployments transition in PG.
//  3. Consumer 2 boots cold, runs BootstrapCache (which reads the post-crash states from live PG),
//     and replays WAL from confirmed_flush_lsn.
//  4. Asserts all three state transitions are delivered to NATS JetStream (never dropped as
//     unchanged_state) AND subsequent post-catch-up churn IS dropped.
func TestCrashRestartDoesNotLoseStateTransitions(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	natsURL := startNATS(t)
	adminDSN, pgPort := startPostgres17(t)

	adminConn, err := pgx.Connect(ctx, adminDSN)
	if err != nil {
		t.Fatalf("connect PG admin: %v", err)
	}
	defer func() { _ = adminConn.Close(ctx) }()

	schemaSQL := `
CREATE TABLE public.users (
	id bigint PRIMARY KEY, username varchar, name varchar, user_type smallint DEFAULT 0,
	state varchar DEFAULT 'active', admin boolean DEFAULT false, external boolean DEFAULT false,
	updated_at timestamptz DEFAULT now()
);
CREATE TABLE public.namespaces (
	id bigint PRIMARY KEY, name varchar, path varchar, type varchar, parent_id bigint,
	visibility_level integer DEFAULT 0, owner_id bigint, created_at timestamptz DEFAULT now(), updated_at timestamptz DEFAULT now()
);
CREATE TABLE public.projects (
	id bigint PRIMARY KEY, name varchar, path varchar, namespace_id bigint, creator_id bigint,
	visibility_level integer DEFAULT 0, archived boolean DEFAULT false, pending_delete boolean DEFAULT false,
	created_at timestamptz DEFAULT now(), updated_at timestamptz DEFAULT now()
);
CREATE TABLE public.routes (
	id bigint PRIMARY KEY, source_id bigint, source_type varchar, path varchar, name varchar
);
CREATE TABLE public.environments (
	id bigint PRIMARY KEY, project_id bigint, name varchar, external_url varchar, tier smallint DEFAULT 0, state varchar, slug varchar
);
CREATE TABLE public.events (
	id bigint PRIMARY KEY, project_id bigint, author_id bigint, action smallint,
	target_type varchar, target_id bigint, group_id bigint, created_at timestamptz DEFAULT now()
);
CREATE TABLE public.push_event_payloads (
	event_id bigint PRIMARY KEY, commit_count bigint, action smallint, ref_type smallint,
	commit_from bytea, commit_to bytea, ref text, commit_title varchar
);
CREATE TABLE public.p_ci_pipelines (
	id bigint NOT NULL, partition_id bigint NOT NULL, project_id bigint, user_id bigint,
	ref varchar, sha varchar, before_sha varchar, tag boolean DEFAULT false, status varchar,
	source smallint DEFAULT 1, duration integer DEFAULT 0, protected boolean DEFAULT false,
	failure_reason integer DEFAULT 0, merge_request_id bigint, yaml_errors text,
	created_at timestamptz DEFAULT now(), updated_at timestamptz DEFAULT now(), finished_at timestamptz,
	PRIMARY KEY (id, partition_id)
) PARTITION BY LIST (partition_id);
CREATE TABLE public.ci_pipelines_p100 PARTITION OF public.p_ci_pipelines FOR VALUES IN (100);
CREATE TABLE public.ci_refs (
	id bigint PRIMARY KEY, project_id bigint, status smallint DEFAULT 0, ref_path text
);
CREATE TABLE public.deployments (
	id bigint PRIMARY KEY, iid integer, project_id bigint, environment_id bigint, user_id bigint,
	ref varchar, sha varchar, tag boolean DEFAULT false, status smallint DEFAULT 0,
	finished_at timestamptz, created_at timestamptz DEFAULT now(), updated_at timestamptz DEFAULT now()
);
`
	if _, err := adminConn.Exec(ctx, schemaSQL); err != nil {
		t.Fatalf("create crash-test schema: %v", err)
	}

	tables := map[string]bool{
		"users": true, "namespaces": true, "projects": true, "routes": true,
		"environments": true, "events": true, "push_event_payloads": true,
		"p_ci_pipelines": true, "ci_refs": true, "deployments": true,
	}
	var specs []pgcdc.TableSpec
	for _, s := range pgcdc.TableSpecs() {
		if tables[s.Name] {
			specs = append(specs, s)
		}
	}
	bootSQL := pgcdc.RenderBootstrapSQLForSpecs("gitlab_stream", "gitlab_stream_events", specs)
	if _, err := adminConn.Exec(ctx, bootSQL); err != nil {
		t.Fatalf("apply bootstrap SQL: %v", err)
	}

	// Seed baseline rows in non-terminal / passing initial states.
	seedSQL := `
INSERT INTO public.users (id, username, name, user_type) VALUES (2, 'alice', 'Alice', 0);
INSERT INTO public.namespaces (id, name, path, type) VALUES (10, 'Acme', 'acme', 'Group');
INSERT INTO public.projects (id, name, path, namespace_id) VALUES (14, 'API', 'api', 10);
INSERT INTO public.routes (id, source_id, source_type, path, name) VALUES (1, 14, 'Project', 'acme/api', 'Acme / API');
INSERT INTO public.environments (id, project_id, name, external_url, tier) VALUES (3, 14, 'production', 'https://api.example.com', 0);
INSERT INTO public.p_ci_pipelines (id, partition_id, project_id, user_id, ref, sha, status) VALUES (800, 100, 14, 2, 'main', 'deadbeef', 'running');
INSERT INTO public.ci_refs (id, project_id, status, ref_path) VALUES (1, 14, 1, 'refs/heads/main');
INSERT INTO public.deployments (id, iid, project_id, environment_id, user_id, ref, sha, status) VALUES (70, 5, 14, 3, 2, 'main', 'deadbeef', 1);
`
	if _, err := adminConn.Exec(ctx, seedSQL); err != nil {
		t.Fatalf("seed crash-test rows: %v", err)
	}

	roleDSN := fmt.Sprintf("postgres://gitlab_stream@127.0.0.1:%d/postgres?sslmode=disable", pgPort)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	m := metrics.New()

	natsCfg := config.Defaults().NATS
	natsCfg.URL = natsURL
	natsCfg.StreamName = "GITLAB"
	natsCfg.SubjectPrefix = "gitlab"
	natsCfg.Replicas = 1

	natsSink, err := sink.NewNATSSink(ctx, natsCfg, m, logger)
	if err != nil {
		t.Fatalf("NewNATSSink: %v", err)
	}
	defer func() { _ = natsSink.Close() }()

	pgCfg := config.Defaults().Postgres
	pgCfg.DSN = roleDSN
	pgCfg.Publication = "gitlab_stream_events"
	pgCfg.SlotName = "gitlab_stream"
	pgCfg.StatusInterval = config.Duration{Duration: 250 * time.Millisecond}
	emitCfg := config.Defaults().Emit

	startConsumer := func(afterBootstrap func(*cache.Store)) (*cache.Store, *pgcdc.Consumer, context.CancelFunc, chan error) {
		roleConn, err := pgx.Connect(ctx, roleDSN)
		if err != nil {
			t.Fatalf("connect role for bootstrap: %v", err)
		}
		store := cache.NewStore(1000, m)
		if err := pgcdc.BootstrapCache(ctx, roleConn, store, 1000, logger); err != nil {
			t.Fatalf("BootstrapCache: %v", err)
		}
		_ = roleConn.Close(ctx)
		if afterBootstrap != nil {
			afterBootstrap(store)
		}

		norm := normalize.New("https://gitlab.example.com", "gitlab", emitCfg, store, m)
		cons := pgcdc.NewConsumer(pgCfg, emitCfg, norm, norm, nil, natsSink, m, logger)
		cCtx, cCancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- cons.Run(cCtx) }()

		deadline := time.Now().Add(10 * time.Second)
		for !cons.Ready() && time.Now().Before(deadline) {
			time.Sleep(50 * time.Millisecond)
		}
		if !cons.Ready() {
			t.Fatal("consumer did not become ready")
		}
		return store, cons, cCancel, done
	}

	// Step 1: Consumer 1 creates slot, processes a marker push event, advances confirmed_flush_lsn, then stops.
	_, cons1, cancel1, done1 := startConsumer(nil)
	if _, err := adminConn.Exec(ctx, `
		BEGIN;
		INSERT INTO public.events (id, project_id, author_id, action) VALUES (1, 14, 2, 5);
		INSERT INTO public.push_event_payloads (event_id, commit_count, action, ref_type, commit_to, ref, commit_title)
		VALUES (1, 1, 2, 0, E'\\xabcd', 'main', 'before crash');
		COMMIT;
	`); err != nil {
		t.Fatalf("insert marker push: %v", err)
	}
	waitFlush := time.Now().Add(5 * time.Second)
	for cons1.FlushedLSN() == 0 && time.Now().Before(waitFlush) {
		time.Sleep(50 * time.Millisecond)
	}
	// Give PG a brief moment to persist StandbyStatusUpdate confirmed_flush_lsn before crashing.
	time.Sleep(200 * time.Millisecond)
	cancel1()
	if err := <-done1; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("unexpected consumer1 shutdown error: %v", err)
	}

	// Step 2: While gitlab-stream is DOWN, execute pipeline, branch health, and deployment transitions!
	if _, err := adminConn.Exec(ctx, `
		BEGIN;
		UPDATE public.p_ci_pipelines SET status = 'failed', finished_at = now() WHERE id = 800 AND partition_id = 100;
		UPDATE public.ci_refs SET status = 4 WHERE id = 1;
		UPDATE public.deployments SET status = 2, finished_at = now() WHERE id = 70;
		COMMIT;
	`); err != nil {
		t.Fatalf("execute offline transitions: %v", err)
	}

	// Step 3: Consumer 2 cold-starts and runs BootstrapCache AFTER the transitions already landed in PG.
	_, cons2, cancel2, done2 := startConsumer(func(store2 *cache.Store) {
		if store2.BootstrapLSN() == 0 {
			t.Fatal("expected BootstrapCache to record non-zero BootstrapLSN")
		}
		if p, ok, fromBoot := store2.Pipelines.GetWithOrigin(800); !ok || !fromBoot || p.Status != "failed" {
			t.Fatalf("expected cold bootstrap to see post-crash pipeline failed state, got ok=%v fromBoot=%v state=%+v", ok, fromBoot, p)
		}
	})

	// Step 4: Verify all three replayed state-change events arrived on JetStream!
	nc, err := nats.Connect(natsURL)
	if err != nil {
		t.Fatalf("connect NATS verifier: %v", err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("jetstream verifier: %v", err)
	}
	stream, err := js.Stream(ctx, "GITLAB")
	if err != nil {
		t.Fatalf("get GITLAB stream: %v", err)
	}
	vCons, err := stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
		AckPolicy:     jetstream.AckExplicitPolicy,
		DeliverPolicy: jetstream.DeliverAllPolicy,
	})
	if err != nil {
		t.Fatalf("create verifier consumer: %v", err)
	}

	want := map[string]int{
		"gitlab.acme.api.pipeline.failed":    0,
		"gitlab.acme.api.ref.broken":         0,
		"gitlab.acme.api.deployment.success": 0,
	}
	deadline := time.Now().Add(15 * time.Second)
	for (want["gitlab.acme.api.pipeline.failed"] == 0 ||
		want["gitlab.acme.api.ref.broken"] == 0 ||
		want["gitlab.acme.api.deployment.success"] == 0) && time.Now().Before(deadline) {
		batch, err := vCons.Fetch(16, jetstream.FetchMaxWait(500*time.Millisecond))
		if err != nil {
			continue
		}
		for msg := range batch.Messages() {
			_ = msg.Ack()
			if _, ok := want[msg.Subject()]; ok {
				want[msg.Subject()]++
			}
		}
	}
	for subj, count := range want {
		if count != 1 {
			t.Errorf("subject %q count = %d, want 1", subj, count)
		}
	}

	// Step 5: Execute a post-catch-up unchanged_state churn update (FinalLSN > BootstrapLSN)
	// and verify NO duplicate pipeline.failed is emitted!
	flushedBefore := cons2.FlushedLSN()
	if _, err := adminConn.Exec(ctx, `UPDATE public.p_ci_pipelines SET updated_at = now() WHERE id = 800 AND partition_id = 100;`); err != nil {
		t.Fatalf("execute churn update: %v", err)
	}
	churnWait := time.Now().Add(5 * time.Second)
	for cons2.FlushedLSN() <= flushedBefore && time.Now().Before(churnWait) {
		time.Sleep(50 * time.Millisecond)
	}
	if batch, err := vCons.Fetch(8, jetstream.FetchMaxWait(300*time.Millisecond)); err == nil {
		for msg := range batch.Messages() {
			_ = msg.Ack()
			if msg.Subject() == "gitlab.acme.api.pipeline.failed" {
				t.Fatalf("unexpected duplicate pipeline.failed emitted on post-catch-up updated_at churn")
			}
		}
	}

	cancel2()
	if err := <-done2; err != nil && !errors.Is(err, context.Canceled) {
		t.Errorf("unexpected consumer2 shutdown error: %v", err)
	}
}

type testRefresher struct {
	dsn    string
	store  *cache.Store
	logger *slog.Logger
}

func (r testRefresher) Refresh(ctx context.Context) error {
	conn, err := pgx.Connect(ctx, r.dsn)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close(ctx) }()
	return pgcdc.BootstrapCache(ctx, conn, r.store, 1000, r.logger)
}

// TestDeferredBootstrapOnLatePGConnect verifies that if gitlab-stream starts before PostgreSQL
// is ready (cold cache at startup), Consumer automatically runs BootstrapCache once PG connects
// before streaming WAL — so events resolve full project paths and actor usernames instead of
// falling back to "project-<id>" with a cold cache.
func TestDeferredBootstrapOnLatePGConnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	natsURL := startNATS(t)
	adminDSN, pgPort := startPostgres17(t)

	adminConn, err := pgx.Connect(ctx, adminDSN)
	if err != nil {
		t.Fatalf("connect PG admin: %v", err)
	}
	defer func() { _ = adminConn.Close(ctx) }()

	schemaSQL := `
CREATE TABLE public.users (
	id bigint PRIMARY KEY, username varchar, name varchar, user_type smallint DEFAULT 0,
	state varchar DEFAULT 'active', admin boolean DEFAULT false, external boolean DEFAULT false,
	updated_at timestamptz DEFAULT now()
);
CREATE TABLE public.namespaces (
	id bigint PRIMARY KEY, name varchar, path varchar, type varchar, parent_id bigint,
	visibility_level integer DEFAULT 0, owner_id bigint, created_at timestamptz DEFAULT now(), updated_at timestamptz DEFAULT now()
);
CREATE TABLE public.projects (
	id bigint PRIMARY KEY, name varchar, path varchar, namespace_id bigint, creator_id bigint,
	visibility_level integer DEFAULT 0, archived boolean DEFAULT false, pending_delete boolean DEFAULT false,
	created_at timestamptz DEFAULT now(), updated_at timestamptz DEFAULT now()
);
CREATE TABLE public.routes (
	id bigint PRIMARY KEY, source_id bigint, source_type varchar, path varchar, name varchar
);
CREATE TABLE public.events (
	id bigint PRIMARY KEY, project_id bigint, author_id bigint, action smallint,
	target_type varchar, target_id bigint, group_id bigint, created_at timestamptz DEFAULT now()
);
CREATE TABLE public.push_event_payloads (
	event_id bigint PRIMARY KEY, commit_count bigint, action smallint, ref_type smallint,
	commit_from bytea, commit_to bytea, ref text, commit_title varchar
);
`
	if _, err := adminConn.Exec(ctx, schemaSQL); err != nil {
		t.Fatalf("create schema: %v", err)
	}
	tables := map[string]bool{
		"users": true, "namespaces": true, "projects": true, "routes": true,
		"events": true, "push_event_payloads": true,
	}
	var specs []pgcdc.TableSpec
	for _, s := range pgcdc.TableSpecs() {
		if tables[s.Name] {
			specs = append(specs, s)
		}
	}
	if _, err := adminConn.Exec(ctx, pgcdc.RenderBootstrapSQLForSpecs("gitlab_stream", "gitlab_stream_events", specs)); err != nil {
		t.Fatalf("bootstrap SQL: %v", err)
	}
	if _, err := adminConn.Exec(ctx, `
		INSERT INTO public.users (id, username, name, user_type) VALUES (2, 'alice', 'Alice', 0);
		INSERT INTO public.namespaces (id, name, path, type) VALUES (10, 'Acme', 'acme', 'Group');
		INSERT INTO public.projects (id, name, path, namespace_id) VALUES (14, 'API', 'api', 10);
		INSERT INTO public.routes (id, source_id, source_type, path, name) VALUES (1, 14, 'Project', 'acme/api', 'Acme / API');
	`); err != nil {
		t.Fatalf("seed rows: %v", err)
	}

	roleDSN := fmt.Sprintf("postgres://gitlab_stream@127.0.0.1:%d/postgres?sslmode=disable", pgPort)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	m := metrics.New()

	natsCfg := config.Defaults().NATS
	natsCfg.URL = natsURL
	natsCfg.StreamName = "GITLAB"
	natsCfg.SubjectPrefix = "gitlab"
	natsCfg.Replicas = 1
	natsSink, err := sink.NewNATSSink(ctx, natsCfg, m, logger)
	if err != nil {
		t.Fatalf("NewNATSSink: %v", err)
	}
	defer func() { _ = natsSink.Close() }()

	// Intentionally start with a completely empty cold cache (do NOT call BootstrapCache beforehand).
	store := cache.NewStore(1000, m)
	pgCfg := config.Defaults().Postgres
	pgCfg.DSN = roleDSN
	pgCfg.Publication = "gitlab_stream_events"
	pgCfg.SlotName = "gitlab_stream"
	pgCfg.StatusInterval = config.Duration{Duration: 250 * time.Millisecond}

	emitCfg := config.Defaults().Emit
	norm := normalize.New("https://gitlab.example.com", "gitlab", emitCfg, store, m)
	cons := pgcdc.NewConsumer(
		pgCfg,
		emitCfg,
		norm,
		norm,
		testRefresher{dsn: roleDSN, store: store, logger: logger},
		natsSink,
		m,
		logger,
	)

	cCtx, cCancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- cons.Run(cCtx) }()

	deadline := time.Now().Add(10 * time.Second)
	for !cons.Ready() && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if !cons.Ready() {
		t.Fatal("consumer did not become ready")
	}
	if !cons.CacheBootstrapped() {
		t.Fatal("expected Consumer to complete deferred cache bootstrap before Ready")
	}

	if _, err := adminConn.Exec(ctx, `
		BEGIN;
		INSERT INTO public.events (id, project_id, author_id, action) VALUES (99, 14, 2, 5);
		INSERT INTO public.push_event_payloads (event_id, commit_count, action, ref_type, commit_to, ref, commit_title)
		VALUES (99, 1, 2, 0, E'\\xdeadbeef', 'main', 'warm cache verified');
		COMMIT;
	`); err != nil {
		t.Fatalf("insert push: %v", err)
	}

	nc, err := nats.Connect(natsURL)
	if err != nil {
		t.Fatalf("connect NATS verifier: %v", err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("jetstream verifier: %v", err)
	}
	stream, err := js.Stream(ctx, "GITLAB")
	if err != nil {
		t.Fatalf("get GITLAB stream: %v", err)
	}
	vCons, err := stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
		AckPolicy:     jetstream.AckExplicitPolicy,
		DeliverPolicy: jetstream.DeliverAllPolicy,
	})
	if err != nil {
		t.Fatalf("create verifier consumer: %v", err)
	}

	var gotEvent event.Envelope
	var gotSubj string
	waitEnd := time.Now().Add(10 * time.Second)
	for gotSubj == "" && time.Now().Before(waitEnd) {
		batch, err := vCons.Fetch(8, jetstream.FetchMaxWait(500*time.Millisecond))
		if err != nil {
			continue
		}
		for msg := range batch.Messages() {
			_ = msg.Ack()
			gotSubj = msg.Subject()
			if err := json.Unmarshal(msg.Data(), &gotEvent); err != nil {
				t.Fatalf("unmarshal event: %v", err)
			}
		}
	}
	if gotSubj != "gitlab.acme.api.git.push" {
		t.Fatalf("got subject %q, want gitlab.acme.api.git.push (cold cache would have emitted project-14)", gotSubj)
	}
	actorMap, _ := gotEvent.Data["actor"].(map[string]any)
	if actorMap == nil || actorMap["username"] != "alice" {
		t.Fatalf("expected resolved actor username 'alice' from deferred bootstrap, got %+v", gotEvent.Data["actor"])
	}

	cCancel()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		t.Errorf("unexpected consumer shutdown error: %v", err)
	}
}
