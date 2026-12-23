# `gitlab-jetstream` — Architecture & Specification

> **Status:** Draft design specification
> **Language:** Go (static single binary, MIT license)
> **Compatibility:** GitLab CE/EE `17.x`–`19.x` on PostgreSQL `15+` (verified against GitLab `19.6.2` / PostgreSQL `17.12`)

---

## 1. Problem & Vision

Self-hosted GitLab instances expose fragmented, brittle event primitives:
- **No Group Webhooks in GitLab CE** — downstream integrations must manage per-project webhooks and tokens across every repository.
- **Incomplete System Hooks** — miss pipelines, job failures, MR review states, approvals, comments, Terraform state changes, package publishes, and granular security mutations.
- **Fire-and-forget HTTP delivery** — silent circuit-breaking after consecutive failures, no durable replay, no consumer groups, no subject wildcard filtering, and inconsistent JSON payloads.
- **Limited audit streaming in CE** — security-critical mutations (PAT usage from new IPs, cross-project `CI_JOB_TOKEN` access, branch protection weakening, runner registration, auth events) stay inside PostgreSQL.

GitLab's own `siphon` project validated **Go + PostgreSQL logical replication (`pgoutput`) → NATS JetStream** for mirroring raw tables into ClickHouse for analytics. **`gitlab-jetstream`** sits one layer higher as a **semantic domain event bus**:

1. Reads GitLab's existing PostgreSQL WAL (`pgoutput`) with **zero triggers, zero schema modifications, and zero secret leakage** (using PostgreSQL 15+ publication column lists inside Postgres).
2. Receives GitLab Container Registry notifications (`/registry`) on the same binary for Docker/OCI image and Helm chart pushes.
3. Normalizes raw mutations into **developer workflow events + security audit events** formatted as standard **CNCF CloudEvents 1.0 JSON** on **NATS JetStream**.
4. Stays lightweight, self-contained, and zero-lock-in: any consumer (CI automation, search indexers, SIEMs, analytics sinks, AI agents, workflow engines) subscribes independently using JetStream durable pull consumers and wildcard subjects.

---

## 2. System Architecture

```mermaid
flowchart LR
    subgraph GitLabHost["GitLab Host / Pod"]
        PG["GitLab PostgreSQL 15+\nwal_level=logical · max_slot_wal_keep_size=2GB\nColumn-filtered Publication (zero secrets)\nLoopback only (127.0.0.1:5432)"]
        REG["GitLab Container Registry\nregistry['notifications'] -> 127.0.0.1:9095"]
        GS["gitlab-jetstream (Go)\npglogrepl (pgoutput) + /registry HTTP\nIn-memory metadata & transition cache\n/metrics · /healthz · /readyz"]
        PG -- "pgoutput WAL\n(127.0.0.1:5432)" --> GS
        REG -- "HTTP POST\n(127.0.0.1:9095)" --> GS
    end

    subgraph Bus["NATS JetStream"]
        NATS["Stream: GITLAB (gitlab.>)\nCloudEvents 1.0 JSON\nPubAck-gated LSN · Nats-Msg-Id dedup"]
    end

    subgraph Consumers["Downstream Consumers (Independent Durable Pull Consumers)"]
        C1["Analytics / Change Ledger"]
        C2["Code Search Indexers"]
        C3["CI / CD & Automation"]
        C4["SIEM / Security Monitoring"]
        C5["Workflow Engines & Agents"]
    end

    GS -- "TLS / Auth" --> NATS
    NATS --> C1 & C2 & C3 & C4 & C5
```

### Design Invariants
- **Zero GitLab DB schema changes:** Uses `REPLICA IDENTITY DEFAULT` on GitLab tables and tracks prior state in a bootstrapped bounded in-memory transition cache. Rails migrations and GitLab upgrades never collide with custom triggers or altered replica identities.
- **No external PG exposure required:** Designed to run as a pod-local or host-local sidecar talking to PostgreSQL on `127.0.0.1:5432` and receiving Registry webhooks on `127.0.0.1:9095`.
- **Secrets never leave PostgreSQL:** PG 15+ publication column lists strip all encrypted credentials, tokens, password hashes, OTP secrets, and multi-MB diff text blobs at the `pgoutput` replication encoder.
- **Deterministic bot-loop prevention:** Every event carries `actor.user_type` and `actor.is_bot` derived directly from GitLab's `users.user_type` (`0 = human`, non-zero = bot/service account).

---

## 3. Canonical CloudEvents 1.0 Envelope & Subject Hierarchy

### 3.1 CloudEvents 1.0 JSON Envelope

Every message published to NATS JetStream conforms to **CNCF CloudEvents 1.0** (structured content mode, `application/json`), making it directly interoperable with CloudEvents-native workflow engines and routers without any translation layer:

```json
{
  "specversion": "1.0",
  "id": "gitlab-pg:0/4A2B1C80:3",
  "source": "https://gitlab.example.com",
  "type": "gitlab.mr.merged.v1",
  "subject": "acme/platform/api/merge_requests/21",
  "time": "2026-12-11T13:05:12.418291Z",
  "sequence": 1244339328,
  "datacontenttype": "application/json",
  "data": {
    "actor": {
      "id": 2,
      "username": "alice",
      "name": "Alice",
      "user_type": 0,
      "is_bot": false
    },
    "entity": {
      "kind": "merge_request",
      "id": 1419,
      "iid": 21,
      "project_id": 14,
      "project": "acme/platform/api",
      "group": "acme/platform",
      "url": "https://gitlab.example.com/acme/platform/api/-/merge_requests/21"
    },
    "transition": {
      "from": "opened",
      "to": "merged"
    },
    "title": "fix: widen stale scan window to 30h",
    "source_branch": "fix/stale-window",
    "target_branch": "main",
    "merge_commit_sha": "9e4a1f...",
    "changed_paths": [
      "alerts/scan-stale.yaml"
    ],
    "closes_issues": [812],
    "added_lines": 4,
    "removed_lines": 2,
    "files_count": 1
  }
}
```

Field notes:
- `id` — deterministic idempotency key (`gitlab-pg:<lsn>:<tx_seq>` or `gitlab-reg:<event_id>`), also set as the JetStream `Nats-Msg-Id` header.
- `type` — stable versioned event type (`<prefix>.<domain>.<verb>.v1`).
- `subject` — canonical GitLab resource path (e.g. `acme/platform/api/merge_requests/21`).
- `sequence` — monotonic `int64` sequence (derived from WAL LSN or registry counter).
- `data.actor` — always includes `is_bot` (`users.user_type != 0`).
- `data.transition` — present on state changes (`from`, `to`); absent on pure creation events.

### 3.2 NATS Headers (Every Message)
- `Nats-Msg-Id`: equals `id` — enforces JetStream deduplication.
- `Ce-Specversion`: `"1.0"`
- `Ce-Type`: e.g. `"gitlab.mr.merged.v1"`
- `Ce-Source`: configured GitLab external URL
- `X-GitLab-Domain`: e.g. `"mr"`, `"pipeline"`, `"terraform"`, `"security"`
- `X-GitLab-Verb`: e.g. `"merged"`, `"failed"`, `"state_applied"`, `"new_ip"`
- `X-GitLab-Is-Bot`: `"true"` / `"false"`

### 3.3 NATS Subject Hierarchy

All path tokens are sanitized strictly to `[a-zA-Z0-9_-]` (replacing dots, spaces, slashes, wildcards with `_`) so NATS subject routing is always valid and injection-proof:

| Scope | Subject Pattern | Example |
| --- | --- | --- |
| Project events | `<prefix>.<group...>.<project>.<domain>.<verb>` | `gitlab.acme.platform.api.pipeline.failed` |
| Group events | `<prefix>.<group...>.group.<domain>.<verb>` | `gitlab.acme.platform.group.member.added` |
| Security stream | `<prefix>.security.<entity>.<verb>` | `gitlab.security.pat.new_ip` |
| Admin / instance | `<prefix>.admin.<entity>.<verb>` | `gitlab.admin.runner.registered` |
| Bridge health | `<prefix>.admin.stream.<verb>` | `gitlab.admin.stream.slot_reset` |

Wildcard subscription examples:
- `gitlab.acme.>` — every event under group `acme/`
- `gitlab.>.pipeline.failed` — every failed pipeline across all repositories
- `gitlab.acme.ops.incidents.issue.>` — all issue lifecycle changes in one project
- `gitlab.security.>` — all security/zero-trust events
- `gitlab.>.terraform.>` — every Terraform state apply/lock across all repositories

### 3.4 Default JetStream Stream Configuration
- **Stream name:** `GITLAB` (configurable via `nats.stream_name`)
- **Subjects:** `["<prefix>.>"]`
- **Storage:** `File`
- **Replicas:** configurable (default `1`; `3` recommended for clustered NATS)
- **Retention:** `Limits` (`MaxAge: 30d`, `MaxBytes: 4GiB`, `Discard: Old`)
- **Duplicate window:** `5m` (`Nats-Msg-Id` deduplication across reconnects/restarts)

---

## 4. Complete Event Catalog (Verified Against GitLab `19.6.2` / PG `17.12`)

### Domain 1: Code & Git
| Subject Suffix | Source Table(s) | Trigger | Key `data` Fields |
| --- | --- | --- | --- |
| `.git.push` | `events` (`action=5`) + `push_event_payloads` (`ref_type=0, action!=1`) | `INSERT` on `push_event_payloads` | `ref`, `before_sha`, `after_sha` (hex decoded from `bytea`), `commit_count`, `commit_title`, `created` (`action=0`) |
| `.git.branch_deleted` | `push_event_payloads` (`ref_type=0, action=1`) | `INSERT` | `ref`, `before_sha` |
| `.git.tag` | `push_event_payloads` (`ref_type=1, action!=1`) | `INSERT` | `ref`, `after_sha`, `commit_title` |
| `.git.tag_deleted` | `push_event_payloads` (`ref_type=1, action=1`) | `INSERT` | `ref`, `before_sha` |

### Domain 2: Merge Requests, Diffs & Reviews
| Subject Suffix | Source Table(s) | Trigger | Key `data` Fields |
| --- | --- | --- | --- |
| `.mr.opened` | `merge_requests` | `INSERT` | `title`, `source_branch`, `target_branch`, `draft`, `squash`, `changed_paths`, `closes_issues` |
| `.mr.synchronized` | `merge_request_diffs` + `merge_request_diff_files` | `INSERT` on `merge_request_diffs` (`diff_type=1`, non-initial) | `head_commit_sha`, `base_commit_sha`, `commits_count`, `files_count`, `changed_paths` (`new_path`, `old_path`, `new_file`, `deleted_file`, `renamed_file`) |
| `.mr.ready` / `.mr.drafted` | `merge_requests` | `UPDATE` where `draft` flips | `transition`, `title`, `source_branch`, `target_branch` |
| `.mr.edited` | `merge_requests` | `UPDATE` where `title` or `target_branch` changes and `draft` does not | `title`, `source_branch`, `target_branch` |
| `.mr.merged` | `resource_state_events` (`state=3`) + `merge_requests` + `merge_request_metrics` + `merge_requests_closing_issues` | Append-only state event | `merge_commit_sha`, `source_branch`, `target_branch`, `added_lines`, `removed_lines`, `commits_count`, `closes_issues` |
| `.mr.closed` / `.mr.reopened` | `resource_state_events` (`state=2` / `1`) | Append-only state event | `title`, `source_branch`, `target_branch`, `source_commit` |
| `.mr.approved` / `.mr.unapproved` | `approvals` | `INSERT` / `DELETE` | `mr_iid`, `title`, `patch_id_sha` |
| `.mr.changes_requested` / `.mr.reviewer_assigned` | `merge_request_reviewers` | `INSERT` / `UPDATE` on `state` change | `reviewer`, `transition` |
| `.mr.labeled` / `.mr.unlabeled` | `resource_label_events` (`merge_request_id IS NOT NULL`) | `INSERT` (`action=1` add / `2` remove) | `label` (`title`, `color`), exact `actor` who changed the label |

### Domain 3: Issues, Discussions & Mentions
| Subject Suffix | Source Table(s) | Trigger | Key `data` Fields |
| --- | --- | --- | --- |
| `.issue.opened` | `issues` | `INSERT` | `title`, `confidential`, `work_item_type_id` |
| `.issue.closed` / `.issue.reopened` | `resource_state_events` (`issue_id IS NOT NULL`) | `INSERT` | `title`, `source_commit`, `source_merge_request_id` |
| `.issue.labeled` / `.issue.unlabeled` | `resource_label_events` (`issue_id IS NOT NULL`) | `INSERT` | `label` (`title`, `color`), exact `actor` |
| `.note.created` | `notes` + `system_note_metadata` + `*_user_mentions` | `INSERT` | `noteable_type`, `noteable_iid`, `discussion_id`, `system`, `system_action`, `confidential`, `internal`, `body_preview` (UTF-8 capped at `max_note_body_bytes`), `mentions` (resolved usernames/groups from `*_user_mentions`) |
| `.note.resolved` | `notes` | `UPDATE` where `resolved_at` transitions `NULL → non-NULL` | `discussion_id`, `noteable_type`, `noteable_iid`, `resolved_by` |

### Domain 4: CI/CD Pipelines, Ref Health, Jobs & Test Failures
| Subject Suffix | Source Table(s) | Trigger | Key `data` Fields |
| --- | --- | --- | --- |
| `.pipeline.<success\|failed\|canceled\|manual>` | `p_ci_pipelines` (`publish_via_partition_root=true`) | `UPDATE`/`INSERT` on terminal status transition (drops `created`/`pending`/`running` noise by default) | `ref`, `sha`, `before_sha`, `tag`, `source`, `duration`, `protected`, `failure_reason`, `merge_request_id`, `yaml_errors` (capped 512B) |
| `.ref.broken` / `.ref.recovered` | `ci_refs` | `UPDATE` where `status` flips between failing and passing | `ref_path` (e.g. `refs/heads/main`), `transition` |
| `.job.failed` / `.job.succeeded` / `.job.canceled` | `p_ci_builds` (column-filtered to strip `token_encrypted`, terminal status filtered in Go to preserve `REPLICA IDENTITY DEFAULT`, togglable via `emit.include_jobs`) | Terminal job state | `name`, `stage_idx`, `ref`, `pipeline_id`, `exit_code`, `failure_reason`, `allow_failure`, `retried`, `runner_id`, `queue_wait_sec`, `duration_sec` |
| `.test.failed` | `ci_unit_test_failures` + `ci_unit_tests` | `INSERT` | `suite_name`, `test_name`, `key_hash`, `build_id`, `failed_at` |
| `.deployment.<success\|failed\|canceled>` | `deployments` + `environments` | `UPDATE` on terminal status transition | `environment`, `tier`, `ref`, `sha`, `tag`, `external_url` |

### Domain 5: Terraform State, Artifacts, Mirrors & Kubernetes Agent (KAS)
| Subject Suffix | Source Table(s) / Input | Trigger | Key `data` Fields |
| --- | --- | --- | --- |
| `.terraform.state_applied` | `terraform_state_versions` + `terraform_states` | `INSERT` | `state_name`, `version`, `ci_build_id`, `verification_state`, `is_encrypted` |
| `.terraform.state_locked` / `.state_unlocked` | `terraform_states` | `UPDATE` where `lock_xid` toggles | `state_name`, `lock_xid`, `locked_at` |
| `.registry.push` / `.registry.delete` | HTTP `POST /registry` (GitLab Registry notifications) | Bearer-verified webhook (`push`/`delete` only; drops `pull`) | `repository`, `tag`, `digest`, `media_type`, `size` |
| `.package.published` / `.helm.published` | `packages_packages` + `packages_package_files` + `packages_helm_file_metadata` | `INSERT` / status → default | `package_type`, `name`, `version`, `file_name`, `size`, `sha256`, `helm_channel`, `helm_metadata` |
| `.release.created` | `releases` | `INSERT` | `tag`, `name`, `sha`, `released_at` |
| `.mirror.failed` / `.mirror.synced` | `remote_mirrors` | `UPDATE` on `update_status` transition | `remote_name`, `update_status`, `last_error`, `only_protected_branches` (no credentials) |
| `.kas.event` | `agent_activity_events` | `INSERT` | `agent_id`, `kind`, `level`, `detail` |

### Domain 6: Security & Admin Audit Stream (CE-Compatible)
| Subject | Source Table(s) | Trigger | Key `data` Fields |
| --- | --- | --- | --- |
| `<prefix>.security.pat.created` / `.revoked` | `personal_access_tokens` | `INSERT` / `revoked` flip | `name`, `scopes`, `expires_at`, `impersonation`, `sudo`, `user` (no digest) |
| `<prefix>.security.pat.new_ip` | `personal_access_token_last_used_ips` | `INSERT` | `pat_id`, `pat_name`, `user`, `ip_address` |
| `<prefix>.security.oauth_token.created` / `.revoked` | `oauth_access_tokens` | `INSERT` / `revoked_at` set | `application_id`, `scopes`, `user` (no token) |
| `<prefix>.security.auth.<success\|failed>` | `authentication_events` | `INSERT` | `user_name`, `provider`, `ip_address`, `result` |
| `<prefix>.security.job_token.cross_project` | `ci_job_token_authorizations` | `INSERT` / `UPDATE` | `origin_project`, `accessed_project`, `job_token_policies` |
| `<prefix>.security.commit.signature` | `gpg_signatures` | `INSERT` / `UPDATE` on `verification_status` | `commit_sha`, `verification_status`, `committer_email`, `gpg_key_primary_keyid` |
| `<prefix>.security.key.created` / `.deleted` | `keys` | `INSERT` / `DELETE` | `title`, `type`, `usage_type`, `fingerprint_sha256`, `expires_at` |
| `<prefix>.security.kas_token.created` / `.revoked` | `cluster_agent_tokens` | `INSERT` / `status` change | `agent_id`, `name`, `status` (no token) |
| `<prefix>.admin.member.<added\|updated\|removed>` | `members` | `INSERT` / `access_level` change / `DELETE` | `source_type`, `source_path`, `target_user`, `access_level`, `role_name`, `expires_at` |
| `<prefix>.admin.protection.<created\|updated\|deleted>` | `protected_branches` + `protected_branch_{push,merge}_access_levels` | `INSERT` / `UPDATE` / `DELETE` | `branch_pattern`, `allow_force_push`, `code_owner_approval_required`, `access_level` |
| `<prefix>.admin.ci_variable.<created\|updated\|deleted>` | `ci_variables` + `ci_group_variables` | `INSERT` / `UPDATE` / `DELETE` | `key`, `environment_scope`, `protected`, `masked`, `hidden` (no value) |
| `<prefix>.admin.web_hook.<created\|updated\|deleted>` | `web_hooks` | `INSERT` / `UPDATE` / `DELETE` | `type`, `name`, enabled event flags (no URL/token) |
| `<prefix>.admin.ci_settings.updated` | `project_settings` + `project_ci_cd_settings` | `UPDATE` on security-relevant toggles | `allow_merge_without_pipeline`, `job_token_scope_enabled`, `runner_registration_enabled`, `protect_merge_request_pipelines`, `merge_trains_enabled` |
| `<prefix>.admin.project.<created\|updated\|deleted>` | `projects` | `INSERT` / `archived`/`visibility_level`/`pending_delete` flip / `DELETE` | `path`, `visibility_level`, `archived`, `pending_delete` |
| `<prefix>.admin.project.updated` | `routes` | `UPDATE` where a project's full path changes: it, or a group above it, was renamed or transferred | the same, and `previous_path` |
| `<prefix>.admin.group.<created\|deleted>` | `namespaces` (`type='Group'`) | `INSERT` / `DELETE` | `path`, `visibility_level`, `parent_id` |
| `<prefix>.admin.runner.<registered\|updated\|deleted>` | `instance_type_ci_runners` + `instance_type_ci_runner_machines` | `INSERT` / `active`/`locked`/`version` change / `DELETE` | `runner_id`, `name`, `active`, `locked`, `version`, `platform`, `architecture`, `executor_type` (no token) |
| `<prefix>.admin.audit.recorded` | `audit_events` (`publish_via_partition_root=true`) | `INSERT` | `author_id`, `entity_id`, `entity_type`, `details` |

---

## 5. PostgreSQL 15+ Publication & Secret-Stripping Contract

### 5.1 Dedicated Least-Privilege Role

```sql
CREATE ROLE gitlab_stream WITH LOGIN REPLICATION PASSWORD '<generated-secret>';
GRANT USAGE ON SCHEMA public TO gitlab_stream;
-- Explicit column-level SELECT grants only on published/cache columns (never SELECT * on users/tokens/variables).
```

### 5.2 Column-Filtered & Row-Filtered Publication

Every table with sensitive or large columns uses an **explicit PG 15+ column allowlist**, so excluded columns never enter the `pgoutput` replication stream:

| Table | Explicitly **Excluded** Columns (Never Replicated) |
| --- | --- |
| `users` | `encrypted_password`, `email`, `reset_password_token`, `confirmation_token`, `unlock_token`, `feed_token`, `incoming_email_token`, `otp_secret`, `encrypted_otp_secret*`, `otp_backup_codes`, `static_object_token_encrypted`, `current_sign_in_ip`, `last_sign_in_ip` |
| `personal_access_tokens` | `token_digest` |
| `oauth_access_tokens` | `token`, `refresh_token` |
| `ci_variables`, `ci_group_variables` | `encrypted_value`, `encrypted_value_salt`, `encrypted_value_iv` |
| `web_hooks` | `encrypted_token*`, `encrypted_url*`, `encrypted_custom_headers*`, `signing_token` |
| `remote_mirrors` | `encrypted_credentials*`, `url` (may contain embedded credentials) |
| `p_ci_builds` | `token_encrypted` (terminal `status` filtered in Go so `REPLICA IDENTITY DEFAULT` stays untouched) |
| `cluster_agent_tokens` | `token_encrypted` |
| `instance_type_ci_runners` | `token_encrypted` |
| `projects`, `namespaces` | `runners_token`, `runners_token_encrypted`, `saml_discovery_token`, `external_webhook_token`, `import_url` |
| `project_settings` | `encrypted_cube_api_key*`, `encrypted_product_analytics_*`, `product_analytics_instrumentation_key` |
| `keys` | `key` (emit only `fingerprint_sha256`, `title`, `type`, `usage_type`, `expires_at`) |
| `merge_request_diff_files` | `diff` (multi-MB patch body — emit only paths & file flags) |
| `notes`, `issues`, `merge_requests`, `releases` | `*_html` rendered caches (large, redundant) |

The publication sets `WITH (publish_via_partition_root = true)` so partitioned tables (`p_ci_pipelines`, `p_ci_builds`, `audit_events`) follow future partitions automatically.

### 5.3 Operational WAL & Upgrade Guardrails (`gitlab.rb`)

```ruby
postgresql['wal_level'] = 'logical'
postgresql['max_replication_slots'] = 4
postgresql['max_wal_senders'] = 4
postgresql['max_slot_wal_keep_size'] = '2GB'
postgresql['listen_address'] = '127.0.0.1'
postgresql['md5_auth_cidr_addresses'] = ['127.0.0.1/32']
```

- **Disk protection:** `max_slot_wal_keep_size = '2GB'` bounds retained WAL if `gitlab-jetstream` is offline for an extended period. On slot invalidation, `gitlab-jetstream` recreates the slot on reconnect, refreshes its metadata cache, increments `gitlab_stream_pg_slot_resets_total`, and publishes `<prefix>.admin.stream.slot_reset`.
- **PostgreSQL major upgrades (`gitlab-ctl pg-upgrade`):** Stop `gitlab-jetstream`, drop slot `gitlab_stream`, run `pg-upgrade`, restart `gitlab-jetstream` (slot auto-recreates on boot).
- **Schema drift guard:** On startup, `gitlab-jetstream` checks `information_schema.columns` against its expected column list, logs any renamed/missing columns, and increments `gitlab_stream_schema_mismatch_total{table,column}`.

---

## 6. Delivery Semantics, Buffering & Security Boundaries

1. **Transaction-atomic publish + LSN commit barrier:**
   - Inside a PG transaction (`BeginMessage` → `Insert`/`Update`/`Delete` → `CommitMessage`), `gitlab-jetstream` buffers normalized CloudEvents in memory (joining intra-transaction pairs like `events` + `push_event_payloads`, `merge_request_diffs` + `merge_request_diff_files`, and `notes` + `system_note_metadata` + `*_user_mentions`).
   - On `CommitMessage`, every CloudEvent is published to NATS JetStream with `Nats-Msg-Id` and awaited for `PubAck`.
   - `StandbyStatusUpdate` advances `flushedLSN` **only after** all `PubAck`s succeed. A crash before `PubAck` causes PG to replay the transaction on reconnect while JetStream deduplicates already-acked messages via `Nats-Msg-Id`.
2. **Noise elimination:**
   - Append-only tables (`resource_state_events`, `resource_label_events`, `push_event_payloads`, `ci_unit_test_failures`, `terraform_state_versions`, `personal_access_token_last_used_ips`, `authentication_events`) emit directly on `INSERT`.
   - Stateful tables (`p_ci_pipelines`, `merge_requests`, `ci_refs`, `deployments`, `remote_mirrors`, `terraform_states`) compare against the bootstrapped bounded in-memory cache and drop unchanged `updated_at` / `lock_version` churn (`gitlab_stream_events_dropped_total{table,reason="unchanged_state"}`).
3. **Untrusted text:**
   - `body_preview`, commit titles, MR titles, and issue titles are user-controlled untrusted text. Consumers triggering privileged automation on `note.created` or `mentions` should enforce an explicit `actor.username` allowlist and `!actor.is_bot` before taking action.

---

## 7. Go Service Design

### 7.1 Repository Layout

```text
gitlab-jetstream/
├── cmd/gitlab-jetstream/main.go        # Subcommands: serve, bootstrap-sql, verify, tail
├── internal/
│   ├── config/                      # YAML + GITLAB_STREAM_* env overrides + validation
│   ├── event/                       # CloudEvents 1.0 envelope, Actor, Entity, Transition, subject sanitizer
│   ├── cache/                       # Bootstrapped bounded metadata & state-transition cache
│   ├── pgcdc/                       # PG 15+ publication contract, schema verifier, pglogrepl consumer
│   ├── normalize/                   # Pure deterministic table-mutation -> []CloudEvent normalizer
│   ├── registry/                    # Bearer-auth OCI/Docker Distribution notification HTTP handler
│   ├── sink/                        # Pluggable Sink interface (NATS JetStream, stdout JSONL)
│   ├── httpapi/                     # /registry, /healthz, /readyz, /metrics
│   └── metrics/                     # Prometheus counters/gauges
├── test/integration/                # Real PostgreSQL 17 + real nats-server -js WAL->JetStream tests
├── Dockerfile                       # Multi-arch CGO_ENABLED=0 static on distroless/static:nonroot
├── flake.nix                        # Go + golangci-lint + go-task + natscli devShell
├── .gitlab-ci.yml                   # validate (go vet + golangci-lint), test -race, integration, build:image
├── config.example.yaml
├── DESIGN.md
├── LICENSE                          # MIT
└── README.md
```

### 7.2 Core Dependencies
- `github.com/jackc/pglogrepl` + `github.com/jackc/pgx/v5` — PG logical replication (`pgoutput`) & bootstrap queries
- `github.com/nats-io/nats.go` — Official NATS + JetStream SDK
- `github.com/prometheus/client_golang` — Prometheus `/metrics`
- `gopkg.in/yaml.v3` — Config parsing
- Stdlib `log/slog`, `net/http`, `crypto/tls`, `crypto/subtle`

### 7.3 CLI Subcommands
- `gitlab-jetstream serve --config /etc/gitlab-jetstream/config.yaml` — runs PG CDC + Registry HTTP receiver + metrics/health server.
- `gitlab-jetstream bootstrap-sql --role gitlab_stream --publication gitlab_stream_events` — prints exact idempotent PG 15+ SQL (least-privilege role, column-level grants, column/row-filtered publication).
- `gitlab-jetstream verify --config ...` — one-shot preflight verifying PG `wal_level=logical`, slot permissions, schema compatibility across all tables, and NATS TLS/auth/stream reachability.
- `gitlab-jetstream tail --config ... "gitlab.>"` — live colorized JetStream event viewer for operators and debugging.

### 7.4 Prometheus Metrics (`/metrics`)
- `gitlab_stream_events_published_total{source,domain,verb}`
- `gitlab_stream_events_dropped_total{table,reason}`
- `gitlab_stream_publish_errors_total{source}`
- `gitlab_stream_pg_connected` (`0`/`1`) & `gitlab_stream_nats_connected` (`0`/`1`)
- `gitlab_stream_pg_wal_lag_bytes` & `gitlab_stream_pg_flushed_lsn`
- `gitlab_stream_pg_reconnects_total` & `gitlab_stream_pg_slot_resets_total`
- `gitlab_stream_schema_mismatch_total{table,column}`
- `gitlab_stream_last_event_timestamp_seconds`
- `gitlab_stream_cache_entities{kind}`

### 7.5 Testing Strategy
- **Unit tests (`go test -race ./...`):** 100% offline, covering every domain table, transition deduplication, intra-transaction joins (`events`+`push_event_payloads`, `merge_request_diffs`+`merge_request_diff_files`, `notes`+`system_note_metadata`+`*_user_mentions`), Registry webhook auth/parsing, subject sanitization, and a strict invariant test verifying no excluded secret column ever appears in the publication SQL or emitted JSON.
- **Integration tests (`test/integration/`):** Real PostgreSQL 17 (`wal_level=logical`) + real `nats-server -js`, executing synthetic GitLab table mutations and asserting end-to-end `pgoutput` → JetStream CloudEvents 1.0 delivery, LSN flush ordering, and `Nats-Msg-Id` deduplication.
