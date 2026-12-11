# `gitlab-stream` — Unified GitLab Event Stream Architecture & Specification

> **Status:** Draft design specification (ready for review before implementation)
> **Scope:** Open-source Go service (`so/gitlab-stream`, MIT) + Aether shared NATS JetStream fabric (`so/aether/aether`)
> **Verified against:** Live GitLab CE `19.6.2` on PostgreSQL `17.12` (`10.0.3.7`) and NATS Helm chart `2.15.0`

---

## 1. Problem & Vision

Self-hosted GitLab CE exposes fragmented, brittle event primitives:
- **No Group Webhooks in CE** — every consumer (Cicada, Sourcegull, Inquest, CD) has to manage per-project webhooks and tokens across every repository.
- **Incomplete System Hooks** — miss pipelines, job failures, MR review states, approvals, comments, Terraform applies, package publishes, and granular security mutations.
- **Fire-and-forget HTTP delivery** — silent circuit-breaking after consecutive failures, no durable replay, no consumer groups, no subject wildcard filtering, and inconsistent JSON schemas.
- **No unified audit stream in CE** — security-critical mutations (PAT usage from new IPs, cross-project `CI_JOB_TOKEN` access, branch protection weakening, runner registration, OIDC auth events) stay buried in Postgres.

GitLab's own analytics team validated **Go + PostgreSQL logical replication (`pgoutput`) → NATS JetStream** with `gitlab-org/analytics-section/siphon`, but Siphon is a *raw database table mirror* for BI analytics into ClickHouse.

**`gitlab-stream`** sits one layer higher as a **semantic domain event bus**:
1. Reads GitLab's existing PostgreSQL WAL (`pgoutput`) with **zero triggers, zero schema modifications, and zero secret leakage** (using PG 17 column-list filtering inside Postgres).
2. Receives GitLab Container Registry notifications (`/registry`) on the same loopback binary for Docker/OCI and Helm chart pushes.
3. Normalizes raw mutations into **GitHub-App-grade developer workflow events + Enterprise-grade security audit events** in one clean, versioned JSON envelope on **NATS JetStream**.
4. Stays **100% open-source and generic** in `so/gitlab-stream` (zero Aether strings or infrastructure assumptions), while `so/aether/aether` owns the shared NATS cluster, TLS, credentials, and downstream consumers.

---

## 2. System Architecture

```mermaid
flowchart LR
    subgraph GitLabVM["GitLab VM (10.0.3.7 — rootless gitlab.pod)"]
        PG["GitLab PostgreSQL 17.12\nwal_level=logical · max_slot_wal_keep_size=2GB\nColumn-filtered Publication (zero secrets)\nPod-local loopback only (no LAN :5432)"]
        REG["GitLab Container Registry\nregistry['notifications'] -> 127.0.0.1:9095"]
        GS["gitlab-stream (Go sidecar)\npglogrepl (pgoutput) + /registry HTTP\nIn-memory metadata & transition cache\n/metrics · /healthz · /readyz"]
        PG -- "pgoutput WAL\n(127.0.0.1:5432)" --> GS
        REG -- "HTTP POST\n(127.0.0.1:9095)" --> GS
    end

    subgraph EventBus["Shared Aether NATS JetStream (K8s namespace: events)"]
        NATS["aether-nats (3 replicas, FileStore PVC)\nnats.home.shdr.ch (Cilium LB VIP 10.0.3.30:4222)\nstep-ca TLS + per-client ACLs\nStream: GITLAB (gitlab.>, 30d / 4GiB, 5m dedup)"]
    end

    subgraph Consumers["Phase 2–4 Consumers (Independent Durable JetStream Pull Consumers)"]
        CH["ClickHouse Ledger\naether.change_events\n+ Grafana annotations"]
        INQ["Inquest\nMerge verify · issue.closed\nref.broken · @inquest"]
        CIC["Cicada\nMR reviews · mr.approved\nPin bumps · Auto-rebase"]
        SG["Sourcegull\nInstant git.push re-index"]
        MET["Metatron\nPAT new IP · job_token\nBranch/CI/auth audit"]
        TOP["Topaz & Flake Hunter\njob.failed · test.failed\nsame-SHA retry flakes"]
        ORI["Orion Home\nStateful single-card\nincident/MR timelines"]
    end

    GS -- "TLS + NATS auth\nPubAck-gated LSN\nNats-Msg-Id dedup" --> NATS
    NATS --> CH & INQ & CIC & SG & MET & TOP & ORI
```

### Design Invariants
- **Zero GitLab DB schema changes:** Uses `REPLICA IDENTITY DEFAULT` on GitLab tables and tracks prior state in `gitlab-stream`'s bootstrapped in-memory transition cache. Rails migrations and GitLab upgrades never collide with custom triggers or altered replica identities.
- **Zero LAN exposure for PG or Registry notifications:** `gitlab-stream` runs inside `gitlab.pod`, talking to PostgreSQL on `127.0.0.1:5432` and receiving Registry webhooks on `127.0.0.1:9095`.
- **Secrets never leave Postgres:** PG 17 publication column lists strip all encrypted credentials, tokens, password hashes, OTP secrets, and multi-MB diff text blobs at the `pgoutput` replication encoder.
- **Zero bot feedback loops:** Every event carries `actor.user_type` and `actor.is_bot` derived directly from GitLab's `users.user_type` (`0 = human`, non-zero = bot/service account).

---

## 3. Canonical Event Envelope (`v1`) & Subject Hierarchy

### 3.1 JSON Envelope

Every message published to NATS JetStream conforms to one versioned schema:

```json
{
  "spec_version": "1",
  "id": "gitlab-pg:0/4A2B1C80:3",
  "ts": "2026-12-11T13:05:12.418291Z",
  "source": "gitlab",
  "subject": "gitlab.so.aether.aether.mr.merged",
  "actor": {
    "id": 2,
    "username": "shdrch",
    "name": "Shedrach",
    "user_type": 0,
    "is_bot": false
  },
  "entity": {
    "kind": "merge_request",
    "id": 1419,
    "iid": 21,
    "project_id": 14,
    "project": "so/aether/aether",
    "group": "so/aether",
    "url": "https://gitlab.home.shdr.ch/so/aether/aether/-/merge_requests/21"
  },
  "transition": {
    "from": "opened",
    "to": "merged"
  },
  "data": {
    "title": "monitoring-stack: widen Estate Scan Run Stale window to 30h",
    "source_branch": "cicada/goal-118",
    "target_branch": "main",
    "merge_commit_sha": "9e4a1f...",
    "changed_paths": [
      "ansible/playbooks/monitoring_stack/grafana/alerts/estate-scan.yaml"
    ],
    "closes_issues": [812],
    "added_lines": 4,
    "removed_lines": 2,
    "files_count": 1
  }
}
```

### 3.2 NATS Headers (Every Message)
- `Nats-Msg-Id`: equals `envelope.id` (`gitlab-pg:<lsn>:<tx_seq>` or `gitlab-reg:<event_id>`) — enforces JetStream deduplication.
- `X-Event-Spec-Version`: `"1"`
- `X-Event-Source`: `"gitlab"`
- `X-Event-Domain`: e.g. `"mr"`, `"pipeline"`, `"terraform"`, `"security"`
- `X-Event-Verb`: e.g. `"merged"`, `"failed"`, `"state_applied"`, `"new_ip"`
- `X-Event-Is-Bot`: `"true"` / `"false"`

### 3.3 Subject Hierarchy

All path tokens are sanitized strictly to `[a-zA-Z0-9_-]` (replacing dots, spaces, slashes, wildcards with `_`) so NATS subject routing is always valid and injection-proof:

| Scope | Subject Pattern | Example |
| --- | --- | --- |
| Project events | `<prefix>.<group...>.<project>.<domain>.<verb>` | `gitlab.so.aether.aether.pipeline.failed` |
| Group events | `<prefix>.<group...>.group.<domain>.<verb>` | `gitlab.so.aether.group.member.added` |
| Security stream | `<prefix>.security.<entity>.<verb>` | `gitlab.security.pat.new_ip` |
| Admin / instance | `<prefix>.admin.<entity>.<verb>` | `gitlab.admin.runner.registered` |
| Bridge health | `<prefix>.admin.stream.<verb>` | `gitlab.admin.stream.slot_reset` |

Wildcard examples consumers get for free:
- `gitlab.so.>` — every event under group `so/`
- `gitlab.so.*.*.pipeline.failed` or `gitlab.>.pipeline.failed` — every failed pipeline
- `gitlab.so.aether.incidents.issue.>` — all incident lifecycle changes
- `gitlab.security.>` — all security/zero-trust events for Metatron
- `gitlab.>.terraform.>` — every Terraform state apply/lock across all repos

### 3.4 JetStream Stream Configuration (`GITLAB`)
- **Stream name:** `GITLAB` (configurable via `nats.stream_name`)
- **Subjects:** `["gitlab.>"]` (derived from `nats.subject_prefix`)
- **Storage:** `File`
- **Replicas:** `3` (matches 3-node `aether-nats` cluster)
- **Retention:** `Limits` (`MaxAge: 30d`, `MaxBytes: 4GiB`, `Discard: Old`)
- **Duplicate window:** `5m` (`Nats-Msg-Id` deduplication across reconnects/restarts)

---

## 4. Complete Verified Event Catalog (GitLab `19.6.2` / PG `17.12`)

Every table and column below was verified directly against live `10.0.3.7` `information_schema.columns` and `pg_stat_user_tables`.

### Domain 1: Code & Git
| Subject Suffix | Source Table(s) | Trigger | Key `data` Fields |
| --- | --- | --- | --- |
| `.git.push` | `events` (`action=5`) + `push_event_payloads` (`ref_type=0, action!=1`) | `INSERT` on `push_event_payloads` | `ref`, `before_sha`, `after_sha` (decoded hex from `bytea`), `commit_count`, `commit_title`, `created` (`action=0`) |
| `.git.branch_deleted` | `push_event_payloads` (`ref_type=0, action=1`) | `INSERT` | `ref`, `before_sha` |
| `.git.tag` | `push_event_payloads` (`ref_type=1, action!=1`) | `INSERT` | `ref`, `after_sha`, `commit_title` |
| `.git.tag_deleted` | `push_event_payloads` (`ref_type=1, action=1`) | `INSERT` | `ref`, `before_sha` |

### Domain 2: Merge Requests, Diffs & Reviews
| Subject Suffix | Source Table(s) | Trigger | Key `data` Fields |
| --- | --- | --- | --- |
| `.mr.opened` | `merge_requests` | `INSERT` | `title`, `source_branch`, `target_branch`, `draft`, `squash`, `changed_paths` (joined when diff arrives), `closes_issues` |
| `.mr.synchronized` | `merge_request_diffs` + `merge_request_diff_files` | `INSERT` on `merge_request_diffs` (`diff_type=1`, non-initial) | `head_commit_sha`, `base_commit_sha`, `commits_count`, `files_count`, `changed_paths` (`new_path`, `old_path`, `new_file`, `deleted_file`, `renamed_file`) |
| `.mr.ready` / `.mr.drafted` | `merge_requests` | `UPDATE` where `draft` flips | `transition: { from, to }`, `title`, `source_branch`, `target_branch` |
| `.mr.merged` | `resource_state_events` (`state=3`) + `merge_requests` + `merge_request_metrics` + `merge_requests_closing_issues` | Append-only state event | `merge_commit_sha`, `source_branch`, `target_branch`, `added_lines`, `removed_lines`, `commits_count`, `closes_issues` |
| `.mr.closed` / `.mr.reopened` | `resource_state_events` (`state=2` / `1`) | Append-only state event | `title`, `source_branch`, `target_branch`, `source_commit` |
| `.mr.approved` / `.mr.unapproved` | `approvals` | `INSERT` / `DELETE` | `mr_iid`, `title`, `patch_id_sha` |
| `.mr.changes_requested` / `.mr.reviewer_assigned` | `merge_request_reviewers` | `INSERT` / `UPDATE` on `state` change | `reviewer` (`Actor`), `transition: { from, to }` |
| `.mr.labeled` / `.mr.unlabeled` | `resource_label_events` (`merge_request_id IS NOT NULL`) | `INSERT` (`action=1` add / `2` remove) | `label` (`title`, `color`), exact `actor` who changed the label |

### Domain 3: Issues, Discussions & Mentions
| Subject Suffix | Source Table(s) | Trigger | Key `data` Fields |
| --- | --- | --- | --- |
| `.issue.opened` | `issues` | `INSERT` | `title`, `confidential`, `work_item_type_id` |
| `.issue.closed` / `.issue.reopened` | `resource_state_events` (`issue_id IS NOT NULL`) | `INSERT` | `title`, `source_commit`, `source_merge_request_id` |
| `.issue.labeled` / `.issue.unlabeled` | `resource_label_events` (`issue_id IS NOT NULL`) | `INSERT` | `label` (`title`, `color`), exact `actor` |
| `.note.created` | `notes` + `system_note_metadata` + `*_user_mentions` | `INSERT` | `noteable_type`, `noteable_iid`, `discussion_id`, `system`, `system_action`, `confidential`, `internal`, `body_preview` (UTF-8 capped at `max_note_body_bytes`), `mentions` (resolved usernames/groups from `*_user_mentions`!) |
| `.note.resolved` | `notes` | `UPDATE` where `resolved_at` transitions `NULL → non-NULL` | `discussion_id`, `noteable_type`, `noteable_iid`, `resolved_by` |

### Domain 4: CI/CD Pipelines, Ref Health, Jobs & Test Failures
| Subject Suffix | Source Table(s) | Trigger | Key `data` Fields |
| --- | --- | --- | --- |
| `.pipeline.<success\|failed\|canceled\|manual>` | `p_ci_pipelines` (`publish_via_partition_root=true`) | `UPDATE`/`INSERT` on terminal status transition (drops `created`/`pending`/`running` chatter by default) | `ref`, `sha`, `before_sha`, `tag`, `source`, `duration`, `protected`, `failure_reason`, `merge_request_id`, `yaml_errors` (capped 512B) |
| `.ref.broken` / `.ref.recovered` | `ci_refs` | `UPDATE` where `status` flips between failing and passing | `ref_path` (e.g. `refs/heads/main`), `transition: { from, to }` |
| `.job.failed` / `.job.succeeded` / `.job.canceled` | `p_ci_builds` (PG 17 **row filter** `WHERE status IN ('failed','success','canceled')`) | Terminal job state | `name`, `stage_idx`, `ref`, `pipeline_id`, `exit_code`, `failure_reason`, `allow_failure`, `retried`, `runner_id`, `queue_wait_sec`, `duration_sec` |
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
| `.mirror.failed` / `.mirror.synced` | `remote_mirrors` | `UPDATE` on `update_status` transition | `remote_name`, `update_status`, `last_error`, `only_protected_branches` (no credentials!) |
| `.kas.event` | `agent_activity_events` | `INSERT` | `agent_id`, `kind`, `level`, `detail` |

### Domain 6: Enterprise-Grade Security & Admin Audit on GitLab CE
| Subject | Source Table(s) | Trigger | Key `data` Fields |
| --- | --- | --- | --- |
| `gitlab.security.pat.created` / `.revoked` | `personal_access_tokens` | `INSERT` / `revoked` flip | `name`, `scopes`, `expires_at`, `impersonation`, `sudo`, `user` (no digest!) |
| `gitlab.security.pat.new_ip` | `personal_access_token_last_used_ips` | `INSERT` | `pat_id`, `pat_name`, `user`, `ip_address` |
| `gitlab.security.oauth_token.created` / `.revoked` | `oauth_access_tokens` | `INSERT` / `revoked_at` set | `application_id`, `scopes`, `user` (no token!) |
| `gitlab.security.auth.<success\|failed>` | `authentication_events` | `INSERT` | `user_name`, `provider`, `ip_address`, `result` |
| `gitlab.security.job_token.cross_project` | `ci_job_token_authorizations` | `INSERT` / `UPDATE` | `origin_project`, `accessed_project`, `job_token_policies` |
| `gitlab.security.commit.signature` | `gpg_signatures` | `INSERT` / `UPDATE` on `verification_status` | `commit_sha`, `verification_status`, `committer_email`, `gpg_key_primary_keyid` |
| `gitlab.security.key.created` / `.deleted` | `keys` | `INSERT` / `DELETE` | `title`, `type`, `usage_type`, `fingerprint_sha256`, `expires_at` |
| `gitlab.security.kas_token.created` / `.revoked` | `cluster_agent_tokens` | `INSERT` / `status` change | `agent_id`, `name`, `status` (no token!) |
| `gitlab.admin.member.<added\|updated\|removed>` | `members` | `INSERT` / `access_level` change / `DELETE` | `source_type`, `source_path`, `target_user`, `access_level`, `role_name`, `expires_at` |
| `gitlab.admin.protection.<created\|updated\|deleted>` | `protected_branches` + `protected_branch_{push,merge}_access_levels` | `INSERT` / `UPDATE` / `DELETE` | `branch_pattern`, `allow_force_push`, `code_owner_approval_required`, `access_level` |
| `gitlab.admin.ci_variable.<created\|updated\|deleted>` | `ci_variables` + `ci_group_variables` | `INSERT` / `UPDATE` / `DELETE` | `key`, `environment_scope`, `protected`, `masked`, `hidden` (no value!) |
| `gitlab.admin.web_hook.<created\|updated\|deleted>` | `web_hooks` | `INSERT` / `UPDATE` / `DELETE` | `type`, `name`, enabled event flags (no URL/token!) |
| `gitlab.admin.ci_settings.updated` | `project_settings` + `project_ci_cd_settings` | `UPDATE` on security-relevant toggles | `allow_merge_without_pipeline`, `job_token_scope_enabled`, `runner_registration_enabled`, `protect_merge_request_pipelines`, `merge_trains_enabled` |
| `gitlab.admin.project.<created\|updated\|deleted>` | `projects` | `INSERT` / `archived`/`visibility_level`/`pending_delete` flip / `DELETE` | `path`, `visibility_level`, `archived`, `pending_delete` |
| `gitlab.admin.group.<created\|deleted>` | `namespaces` (`type='Group'`) | `INSERT` / `DELETE` | `path`, `visibility_level`, `parent_id` |
| `gitlab.admin.runner.<registered\|updated\|deleted>` | `instance_type_ci_runners` + `instance_type_ci_runner_machines` | `INSERT` / `active`/`locked`/`version` change / `DELETE` | `runner_id`, `name`, `active`, `locked`, `version`, `platform`, `architecture`, `executor_type` (no token!) |
| `gitlab.admin.audit.recorded` | `audit_events` (`publish_via_partition_root=true`) | `INSERT` | `author_id`, `entity_id`, `entity_type`, `details` |

---

## 5. PostgreSQL 17 Publication & Secret-Stripping Contract

### 5.1 Dedicated Least-Privilege Role

```sql
CREATE ROLE gitlab_stream WITH LOGIN REPLICATION PASSWORD '<from-openbao>';
GRANT USAGE ON SCHEMA public TO gitlab_stream;
-- Explicit column-level SELECT grants only on published/cache columns (never SELECT * on users/tokens/variables).
```

### 5.2 Column-Filtered & Row-Filtered Publication (`PG 17`)

Every table with sensitive or huge columns uses an **explicit PG 17 column allowlist**, so stripped columns never enter the `pgoutput` replication stream:

| Table | Explicitly **Excluded** Columns (Never Replicated) |
| --- | --- |
| `users` | `encrypted_password`, `email`, `reset_password_token`, `confirmation_token`, `unlock_token`, `feed_token`, `incoming_email_token`, `otp_secret`, `encrypted_otp_secret*`, `otp_backup_codes`, `static_object_token_encrypted`, `current_sign_in_ip`, `last_sign_in_ip` |
| `personal_access_tokens` | `token_digest` |
| `oauth_access_tokens` | `token`, `refresh_token` |
| `ci_variables`, `ci_group_variables` | `encrypted_value`, `encrypted_value_salt`, `encrypted_value_iv` |
| `web_hooks` | `encrypted_token*`, `encrypted_url*`, `encrypted_custom_headers*`, `signing_token` |
| `remote_mirrors` | `encrypted_credentials*`, `url` (may contain inline creds) |
| `p_ci_builds` | `token_encrypted` (+ row filter `WHERE (status IN ('failed', 'success', 'canceled'))`) |
| `cluster_agent_tokens` | `token_encrypted` |
| `instance_type_ci_runners` | `token_encrypted` |
| `projects`, `namespaces` | `runners_token`, `runners_token_encrypted`, `saml_discovery_token`, `external_webhook_token`, `import_url` |
| `project_settings` | `encrypted_cube_api_key*`, `encrypted_product_analytics_*`, `product_analytics_instrumentation_key` |
| `keys` | `key` (raw key text — emit only `fingerprint_sha256`, `title`, `type`, `usage_type`, `expires_at`) |
| `merge_request_diff_files` | `diff` (multi-MB patch body — emit only paths & file flags) |
| `notes`, `issues`, `merge_requests`, `releases` | `*_html` rendered caches (large, redundant) |

The publication is created with `WITH (publish_via_partition_root = true)` so partitioned tables (`p_ci_pipelines`, `p_ci_builds`, `audit_events`) automatically include all future partitions without manual DDL maintenance.

### 5.3 Operational WAL & Upgrade Guardrails (`gitlab.rb.j2`)

```ruby
postgresql['wal_level'] = 'logical'
postgresql['max_replication_slots'] = 4
postgresql['max_wal_senders'] = 4
postgresql['max_slot_wal_keep_size'] = '2GB'
postgresql['listen_address'] = '127.0.0.1'
postgresql['md5_auth_cidr_addresses'] = ['127.0.0.1/32']
```

- **Disk protection:** `max_slot_wal_keep_size = '2GB'` caps retained WAL if `gitlab-stream` is ever down for days. If PG invalidates the slot, `gitlab-stream` detects the invalidation on reconnect, recreates the slot, refreshes its metadata cache, increments `gitlab_stream_pg_slot_resets_total`, and publishes `gitlab.admin.stream.slot_reset` so operators/Inquest are alerted of the gap.
- **GitLab PG major upgrades (`gitlab-ctl pg-upgrade`):** Documented 2-line pre-upgrade step: stop `gitlab-stream`, drop slot `gitlab_stream`, run `pg-upgrade`, start `gitlab-stream` (slot auto-recreates on boot).
- **Schema drift guard:** On startup, `gitlab-stream` queries `information_schema.columns` against its expected column map, logs any renamed/dropped columns clearly, and increments `gitlab_stream_schema_mismatch_total{table,column}`.

---

## 6. Delivery Semantics, Buffering & Security Boundaries

1. **Transaction-atomic publish + LSN barrier:**
   - Inside a PG transaction (`BeginMessage` → `Insert`/`Update`/`Delete` → `CommitMessage`), `gitlab-stream` buffers normalized envelopes in memory (joining intra-transaction pairs like `events` + `push_event_payloads`, `merge_request_diffs` + `merge_request_diff_files`, and `notes` + `system_note_metadata` + `*_user_mentions` cleanly!).
   - On `CommitMessage`, every envelope is published to NATS JetStream with `Nats-Msg-Id` and awaited for `PubAck`.
   - `StandbyStatusUpdate` advances `flushedLSN` **only after** all `PubAck`s succeed. Crash before `PubAck` → PG replays the transaction on reconnect → JetStream deduplicates already-acked events via `Nats-Msg-Id`.
2. **Noise elimination:**
   - Append-only tables (`resource_state_events`, `resource_label_events`, `push_event_payloads`, `ci_unit_test_failures`, `terraform_state_versions`, `personal_access_token_last_used_ips`, `authentication_events`) emit directly on `INSERT` with zero diffing.
   - Stateful tables (`p_ci_pipelines`, `merge_requests`, `ci_refs`, `deployments`, `remote_mirrors`, `terraform_states`) compare against the bootstrapped bounded in-memory cache and drop unchanged `updated_at` / `lock_version` churn (`gitlab_stream_events_dropped_total{table,reason="unchanged_state"}`).
3. **Untrusted-text boundary for AI consumers (Inquest / Cicada):**
   - `notes.body_preview`, commit titles, MR titles, and issue titles are untrusted text.
   - Consumers triggering agents on `note.created` / `mentions` MUST enforce `actor.username == "shdrch" && !actor.is_bot` at the NATS consumer / Daimyo CEL trigger boundary, never inside an LLM prompt.

---

## 7. Open-Source Go Service Design (`so/gitlab-stream`)

### 7.1 Repository Layout

```text
gitlab-stream/
├── cmd/gitlab-stream/main.go        # Subcommands: serve, bootstrap-sql, verify, tail
├── internal/
│   ├── config/                      # YAML + GITLAB_STREAM_* env overrides + validation
│   ├── event/                       # v1 Envelope, Actor, Entity, Transition, subject sanitizer
│   ├── cache/                       # Bootstrapped bounded metadata & state-transition cache
│   ├── pgcdc/                       # PG 17 publication contract, schema verifier, pglogrepl consumer
│   ├── normalize/                   # Pure deterministic table-mutation -> []Envelope normalizer
│   ├── registry/                    # Bearer-auth OCI/Docker Distribution notification HTTP handler
│   ├── sink/                        # Pluggable Sink interface + NATS JetStream + stdout JSONL
│   ├── httpapi/                     # /registry, /healthz, /readyz, /metrics
│   └── metrics/                     # Prometheus counters/gauges
├── test/integration/                # Real Postgres 17 + real nats-server -js WAL->JetStream tests
├── Dockerfile                       # Multi-arch CGO_ENABLED=0 static on distroless/static:nonroot
├── flake.nix                        # Go + golangci-lint + go-task + natscli devShell
├── .gitlab-ci.yml                   # validate (go vet + golangci-lint), test -race, integration, build:image
├── config.example.yaml
├── LICENSE                          # MIT
└── README.md
```

### 7.2 Core Dependencies (Minimal & First-Party)
- `github.com/jackc/pglogrepl` + `github.com/jackc/pgx/v5` — PG logical replication (`pgoutput`) & bootstrap queries
- `github.com/nats-io/nats.go` — Official NATS + JetStream SDK
- `github.com/prometheus/client_golang` — Prometheus `/metrics`
- `gopkg.in/yaml.v3` — Config parsing
- Stdlib `log/slog`, `net/http`, `crypto/tls`, `crypto/subtle`

### 7.3 CLI Subcommands
- `gitlab-stream serve --config /etc/gitlab-stream/config.yaml` — runs PG CDC + Registry HTTP receiver + metrics/health server.
- `gitlab-stream bootstrap-sql --role gitlab_stream --publication gitlab_stream_events` — prints exact idempotent PG 17 SQL (role grants + column-filtered publication).
- `gitlab-stream verify --config ...` — one-shot preflight checking PG `wal_level=logical`, slot permissions, schema match across all tables, and NATS TLS/auth/stream reachability.
- `gitlab-stream tail --config ... "gitlab.so.>"` — live colorized JetStream tail for operators and debugging.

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

---

## 8. Aether Infrastructure Plan (`so/aether/aether`)

### 8.1 Shared NATS JetStream Cluster (`namespace: events`)
- **Namespace contract** (`tofu/home/kubernetes/namespace_contracts.tf`): add `"events"` (`tier = "platform"`, `owner = "aether"`, `exposure = "internal"`).
- **Dedicated Cilium LB VIP:** `events_nats_vip = "10.0.3.30"` added to `cilium_ip_pool` in `cilium.tf` + DNS `A` record `nats.home.shdr.ch -> 10.0.3.30` in `config/technitium-settings.json`.
- **TLS via `step-ca`:** `StepIssuer` (`step-ca`) + `Certificate` (`events-nats-tls`) in namespace `events` with SANs `nats.home.shdr.ch`, `aether-nats.events.svc.cluster.local`, `aether-nats.events.svc`, `10.0.3.30` (auto-rotated by cert-manager).
- **Helm release `aether-nats`** (`tofu/home/kubernetes/events_nats.tf`):
  - Chart `nats` `2.15.0` from `https://nats-io.github.io/k8s/helm/charts/`
  - `cluster.enabled = true`, `replicas = 3`, `jetstream.enabled = true`, `fileStore.pvc.size = "10Gi"`, `storageClassName = local.cnpg_storage_class`
  - TLS required on client port `4222`; LoadBalancer service annotated `"io.cilium/lb-ipam-ips" = "10.0.3.30"`
  - **Least-privilege per-client NATS users** (passwords generated by OpenTofu, stored in OpenBao `kv/aether/events-nats` and K8s secret):
    - `admin` — full JetStream/stream ops
    - `gitlab-stream` — publish `gitlab.>` + `$JS.API.STREAM.{INFO,CREATE,UPDATE}.GITLAB`, subscribe `_INBOX.>`
    - `observer` — read-only consume `gitlab.>` + `$JS.API.CONSUMER.>` + `_INBOX.>` (plus dedicated per-consumer users added in Phases 2–4: `clickhouse-ledger`, `inquest-bridge`, `cicada`, `sourcegull`, `metatron`)
- **CiliumNetworkPolicy (`events-nats-network`):**
  - Port `4222` ingress from cluster pods (`fromEntities: ["cluster"]`), GitLab VM (`10.0.3.7/32`), monitoring-stack (`10.0.2.3/32`), and trusted LAN (`192.168.2.0/24`) for operator CLI tailing.
  - Port `8222` / Prometheus exporter scraped by observability stack.

### 8.2 GitLab VM Sidecar (`10.0.3.7`, `ansible/playbooks/gitlab/`)
- **`gitlab.rb.j2`:** enable PG logical replication (`wal_level = 'logical'`, `max_slot_wal_keep_size = '2GB'`, pod-local `listen_address = '127.0.0.1'`) + global `registry['notifications']` pointing at `http://127.0.0.1:9095/registry` with bearer token from OpenBao/SOPS.
- **`gitlab.yml`:**
  1. Idempotently run `gitlab-stream bootstrap-sql` output against GitLab PG (creates `gitlab_stream` role, column-level grants, and `gitlab_stream_events` publication).
  2. Deploy rootless Quadlet container `gitlab-stream` inside `gitlab.pod` (`image: registry.gitlab.home.shdr.ch/so/gitlab-stream:<sha>`, mounts `step-ca` root CA + mode-`0600` config/env, zero published host ports except optional metrics scrape).

---

## 9. Phased Rollout Roadmap

### Phase 1 — Core Fabric & Bridge (First Deliverable)
1. Deploy shared `aether-nats` JetStream cluster (`events` namespace, `nats.home.shdr.ch`, `10.0.3.30`, `step-ca` TLS).
2. Build & publish `so/gitlab-stream` (Go, full unit + real PG 17/NATS integration tests, multi-arch image).
3. Enable `wal_level = logical` + `gitlab-stream` sidecar on GitLab VM `10.0.3.7`.
4. **Live verification:** trigger real push, MR open/approve/merge, issue label/close, pipeline, Registry push, and Terraform apply — confirm clean, secret-free, deduplicated events via `gitlab-stream tail "gitlab.>"`.

### Phase 2 — Change Ledger & Instant Indexing
- **ClickHouse `aether.change_events` consumer:** append `git.push`, `mr.merged`, `registry.push`, `release.created`, `terraform.state_applied` into ClickHouse → instant Grafana deploy annotations + 1-query causality for Inquest & Turmeric.
- **Sourcegull:** subscribe to `gitlab.>.git.push` for instant incremental re-indexing.

### Phase 3 — Inquest & Metatron Reactive Loops
- **Inquest:**
  - `mr.merged` (with `closes_issues`) → wake keyed swarm / schedule soak check → verify recovery in ClickStack → annotate/close incident + update `inquest-kb`.
  - `so/aether/incidents` `issue.closed` / human `note.created` → close keyed swarm + write human verdict to `inquest-kb`.
  - `ref.broken` (`refs/heads/main`) / `mirror.failed` → zero-delay triage without waiting for Grafana alert eval.
  - `@inquest` mentions (`actor.username == "shdrch" && !actor.is_bot`) → on-demand swarm investigation from any issue/MR.
- **Metatron:** subscribe to `gitlab.security.>` and `gitlab.admin.>` (`pat.new_ip`, `job_token.cross_project`, `protection.changed`, `auth.failed`, `ci_variable.*`).

### Phase 4 — Event-Driven Cicada, Flake Hunter & Orion
- **Cicada:** replace per-repo webhooks with durable JetStream consumer (`mr.*`, `note.created` human review replies, `mr.approved`, human push backoff, `project.created` auto-onboarding, `registry.push` cross-repo pin bumps, `git.push` on `main` proactive rebases).
- **Topaz / Flake Hunter:** track same-SHA `job.failed → job.succeeded` + `test.failed` in ClickHouse; auto-open remediation goals on chronic flakes.
- **Pre-merge blast-radius reviewer:** react to `mr.opened` / `mr.synchronized` (`changed_paths` straight from PG!) on sensitive IaC paths (`nix/`, `tofu/`, `clickhouse*.sql`, Cedar policies).
- **Orion Home:** fold `gitlab.>` + `inquest.>` + `cicada.>` into stateful single-card timelines per incident/goal.

---

## 10. Open Decisions Before Phase 1 Build

1. **`p_ci_builds` in v1 vs v1.1?** Including `p_ci_builds` with PG 17's `WHERE status IN ('failed','success','canceled')` row filter gives instant `job.failed` (`exit_code`, queue wait, runner ID) with very low WAL volume on your 78 MB table — recommend **including in v1** (with a config toggle `emit.include_jobs: true`).
2. **PG version compatibility for OSS users:** PG 15+ supports both column lists and row filters in `CREATE PUBLICATION`, so targeting **PostgreSQL 15+** covers every modern GitLab (`17.x`, `18.x`, `19.x` — GitLab 17+ requires PG 14/16, GitLab 18+ requires PG 16+).
3. **ClickHouse sink location:** Keep `so/gitlab-stream` purely focused on **GitLab → NATS JetStream** (plus `stdout` sink for dev) so the OSS binary stays tiny and focused, and run the ClickHouse `aether.change_events` consumer in Phase 2 as a tiny K8s Deployment consuming `aether-nats` (so it can also ingest future `deploy.>`, `cicada.>`, `inquest.>` subjects on the exact same table!).
4. **Auth prerequisite for Aether deploy:** Refresh `task login` (OpenBao/Tofu + GitLab API token) right before Phase 1 deployment.
