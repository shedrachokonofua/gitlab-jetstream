# `gitlab-jetstream`

**Unified GitLab event stream in Go: PostgreSQL 15+ logical replication (`pgoutput`) + Container Registry notifications → NATS JetStream.**

[![Go](https://img.shields.io/badge/Go-1.26+-00ADD8?logo=go&logoColor=white)](./go.mod)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15%2B%20%7C%2017-4169E1?logo=postgresql&logoColor=white)](#quickstart)
[![CloudEvents](https://img.shields.io/badge/CloudEvents-1.0-4E37B2)](https://cloudevents.io/)
[![NATS JetStream](https://img.shields.io/badge/NATS-JetStream-27AAE1?logo=nats.io&logoColor=white)](#cloudevents-10-envelope--subject-hierarchy)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](./LICENSE)

`gitlab-jetstream` turns self-hosted GitLab CE/EE (`17.x`–`19.x`) into a durable, secret-free event bus covering developer workflows, CI/CD, Terraform state, container images, and security/admin audit events — without touching GitLab's database schema or managing per-repository webhooks.

---

## Why `gitlab-jetstream`?

Self-hosted GitLab CE lacks group webhooks, misses critical lifecycle & security signals in system hooks, and delivers fire-and-forget HTTP callbacks with silent circuit-breaking.

| Capability | GitLab CE Webhooks | System Hooks | Raw CDC (Table Mirror) | **`gitlab-jetstream`** |
| --- | :---: | :---: | :---: | :---: |
| Single instance-wide setup (no per-repo config) | ✗ | ✓ | ✓ | **✓** |
| Zero DB schema changes / zero triggers | ✓ | ✓ | ✓ | **✓** |
| Durable replay, consumer groups & wildcard routing | ✗ | ✗ | ✓ | **✓** |
| Semantic domain events (CloudEvents 1.0 JSON) | Partial | Partial | ✗ | **✓** |
| MR `changed_paths`, `closes_issues`, `@mentions` (zero API calls) | ✗ | ✗ | ✗ | **✓** |
| Terraform state applies/locks, `ci_refs` flips, JUnit test failures | ✗ | ✗ | Raw rows | **✓** |
| CE security audit (PAT new IP, `CI_JOB_TOKEN`, auth, protections) | ✗ | ✗ | Raw rows | **✓** |
| Container Registry push/delete manifests on the same bus | Separate | ✗ | ✗ | **✓** |
| Secrets stripped inside PostgreSQL before WAL leaves the wire | N/A | N/A | Manual | **✓** |

---

## Architecture

```mermaid
flowchart LR
    subgraph GitLabHost["GitLab Host / Pod (Loopback Only)"]
        PG["GitLab PostgreSQL 15+/17\nwal_level=logical · max_slot_wal_keep_size=2GB\nColumn-allowlisted Publication (zero secrets)\n127.0.0.1:5432"]
        REG["GitLab Container Registry\nregistry['notifications'] -> 127.0.0.1:9095"]
        GS["gitlab-jetstream (Go static binary)\npglogrepl (pgoutput) + /registry HTTP\nMVCC snapshot-LSN bounded cache\n/metrics · /healthz · /readyz"]
        PG -- "pgoutput WAL" --> GS
        REG -- "Bearer HTTP POST" --> GS
    end

    subgraph Bus["NATS JetStream"]
        NATS["Stream: GITLAB (gitlab.>)\nCloudEvents 1.0 JSON · S2 Compression · AllowDirect\nPubAck-gated LSN · Nats-Msg-Id dedup"]
    end

    subgraph Consumers["Downstream Consumers (Independent Durable Pull Consumers)"]
        C1["Analytics & Change Ledgers"]
        C2["Code Search Indexers"]
        C3["CI / CD & Release Automation"]
        C4["SIEM & Zero-Trust Detection"]
        C5["Workflow Engines & AI Agents"]
    end

    GS -- "mTLS (live cert reload)" --> NATS
    NATS --> C1 & C2 & C3 & C4 & C5
```

### Core Engineering Guarantees

- **Zero GitLab DB schema changes** — runs with `REPLICA IDENTITY DEFAULT` on every GitLab table and zero triggers; Rails migrations and GitLab upgrades never collide with it.
- **Secrets never leave PostgreSQL** — uses PostgreSQL 15+ explicit publication column allowlists and column-level `GRANT SELECT (...)` (never `SELECT *`), stripping password hashes, OTP secrets, PAT/OAuth/runner/KAS/build tokens, CI variable values, webhook secrets, mirror credentials, rendered HTML, and multi-MB `diff` blobs at the `pgoutput` encoder.
- **Crash-safe at-least-once delivery** — buffers intra-transaction WAL changes, awaits JetStream `PubAck` with deterministic `Nats-Msg-Id` before advancing `flushedLSN`, and uses a `REPEATABLE READ` bootstrap snapshot LSN so stateful transitions (`p_ci_pipelines`, `p_ci_builds`, `ci_refs`, `deployments`, `terraform_states`, etc.) that occur during a crash/restart window are replayed instead of silently dropped.
- **Zero-API enrichment** — joins intra-transaction tables in memory (`events` + `push_event_payloads`, `merge_request_diffs` + `merge_request_diff_files`, `merge_request_metrics` + `merge_requests_closing_issues`, `notes` + `system_note_metadata` + `*_user_mentions`, `packages_packages` + `packages_package_files` + `packages_helm_file_metadata`) and enriches `DELETE` events from cache under `REPLICA IDENTITY DEFAULT`.
- **Deterministic bot-loop prevention** — every event carries `data.actor.user_type`, `data.actor.is_bot` (`users.user_type != 0`), and the `X-GitLab-Is-Bot` NATS header.
- **Live mTLS certificate rotation** — validates client keypairs at startup and reloads them per TLS handshake via `tls.Config.GetClientCertificate`, supporting short-lived auto-rotated client certs without restarts.
- **Single static binary** — compiled with `CGO_ENABLED=0` on `gcr.io/distroless/static-debian12:nonroot`.

---

## CloudEvents 1.0 Envelope & Subject Hierarchy

Every message published to NATS JetStream conforms to **CNCF CloudEvents 1.0** (`application/json` structured mode):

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
    "added_lines": 4,
    "removed_lines": 2,
    "commits_count": 2,
    "closes_issues": [812]
  }
}
```

### NATS Message Headers

Every message carries these headers for zero-parse routing, deduplication, and CloudEvents interoperability:

| Header | Example | Purpose |
| --- | --- | --- |
| `Nats-Msg-Id` | `gitlab-pg:0/4A2B1C80:3` | Matches CloudEvents `id` — JetStream deduplication across reconnects |
| `Ce-Specversion` | `1.0` | CNCF CloudEvents version |
| `Ce-Type` | `gitlab.mr.merged.v1` | Stable versioned event type |
| `Ce-Source` | `https://gitlab.example.com` | Configured `gitlab.external_url` |
| `X-GitLab-Domain` | `mr`, `pipeline`, `terraform`, `security`, `admin` | Event domain |
| `X-GitLab-Verb` | `merged`, `failed`, `state_applied`, `new_ip` | Event verb |
| `X-GitLab-Is-Bot` | `true` / `false` | Fast bot-loop filter without unmarshaling JSON |

### Subject Hierarchy & Wildcard Subscriptions

All path tokens are strictly sanitized to `[a-zA-Z0-9_-]` (replacing dots, spaces, slashes, and wildcards with `_`) so NATS subject routing is always valid and injection-proof.

| Scope | Subject Pattern | Example |
| --- | --- | --- |
| **Project events** | `<prefix>.<group...>.<project>.<domain>.<verb>` | `gitlab.acme.platform.api.pipeline.failed` |
| **Security stream** | `<prefix>.security.<entity>.<verb>` | `gitlab.security.pat.new_ip` |
| **Admin / instance** | `<prefix>.admin.<entity>.<verb>` | `gitlab.admin.runner.registered` |
| **Stream health** | `<prefix>.admin.stream.<verb>` | `gitlab.admin.stream.slot_reset` |

**Example wildcard consumer filters:**

```text
gitlab.acme.>                       # Every event under group acme/
gitlab.>.pipeline.failed            # Every failed pipeline across all repositories
gitlab.>.ref.>                      # Every branch health break/recovery across the instance
gitlab.>.terraform.>                # Every Terraform state apply, lock, and unlock
gitlab.acme.platform.api.mr.>       # Complete MR lifecycle for one project
gitlab.security.>                   # All zero-trust / credential / auth security events
gitlab.admin.>                      # All membership, protection, CI variable, runner & audit changes
```

**Default JetStream stream (`manage_stream: true`):**
- **Name:** `GITLAB` (`subjects: ["<prefix>.>"]`)
- **Storage:** `File`, **Compression:** `S2`, **AllowDirect:** `true`
- **Retention:** `Limits` (`MaxAge: 30d`, `MaxBytes: 4GiB`, `Discard: Old`)
- **Deduplication window:** `5m` (`Nats-Msg-Id`)

---

## Supported Events Catalog

Verified against live GitLab CE `19.6.2` on PostgreSQL `17.12` (compatible with GitLab CE/EE `17.x`–`19.x` on PostgreSQL `15+`).

### Domain 1 — Code & Git

| NATS Subject Suffix | CloudEvents `type` | Source Table(s) | Trigger | Key `data` Fields |
| --- | --- | --- | --- | --- |
| `.git.push` | `gitlab.git.push.v1` | `events` (`action=5`) + `push_event_payloads` | `INSERT` (`ref_type=0, action!=1`) | `ref`, `before_sha`, `after_sha`, `commit_count`, `commit_title`, `created` |
| `.git.branch_deleted` | `gitlab.git.branch_deleted.v1` | `events` + `push_event_payloads` | `INSERT` (`ref_type=0, action=1`) | `ref`, `before_sha` |
| `.git.tag` | `gitlab.git.tag.v1` | `events` + `push_event_payloads` | `INSERT` (`ref_type=1, action!=1`) | `ref`, `after_sha`, `commit_title` |
| `.git.tag_deleted` | `gitlab.git.tag_deleted.v1` | `events` + `push_event_payloads` | `INSERT` (`ref_type=1, action=1`) | `ref`, `before_sha` |

### Domain 2 — Merge Requests, Diffs & Reviews

| NATS Subject Suffix | CloudEvents `type` | Source Table(s) | Trigger | Key `data` Fields |
| --- | --- | --- | --- | --- |
| `.mr.opened` | `gitlab.mr.opened.v1` | `merge_requests` + `merge_request_diffs` + `merge_request_diff_files` + `merge_requests_closing_issues` | `INSERT` | `title`, `source_branch`, `target_branch`, `draft`, `squash`, `changed_paths`, `closes_issues` |
| `.mr.synchronized` | `gitlab.mr.synchronized.v1` | `merge_request_diffs` + `merge_request_diff_files` | `INSERT` (`diff_type=1`, non-initial) | `head_commit_sha`, `base_commit_sha`, `commits_count`, `files_count`, `changed_paths` (`new_path`, `old_path`, `new_file`, `deleted_file`, `renamed_file`) |
| `.mr.ready` / `.mr.drafted` | `gitlab.mr.<ready\|drafted>.v1` | `merge_requests` | `UPDATE` where `draft` flips | `transition`, `title`, `source_branch`, `target_branch` |
| `.mr.edited` | `gitlab.mr.edited.v1` | `merge_requests` | `UPDATE` where `title` or `target_branch` changes and `draft` does not | `title`, `source_branch`, `target_branch` |
| `.mr.merged` | `gitlab.mr.merged.v1` | `resource_state_events` (`state=3`) + `merge_requests` + `merge_request_metrics` + `merge_requests_closing_issues` | Append-only `INSERT` | `transition`, `merge_commit_sha`, `source_branch`, `target_branch`, `added_lines`, `removed_lines`, `commits_count`, `closes_issues` |
| `.mr.closed` / `.mr.reopened` | `gitlab.mr.<closed\|reopened>.v1` | `resource_state_events` (`state=2` / `1`) | Append-only `INSERT` | `transition`, `title`, `source_branch`, `target_branch`, `source_commit` |
| `.mr.approved` / `.mr.unapproved` | `gitlab.mr.<approved\|unapproved>.v1` | `approvals` | `INSERT` / `DELETE` | `mr_iid`, `title`, `patch_id_sha` |
| `.mr.reviewer_assigned` / `.mr.changes_requested` | `gitlab.mr.<reviewer_assigned\|changes_requested>.v1` | `merge_request_reviewers` | `INSERT` / `UPDATE` on `state` change | `reviewer`, `transition`, `title` |
| `.mr.labeled` / `.mr.unlabeled` | `gitlab.mr.<labeled\|unlabeled>.v1` | `resource_label_events` (`merge_request_id IS NOT NULL`) + `labels` | `INSERT` (`action=1` / `2`) | `label` (`id`, `title`, `color`), `title`, exact `actor` |

### Domain 3 — Issues, Discussions & Mentions

| NATS Subject Suffix | CloudEvents `type` | Source Table(s) | Trigger | Key `data` Fields |
| --- | --- | --- | --- | --- |
| `.issue.opened` | `gitlab.issue.opened.v1` | `issues` | `INSERT` | `title`, `confidential`, `work_item_type_id` |
| `.issue.closed` / `.issue.reopened` | `gitlab.issue.<closed\|reopened>.v1` | `resource_state_events` (`issue_id IS NOT NULL`) | Append-only `INSERT` | `transition`, `title`, `source_commit`, `source_merge_request_id` |
| `.issue.labeled` / `.issue.unlabeled` | `gitlab.issue.<labeled\|unlabeled>.v1` | `resource_label_events` (`issue_id IS NOT NULL`) + `labels` | `INSERT` (`action=1` / `2`) | `label` (`id`, `title`, `color`), `title`, exact `actor` |
| `.note.created` | `gitlab.note.created.v1` | `notes` + `system_note_metadata` + `{merge_request,issue,commit}_user_mentions` | `INSERT` | `noteable_type`, `noteable_id`, `noteable_iid`, `discussion_id`, `system`, `system_action`, `confidential`, `internal`, `body_preview` (UTF-8 capped), `mentions` (`@user`, `@group/path`) |
| `.note.resolved` | `gitlab.note.resolved.v1` | `notes` | `UPDATE` (`resolved_at`: `NULL → non-NULL`) | `transition`, `discussion_id`, `noteable_type`, `noteable_iid`, `resolved_by` |

### Domain 4 — CI/CD Pipelines, Ref Health, Jobs, Tests & Deployments

| NATS Subject Suffix | CloudEvents `type` | Source Table(s) | Trigger | Key `data` Fields |
| --- | --- | --- | --- | --- |
| `.pipeline.success` / `.failed` / `.canceled` / `.manual` | `gitlab.pipeline.<status>.v1` | `p_ci_pipelines` (`publish_via_partition_root=true`) | Terminal status transition (non-terminal dropped by default) | `transition`, `ref`, `sha`, `before_sha`, `tag`, `source`, `duration`, `protected`, `failure_reason`, `merge_request_id`, `yaml_errors` (capped) |
| `.ref.broken` / `.ref.recovered` | `gitlab.ref.<broken\|recovered>.v1` | `ci_refs` | `UPDATE` where branch health flips passing ↔ failing | `ref_path` (e.g. `refs/heads/main`), `transition` |
| `.job.failed` / `.job.succeeded` / `.job.canceled` | `gitlab.job.<verb>.v1` | `p_ci_builds` (deduplicated per build, togglable via `emit.include_jobs`) | Terminal job status transition | `transition`, `name`, `stage_idx`, `ref`, `pipeline_id`, `exit_code`, `failure_reason`, `allow_failure`, `retried`, `runner_id`, `queue_wait_sec`, `duration_sec` |
| `.test.failed` | `gitlab.test.failed.v1` | `ci_unit_test_failures` + `ci_unit_tests` | `INSERT` | `suite_name`, `test_name`, `key_hash`, `build_id`, `failed_at` |
| `.deployment.success` / `.failed` / `.canceled` | `gitlab.deployment.<status>.v1` | `deployments` + `environments` | Terminal status transition | `transition`, `environment`, `tier`, `ref`, `sha`, `tag`, `external_url` |

### Domain 5 — Terraform State, Container Registry, Packages, Releases, Mirrors & KAS

| NATS Subject Suffix | CloudEvents `type` | Source Table(s) / Input | Trigger | Key `data` Fields |
| --- | --- | --- | --- | --- |
| `.terraform.state_applied` | `gitlab.terraform.state_applied.v1` | `terraform_state_versions` + `terraform_states` | `INSERT` | `state_name`, `version`, `version_id`, `ci_build_id`, `verification_state`, `is_encrypted` |
| `.terraform.state_locked` / `.state_unlocked` | `gitlab.terraform.<state_locked\|state_unlocked>.v1` | `terraform_states` | `UPDATE` where `lock_xid` toggles | `transition`, `state_name`, `lock_xid`, `locked_at` |
| `.registry.push` / `.registry.delete` | `gitlab.registry.<push\|delete>.v1` | HTTP `POST /registry` (Bearer-verified) | Docker/OCI manifest & index `push`/`delete` only (drops `pull` and raw layer blobs) | `repository`, `tag`, `digest`, `media_type`, `size` |
| `.package.published` / `.helm.published` | `gitlab.<package\|helm>.published.v1` | `packages_packages` + `packages_package_files` + `packages_helm_file_metadata` | `INSERT` / status → `default` | `package_type`, `name`, `version`, `file_name`, `size`, `sha256`, `helm_channel`, `helm_metadata` |
| `.release.created` | `gitlab.release.created.v1` | `releases` | `INSERT` | `tag`, `name`, `sha`, `released_at` |
| `.mirror.failed` / `.mirror.synced` | `gitlab.mirror.<failed\|synced>.v1` | `remote_mirrors` | `UPDATE` on `update_status` → `failed`/`finished` | `transition`, `remote_name`, `update_status`, `last_error`, `only_protected_branches` (zero credentials) |
| `.kas.event` | `gitlab.kas.event.v1` | `agent_activity_events` | `INSERT` | `agent_id`, `kind`, `level`, `detail` |

### Domain 6 — Security & Admin Audit Stream (CE-Compatible)

#### Security Stream (`<prefix>.security.<entity>.<verb>`)

| NATS Subject | CloudEvents `type` | Source Table(s) | Trigger | Key `data` Fields |
| --- | --- | --- | --- | --- |
| `<prefix>.security.pat.created` / `.revoked` | `gitlab.security.pat.<verb>.v1` | `personal_access_tokens` | `INSERT` / `revoked` flip (drops `last_used_at` churn) | `name`, `scopes`, `expires_at`, `impersonation`, `sudo`, `user` (no `token_digest`) |
| `<prefix>.security.pat.new_ip` | `gitlab.security.pat.new_ip.v1` | `personal_access_token_last_used_ips` | `INSERT` | `pat_id`, `pat_name`, `user`, `ip_address` |
| `<prefix>.security.oauth_token.created` / `.revoked` | `gitlab.security.oauth_token.<verb>.v1` | `oauth_access_tokens` | `INSERT` / `revoked_at` set | `application_id`, `scopes`, `user` (no token) |
| `<prefix>.security.auth.success` / `.failed` | `gitlab.security.auth.<result>.v1` | `authentication_events` | `INSERT` | `user_name`, `provider`, `ip_address`, `result` |
| `<prefix>.security.job_token.cross_project` | `gitlab.security.job_token.cross_project.v1` | `ci_job_token_authorizations` | `INSERT` / `UPDATE` | `origin_project`, `origin_project_id`, `accessed_project`, `accessed_project_id`, `job_token_policies` |
| `<prefix>.security.commit.signature` | `gitlab.security.commit.signature.v1` | `gpg_signatures` | `INSERT` / `UPDATE` on `verification_status` | `commit_sha`, `verification_status`, `committer_email`, `gpg_key_primary_keyid` |
| `<prefix>.security.key.created` / `.deleted` | `gitlab.security.key.<verb>.v1` | `keys` | `INSERT` / `DELETE` | `title`, `type`, `usage_type`, `fingerprint_sha256`, `expires_at` (no key body) |
| `<prefix>.security.kas_token.created` / `.revoked` | `gitlab.security.kas_token.<verb>.v1` | `cluster_agent_tokens` | `INSERT` / `status` change | `agent_id`, `name`, `status` (no `token_encrypted`) |

#### Admin & Operational Stream (`<prefix>.admin.<entity>.<verb>`)

| NATS Subject | CloudEvents `type` | Source Table(s) | Trigger | Key `data` Fields |
| --- | --- | --- | --- | --- |
| `<prefix>.admin.member.added` / `.updated` / `.removed` | `gitlab.admin.member.<verb>.v1` | `members` | `INSERT` / `access_level` change / `DELETE` | `source_type`, `source_path`, `target_user`, `access_level`, `role_name`, `expires_at` |
| `<prefix>.admin.protection.created` / `.updated` / `.deleted` | `gitlab.admin.protection.<verb>.v1` | `protected_branches` + `protected_branch_{push,merge}_access_levels` | `INSERT` / `UPDATE` / `DELETE` | `branch_pattern`, `allow_force_push`, `code_owner_approval_required`, `access_level` |
| `<prefix>.admin.ci_variable.created` / `.updated` / `.deleted` | `gitlab.admin.ci_variable.<verb>.v1` | `ci_variables` + `ci_group_variables` | `INSERT` / `UPDATE` / `DELETE` | `scope`, `key`, `environment_scope`, `protected`, `masked`, `hidden` (no value) |
| `<prefix>.admin.web_hook.created` / `.updated` / `.deleted` | `gitlab.admin.web_hook.<verb>.v1` | `web_hooks` | `INSERT` / `UPDATE` / `DELETE` | `type`, `name`, `enabled_events` (no URL or token) |
| `<prefix>.admin.ci_settings.updated` | `gitlab.admin.ci_settings.updated.v1` | `project_settings` + `project_ci_cd_settings` | `UPDATE` on security toggles | `allow_merge_without_pipeline`, `runner_registration_enabled`, `job_token_scope_enabled`, `inbound_job_token_scope_enabled`, `merge_trains_enabled`, `merge_pipelines_enabled`, `allow_fork_pipelines_to_run_in_parent_project` |
| `<prefix>.admin.project.created` / `.updated` / `.deleted` | `gitlab.admin.project.<verb>.v1` | `projects` | `INSERT` / `archived`, `visibility_level`, `pending_delete` change / `DELETE` | `path`, `visibility_level`, `archived`, `pending_delete` |
| `<prefix>.admin.project.updated` | `gitlab.admin.project.updated.v1` | `routes` | `UPDATE` where a project's full path changes: it, or a group above it, was renamed or transferred | the same, and `previous_path` |
| `<prefix>.admin.group.created` / `.deleted` | `gitlab.admin.group.<verb>.v1` | `namespaces` (`type='Group'`) | `INSERT` / `DELETE` | `path`, `visibility_level`, `parent_id` |
| `<prefix>.admin.runner.registered` / `.updated` / `.deleted` | `gitlab.admin.runner.<verb>.v1` | `instance_type_ci_runners` + `instance_type_ci_runner_machines` | `INSERT` / `active`, `locked`, `version` change / `DELETE` (drops heartbeat churn) | `runner_id`, `name`, `active`, `locked`, `version`, `platform`, `architecture`, `executor_type` (no token) |
| `<prefix>.admin.audit.recorded` | `gitlab.admin.audit.recorded.v1` | `audit_events` (`publish_via_partition_root=true`) | `INSERT` | `author_id`, `entity_id`, `entity_type`, `details` |
| `<prefix>.admin.stream.slot_reset` | `gitlab.admin.stream.slot_reset.v1` | Internal (`pgcdc`) | Replication slot invalidated (`max_slot_wal_keep_size` exceeded) | `slot_name`, `reason` |

---

## Security & Secret-Stripping Contract

Every published table uses an explicit PostgreSQL 15+ column allowlist and explicit column-level `GRANT SELECT (...)`. The following columns are **never granted, never replicated, and never emitted** (enforced by automated contract & PostgreSQL 17 integration tests):

| Table | Excluded Columns |
| --- | --- |
| `users` | `encrypted_password`, `email`, `reset_password_token`, `confirmation_token`, `unlock_token`, `feed_token`, `incoming_email_token`, `otp_secret`, `encrypted_otp_secret*`, `otp_backup_codes`, `static_object_token_encrypted`, `current_sign_in_ip`, `last_sign_in_ip` |
| `personal_access_tokens` | `token_digest` |
| `oauth_access_tokens` | `token`, `refresh_token` |
| `ci_variables`, `ci_group_variables` | `encrypted_value`, `encrypted_value_salt`, `encrypted_value_iv` |
| `web_hooks` | `encrypted_token*`, `encrypted_url*`, `encrypted_url_variables*`, `encrypted_custom_headers*`, `signing_token` |
| `remote_mirrors` | `encrypted_credentials*`, `url` |
| `p_ci_builds`, `cluster_agent_tokens`, `instance_type_ci_runners` | `token_encrypted` |
| `projects`, `namespaces` | `runners_token`, `runners_token_encrypted`, `saml_discovery_token`, `external_webhook_token`, `import_url` |
| `project_settings` | `encrypted_cube_api_key*`, `encrypted_product_analytics_*`, `product_analytics_instrumentation_key` |
| `keys` | `key` (emits only `fingerprint_sha256` & metadata) |
| `merge_request_diff_files` | `diff` (emits only paths & file flags) |
| `notes`, `issues`, `merge_requests`, `releases` | `*_html` rendered HTML caches |

> **Consumer guidance:** Fields such as `body_preview`, `commit_title`, and MR/issue `title` are user-controlled untrusted text. Downstream consumers triggering privileged automation (e.g. on `.note.created` or `mentions`) should enforce an explicit `actor.username` allowlist and `!actor.is_bot`.

---

## Quickstart

### 1. Enable Logical Replication & Registry Notifications in `gitlab.rb`

```ruby
# PostgreSQL logical replication (loopback-only — no external PG exposure)
postgresql['wal_level'] = 'logical'
postgresql['max_replication_slots'] = 4
postgresql['max_wal_senders'] = 4
postgresql['max_slot_wal_keep_size'] = '2GB'
postgresql['listen_address'] = '127.0.0.1'
postgresql['md5_auth_cidr_addresses'] = ['127.0.0.1/32']

# Optional: Container Registry push/delete notifications -> gitlab-jetstream /registry
registry['notifications'] = [
  {
    'name' => 'gitlab-jetstream',
    'url' => 'http://127.0.0.1:9095/registry',
    'timeout' => '500ms',
    'threshold' => 5,
    'backoff' => '1s',
    'headers' => {
      'Authorization' => ['Bearer <shared-registry-bearer-token>']
    }
  }
]
```

Apply with `gitlab-ctl reconfigure` and restart PostgreSQL once if changing `wal_level` from `replica` to `logical`.

### 2. Apply Least-Privilege Bootstrap SQL

`bootstrap-sql` outputs idempotent PostgreSQL 15+ SQL (with `to_regclass(...)` guards around optional tables for cross-version compatibility):

```bash
gitlab-jetstream bootstrap-sql \
  --role gitlab_stream \
  --publication gitlab_stream_events \
  | gitlab-psql
```

Set a strong password for the replication role:

```sql
ALTER ROLE gitlab_stream WITH PASSWORD '<generated-secret>';
```

### 3. Configure

Start from [config.example.yaml](./config.example.yaml). Every configuration field can also be overridden via `GITLAB_STREAM_*` environment variables (e.g. `GITLAB_STREAM_POSTGRES_DSN`, `GITLAB_STREAM_NATS_URL`, `GITLAB_STREAM_HTTP_REGISTRY_BEARER_TOKEN`).

For local debugging without NATS, set `nats.mode: stdout` (or `GITLAB_STREAM_NATS_MODE=stdout`) to emit JSONL directly to stdout.

### 4. Run Read-Only Preflight Verification

```bash
gitlab-jetstream verify --config /etc/gitlab-jetstream/config.yaml
```

Checks PostgreSQL connectivity, `wal_level=logical`, `REPLICATION` privilege, publication existence, replication slot status, schema compatibility across all expected tables/columns, and NATS connectivity + stream presence (strictly read-only — never mutates NATS or PostgreSQL).

### 5. Serve & Tail Live Events

```bash
# Run CDC consumer + /registry webhook receiver + /healthz /readyz /metrics
gitlab-jetstream serve --config /etc/gitlab-jetstream/config.yaml

# Watch live colorized events on NATS JetStream
gitlab-jetstream tail --config /etc/gitlab-jetstream/config.yaml "gitlab.>"
gitlab-jetstream tail --config /etc/gitlab-jetstream/config.yaml --deliver last --json "gitlab.security.>"
```

---

## CLI Reference

| Command | Description | Key Flags |
| --- | --- | --- |
| `gitlab-jetstream serve` | Run PG logical replication consumer, `/registry` HTTP receiver, and observability server | `--config <path>` |
| `gitlab-jetstream bootstrap-sql` | Print idempotent PG 15+ role, column grants, and publication SQL | `--role`, `--publication`, `--include-jobs=true\|false` |
| `gitlab-jetstream verify` | Read-only preflight checks against PG and NATS JetStream | `--config <path>` |
| `gitlab-jetstream tail [subject]` | Live colorized JetStream event viewer (defaults to `<prefix>.>`) | `--config`, `--deliver new\|last\|all`, `--json`, `--no-color` |
| `gitlab-jetstream version` | Print binary version | — |

---

## Observability

The HTTP server (`http.listen_addr`, default `127.0.0.1:9095`) exposes:

- `GET /healthz` — liveness probe (`200 OK`)
- `GET /readyz` — readiness probe (`200 OK` only when both PostgreSQL replication and NATS sink are connected; `503` otherwise)
- `GET /metrics` — Prometheus metrics:
  - `gitlab_stream_events_published_total{source,domain,verb}`
  - `gitlab_stream_events_dropped_total{table,reason}`
  - `gitlab_stream_publish_errors_total{source}`
  - `gitlab_stream_pg_connected` & `gitlab_stream_nats_connected`
  - `gitlab_stream_pg_wal_lag_bytes` & `gitlab_stream_pg_flushed_lsn`
  - `gitlab_stream_pg_reconnects_total` & `gitlab_stream_pg_slot_resets_total`
  - `gitlab_stream_schema_mismatch_total{table,column}`
  - `gitlab_stream_last_event_timestamp_seconds`
  - `gitlab_stream_cache_entities{kind}`
- `POST /registry` — constant-time Bearer-authenticated OCI/Docker Registry notification receiver

---

## Operations & Upgrades

- **Disk protection:** `max_slot_wal_keep_size = '2GB'` bounds retained WAL if `gitlab-jetstream` is offline for an extended outage. If PostgreSQL invalidates the slot, `gitlab-jetstream` automatically drops/recreates it on reconnect, refreshes its cache, increments `gitlab_stream_pg_slot_resets_total`, and emits `<prefix>.admin.stream.slot_reset` so downstream consumers can reconcile.
- **PostgreSQL major upgrades (`gitlab-ctl pg-upgrade`):**
  1. Stop `gitlab-jetstream`.
  2. Drop the replication slot: `SELECT pg_drop_replication_slot('gitlab_stream');`
  3. Run `gitlab-ctl pg-upgrade`.
  4. Start `gitlab-jetstream` (the slot auto-recreates on boot).
- **GitLab schema drift:** On every connect, `gitlab-jetstream` inspects `information_schema.columns`, logs any renamed/missing columns, and increments `gitlab_stream_schema_mismatch_total{table,column}` without crashing.

---

## Development & Testing

A reproducible Nix flake provides Go, `golangci-lint`, `go-task`, `natscli`, `nats-server`, and `postgresql_17`:

```bash
nix develop

task vet                # go vet ./...
task lint               # golangci-lint run ./...
task test               # offline unit tests with -race (all 6 domains + secret-stripping invariants)
task test:integration   # real PostgreSQL 17 + real nats-server -js end-to-end & crash-restart tests
task build              # static CGO_ENABLED=0 binary -> bin/gitlab-jetstream
```

See [DESIGN.md](./DESIGN.md) for the deeper architecture notes and specification.

## License

MIT — see [LICENSE](./LICENSE).
