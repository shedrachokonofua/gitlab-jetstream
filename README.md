# gitlab-stream

Unified GitLab event stream in Go: PostgreSQL 15+ logical replication (`pgoutput`) + Container Registry notifications → NATS JetStream.

Turns self-hosted GitLab CE into a durable, secret-free, GitHub-App-grade + Enterprise-Audit-grade domain event bus without modifying GitLab's database schema or maintaining per-repository webhooks.

## Highlights

- **Zero GitLab DB schema changes** — uses `REPLICA IDENTITY DEFAULT` and a bootstrapped bounded in-memory transition cache; safe across Rails migrations and GitLab upgrades.
- **Secrets never leave PostgreSQL** — PostgreSQL 15+ publication column allowlists strip all encrypted credentials, tokens, password hashes, OTP secrets, and multi-MB diff blobs at the `pgoutput` encoder.
- **CNCF CloudEvents 1.0 JSON** — canonical versioned envelope with `Nats-Msg-Id` JetStream deduplication, `PubAck`-gated LSN advancement, and deterministic `actor.is_bot` flags.
- **6 Complete Event Domains** — Code & Git, Merge Requests & Reviews, Issues & Mentions, CI/CD Pipelines/Ref Health/Jobs/Tests/Deployments, Terraform/Registry/Packages/Helm/Releases/Mirrors/KAS, and CE-compatible Security & Admin Audit streams.
- **Single Static Binary** — built with `CGO_ENABLED=0` on `distroless/static:nonroot`.

## Quickstart

### 1. Enable Logical Replication in `gitlab.rb`

```ruby
postgresql['wal_level'] = 'logical'
postgresql['max_replication_slots'] = 4
postgresql['max_wal_senders'] = 4
postgresql['max_slot_wal_keep_size'] = '2GB'
postgresql['listen_address'] = '127.0.0.1'
postgresql['md5_auth_cidr_addresses'] = ['127.0.0.1/32']
```

### 2. Generate & Apply Least-Privilege Bootstrap SQL

```bash
gitlab-stream bootstrap-sql \
  --role gitlab_stream \
  --publication gitlab_stream_events \
  | gitlab-psql
```

Set a password for the `gitlab_stream` role:

```sql
ALTER ROLE gitlab_stream WITH PASSWORD '<generated-secret>';
```

### 3. Configure & Verify

Copy [config.example.yaml](./config.example.yaml) to `config.yaml` (or override any setting with `GITLAB_STREAM_*` environment variables), then run preflight checks:

```bash
gitlab-stream verify --config /etc/gitlab-stream/config.yaml
```

### 4. Run

```bash
gitlab-stream serve --config /etc/gitlab-stream/config.yaml
```

### 5. Tail Live Events

```bash
gitlab-stream tail --config /etc/gitlab-stream/config.yaml "gitlab.>"
```

## Development

Enter the Nix dev shell (provides Go, `golangci-lint`, `go-task`, `natscli`, `nats-server`, and `postgresql_17`):

```bash
nix develop
task test               # offline unit tests with -race
task test:integration   # real PostgreSQL 17 + nats-server -js end-to-end tests
task vet                # go vet ./...
task lint               # golangci-lint run ./...
task build              # static binary -> bin/gitlab-stream
```

## Design Specification

See [DESIGN.md](./DESIGN.md) for the full architecture, verified PostgreSQL 15+/17 table & secret-stripping publication contract, CloudEvents 1.0 event envelope, subject hierarchy, Go service design, and testing strategy.

## License

MIT — see [LICENSE](./LICENSE).
