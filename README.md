# gitlab-stream

Unified GitLab event stream in Go: PostgreSQL 15+ logical replication (`pgoutput`) + Container Registry notifications → NATS JetStream.

Turns self-hosted GitLab CE into a durable, secret-free, GitHub-App-grade + Enterprise-Audit-grade domain event bus without modifying GitLab's database schema or maintaining per-repository webhooks.

## Design Specification

See [DESIGN.md](./DESIGN.md) for the full architecture, verified PostgreSQL 17 table & secret-stripping publication contract, canonical `v1` event envelope, subject hierarchy, Go service design, and phased rollout plan.

## License

MIT — see [LICENSE](./LICENSE).
