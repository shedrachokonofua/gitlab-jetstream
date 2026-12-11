# gitlab-stream

Unified GitLab event stream in Go: PostgreSQL 15+ logical replication (`pgoutput`) + Container Registry notifications → NATS JetStream.

Turns self-hosted GitLab CE into a durable, secret-free, GitHub-App-grade + Enterprise-Audit-grade domain event bus without modifying GitLab's database schema or maintaining per-repository webhooks.

## Design Specification

See [DESIGN.md](./DESIGN.md) for the full architecture, verified PostgreSQL 15+/17 table & secret-stripping publication contract, CloudEvents 1.0 event envelope, subject hierarchy, Go service design, and testing strategy.

## License

MIT — see [LICENSE](./LICENSE).
