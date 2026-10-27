# Architecture and scope — 2026-10-23

Reviewed commit: `334bd0a`. Starting working tree clean. Source instructions: CONTRIBUTING.md, CLAUDE.md. User scope is the production readiness of the whole system; this round includes only review and reporting.

- Primary language Go; go.mod `go 1.26.0`, `toolchain go1.26.9`; runtime environment `go1.26.9 linux/amd64`. The Makefile defines build/test/vet/fmt/race/lint gates. The JS/TS website and the JS/Python/Java SDK examples are additional surfaces.
- Embedded entry `pkg/engine.Open`; CLI/server/migrate tools in `cmd/`; the standalone server opens native wire and MySQL listeners. MySQL entry `cmd/cobaltdb-server/main.go:289` → `pkg/protocol.NewMySQLServer`.
- SQL: `pkg/query` → `pkg/engine` → `pkg/catalog` → B-tree/buffer pool/WAL/disk. Transaction lifecycle `pkg/txn`. File ownership, commit visibility and restore are the main data-integrity boundaries.
- `webui/server.go` HTTP API: query, schema, tables, history, saved queries, token management. Bearer/cookie tokens, roles, table permission list, CSRF and rate limiter are present. It was verified by execution that history records have no token ownership.
- Argon2 for authentication; AES-GCM and a separate salt file for disk encryption. TLS and replication authentication options are present. Authentication without TLS on an external interface is rejected by the server.
- Replication is statement-based; no production guarantee of automatic election/consensus/failover. `pkg/engine/replication_master.go` describes the limits of applying transaction statements one by one on the replica and of nondeterministic SQL.
- Deployment surface: Dockerfile, three Compose files, monitoring and GitHub Actions. CI runs Go verify/lint/race and a nightly concurrency repeat; container startup, npm/SDK, release failure injection and govulncheck are not in the existing workflow.
- The website is a separate build/test/lint surface with Vite/TypeScript. The SDKs are limited to example wrappers in the existing docs.
- Tests are under `pkg`, `integration`, `test`, `cmd`, `webui`. The proofs use temporary DBs, subprocess barriers, an HTTP recorder and Go test overlays without touching real data.
- This scan does not claim that all 48 separate security checks were fully executed. It includes a broad architecture review, three parallel area reviews, the standard gates and priority runnable proofs; live infrastructure, production SLO/RPO/RTO and certification of every SDK client were not covered.
