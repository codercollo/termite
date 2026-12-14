# Termite Build Context

- **Current Phase:** Phase 4 — gRPC and REST server, client
- **Files Completed:** 35 / 51 (Phase 0: 12, Phase 1: 4, Phase 2: 4, Phase 3: 4, Phase 4: 11)
- **Last Updated:** 2026-12-14

## Completed Files

- `proto/kv.proto` — Public gRPC/Protobuf KV service and vector clock context definitions.
- `internal/config/config.go` — Viper-based configuration loader with defaults, `.env` file support, and environment overrides.
- `internal/server/logger.go` — Structured Zerolog logger constructor.
- `internal/server/auth.go` — Constant-time SHA-256 API key validation (gRPC interceptor + HTTP middleware) and mutual TLS loader.
- `internal/server/rpc_kv.go` — REST handlers (`PUT/GET/DELETE /v1/kv/{key}`, `GET /v1/cluster`, `/healthz`) with URL-safe base64 keys and `KVBackend` interface.
- `internal/server/server.go` — Dual gRPC + HTTP server managed with `errgroup` and graceful shutdown.
- `internal/server/server_test.go` — Server auth, lifecycle, and base64 KV backend tests.
- `client/client.go` — Go client supporting `Put`, `Get`, `Delete`, `ClusterStatus`, `WithAPIKey`, `WithContext`, and `WithTTL`.
- `client/client_test.go` — Client round-trip, context read-modify-write, and cluster status tests.
- `cmd/termite/main.go` — Node entrypoint wiring config, storage engine, server, and signal-driven graceful shutdown.
- `Dockerfile` — Multi-stage Alpine build running as unprivileged `termite` user with `0700` data directory permissions.

## Remaining Files in Current Phase

- None (Phase 4 complete). Next phase: **Phase 5 — Hash ring and data partitioning** (`internal/ring/ring.go`, `internal/ring/ring_test.go`, `internal/cluster/rebalance.go`).

## Dependencies & Toolchain

- Module `github.com/codercollo/termite` (Go 1.24).

## Decisions, Open Questions & Notes

- Preserving exact 51-file count from `project-structure.txt`; `db.dbml` schema (`termite` and `public` tables) retained as schema reference.
