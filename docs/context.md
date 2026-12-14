# Termite Build Context

- **Current Phase:** Phase 5 — Hash ring and data partitioning
- **Files Completed:** 38 / 51 (Phase 0: 12, Phase 1: 4, Phase 2: 4, Phase 3: 4, Phase 4: 11, Phase 5: 3)
- **Last Updated:** 2026-12-14

## Completed Files

- `internal/ring/ring.go` — Thread-safe consistent hash ring with virtual nodes and rack/zone-aware replica preference lists.
- `internal/ring/ring_test.go` — Unit tests verifying key distribution uniformity, minimal key movement on node addition, and zone diversity.
- `internal/cluster/rebalance.go` — Partition rebalancer streaming affected key batches to newly responsible replica nodes.

## Remaining Files in Current Phase

- None (Phase 5 complete). Next phase: **Phase 6 — Replication, vector clocks, and tunable quorum** (`internal/version/vclock.go`, `internal/version/vclock_test.go`, `internal/cluster/coordinator.go`, `internal/cluster/hinted_handoff.go`, `internal/cluster/quorum_test.go`).

## Dependencies & Toolchain

- Module `github.com/codercollo/termite` (Go 1.24).

## Decisions, Open Questions & Notes

- Preserving exact 51-file count from `project-structure.txt`; `db.dbml` schema (`termite` and `public` tables) retained as schema reference.
