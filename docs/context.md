# Termite Build Context

- **Current Phase:** Phase 2 — Memtable and SSTable flush
- **Files Completed:** 20 / 51 (Phase 0: 12, Phase 1: 4, Phase 2: 4)
- **Last Updated:** 2026-12-13

## Completed Files

- `internal/storage/memtable.go` — Skip-list memtable with per-key size tracking, Bloom pre-check, tombstones, and TTL expiration helpers.
- `internal/storage/sstable.go` — Immutable SSTable writer/reader with CRC32-checksummed records, sparse index, Bloom filter section, and footer magic/offset validation.
- `internal/storage/engine.go` — Storage engine orchestrating WAL recovery, active/immutable memtables, SSTable flushes at threshold, and read lookups.
- `termite.go` — Embedded `DB` API (`Open`, `Close`, `Put`, `Get`, `Delete`, `PutIfAbsent`) with key/entry size enforcement and TTL option support.

## Remaining Files in Current Phase

- None (Phase 2 complete). Next phase: **Phase 3 — Bloom filter and compaction** (`internal/storage/bloom.go`, `internal/storage/compaction.go`, `internal/storage/engine_test.go`, `termite_test.go`).

## Dependencies & Toolchain

- Module `github.com/codercollo/termite` (Go 1.24).

## Decisions, Open Questions & Notes

- Preserving exact 51-file count from `project-structure.txt`; `db.dbml` schema (`termite` and `public` tables) retained as schema reference.
