# Termite: System Design

## 1. Architecture
```
              client (gRPC / REST)
                       |
                       v
        +-----------------------------+
        | Node A (coordinator)        |
        | API -> ring -> replication  |
        | gossip, hints, repair       |
        | storage engine              |
        +-----------------------------+
             |                  |
             v                  v
          Node B             Node C
```
All nodes have the same role. The node that receives a request coordinates it. CAP position: available and partition tolerant in cluster mode.

## 2. Stack
| Concern | Choice |
|---|---|
| Language | Go |
| API | gRPC, Protocol Buffers, gRPC-Gateway, Swagger |
| Config and logs | Viper, Zerolog (server); `log/slog` (package) |
| Lifecycle | errgroup, graceful shutdown |
| Hashing | xxhash for placement, SHA-256 for Merkle trees |
| Tests | Testify, gomock, race detector |
| Delivery | Multi-stage Docker, Docker Compose, Make, GitHub Actions |

## 3. Storage engine
**Write path**
1. Append a checksummed record to the commit log and `fsync`, batching concurrent writes.
2. Insert into the memtable (sorted skip list).
3. At 4 MB, freeze the memtable and flush it to an SSTable.
4. Remove the log segment once the SSTable is durable.

**Read path**
1. Active and frozen memtables.
2. For each SSTable, newest first: check its Bloom filter, then its sparse index and data block.

**SSTable layout:** data blocks, index, Bloom filter (about 1% false positives), footer. Files are immutable, and a manifest replaced by atomic rename lists the live ones.

**Compaction:** size-tiered. It drops overwritten values and expired tombstones.

**Recovery:** load the manifest, replay the log, discard a torn final record.

## 4. Partitioning and replication
- Keys and nodes are placed on a hash ring; each node has 128 virtual nodes by default, adjustable to its capacity
- A key's replicas are the first N distinct physical nodes clockwise, preferring different zones
- When membership changes, affected ranges are streamed to their new owners, and the old copy is kept until they confirm

## 5. Quorum
The coordinator sends to all N replicas and returns after W write or R read acknowledgements. `W + R > N` makes read and write sets overlap, but only while quorum is strict. With sloppy quorum enabled, a read can be stale.

## 6. Versioning
Each value carries a vector clock of `(node, counter)` pairs.

| Comparison | Result |
|---|---|
| One clock dominates | Newer version replaces older |
| Neither dominates | Both kept as siblings |

The coordinator increments its own counter on write. Reads return all siblings and a context that the next write must include. Stale replicas are updated after a read (read repair). Clocks are capped at 10 entries, dropping the oldest, which can cause extra siblings.

A delete writes a tombstone, kept for 7 days. A node offline longer than that must be wiped before rejoining, or deleted data can return.

## 7. Failure handling
**Detection:** every second each node raises its heartbeat counter and gossips its membership list to random peers. A node is marked down only when a second peer also reports a stalled counter. Seed nodes are used to join.

**Temporary failure:** with sloppy quorum, the next healthy node accepts the write and stores a hint. It delivers the hint when the owner returns.

**Permanent failure:** replicas compare Merkle trees per key range and exchange only the differing buckets.

**Zone outage:** zone-aware placement keeps copies elsewhere.

| Failure | Result |
|---|---|
| Fewer than W healthy nodes | Write returns unavailable |
| Write times out | Outcome unknown; safe to retry, may create a sibling |
| Disk full | Node rejects writes |
| Corrupt record | Checksum fails; value is read from another replica and repaired |

## 8. Security
API keys compared by hash, mutual TLS between nodes, request size limits, data directory readable only by the service user.

## 9. Testing
- Unit tests for encoding, ring, clocks, Bloom filter and Merkle tree
- Crash tests that kill the process during writes, flush and compaction
- Fuzz tests for log and SSTable decoding
- Docker Compose tests that stop, partition and wipe nodes
- Benchmarks for read and write paths in CI
