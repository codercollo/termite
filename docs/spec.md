# Termite: Product Specification

## 1. Summary
Termite is a key-value store written in Go. It runs embedded in an application as a package, or as a replicated cluster that stays available when nodes fail.

```sh
go get github.com/codercollo/termite
```

## 2. Users
Developers who need a lightweight store for sessions, carts, preferences, caches and deduplication, without running a large database.

## 3. Modes
| Mode | Use | Guarantee |
|---|---|---|
| Embedded | One process, local disk | Strongly consistent, supports `PutIfAbsent` |
| Cluster | Several nodes, gRPC and REST | Highly available, eventually consistent, tunable quorum |

## 4. Operations
| Operation | Embedded | Cluster | Notes |
|---|---|---|---|
| `Put(key, value)` | Yes | Yes | Optional TTL |
| `Get(key)` | Yes | Yes | Cluster may return several conflicting versions |
| `Delete(key)` | Yes | Yes | |
| `PutIfAbsent(key, value)` | Yes | No | One winner among concurrent callers |

```go
db, err := termite.Open("./data")
defer db.Close()

err = db.Put(ctx, []byte("user:1"), []byte("Collins"))
val, err := db.Get(ctx, []byte("user:1"))
```

```go
c, err := client.New("localhost:8080", client.WithAPIKey(key))
res, err := c.Get(ctx, "cart:9")        // res.Values, res.Context
err = c.Put(ctx, "cart:9", merged, client.WithContext(res.Context))
```

A client resolves conflicting versions by writing a merged value with the returned context.

## 5. Limits
| Item | Limit |
|---|---|
| Key | 1 KB |
| Key and value together | 10 KB |

## 6. Requirements
- **Durability:** a write is synced to the commit log before it is acknowledged
- **Partitioning:** adding or removing a node moves only the affected key ranges
- **Replication:** N copies on distinct nodes, spread across zones when configured
- **Consistency:** N, W and R are configurable; default N=3, W=2, R=2
- **Availability:** reads and writes continue when one of three replicas is down
- **Repair:** replicas converge after temporary and permanent failures
- **Latency target:** p99 under 10 ms within one zone at 1,000 operations per second on three 2 vCPU nodes with SSDs
- **Security:** API keys for clients, mutual TLS between nodes
- **Operations:** structured logs, health check, cluster status, graceful shutdown

## 7. API
| RPC | REST |
|---|---|
| `Put` | `PUT /v1/kv/{key}` |
| `Get` | `GET /v1/kv/{key}` |
| `Delete` | `DELETE /v1/kv/{key}` |
| `ClusterStatus` | `GET /v1/cluster` |

Keys in REST paths are URL-safe base64. Node-to-node RPCs are private.

## 8. Non-goals
Transactions, range queries, secondary indexes, automatic provisioning of servers, a web interface.

Cluster mode must not be used where only one of two concurrent writers may win, such as payment deduplication. Use embedded mode with `PutIfAbsent` for that.

## 9. Build order
1. Commit log and crash recovery
2. Memtable and SSTable flush
3. Bloom filter and compaction
4. gRPC and REST server, client
5. Hash ring and data partitioning
6. Replication and quorum
7. Vector clocks and read repair
8. Gossip, sloppy quorum and hinted handoff
9. Merkle tree repair and failure testing

## 10. Acceptance criteria
- Acknowledged writes survive a killed process
- 100 concurrent `PutIfAbsent` calls on one key produce one winner
- A three-node cluster serves reads and writes with one node stopped
- A returning node receives the writes it missed
- A node with an erased disk is restored by repair
- Concurrent writes are returned as separate versions, never silently dropped
