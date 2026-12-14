<p align="center">
  <img src="docs/mascot.svg" alt="Termite mascot" width="180">
</p>

<h1 align="center">Termite</h1>

<p align="center">A small key-value store for Go. Embed it in your app or run it as a cluster.</p>

## Features

- **Embedded store:** WAL crash recovery, memtables, SSTables, bloom filters, compaction and `PutIfAbsent`
- **Cluster mode:** consistent hashing, zone awareness, gossip membership, vector clocks, tunable quorum, hinted handoff and Merkle tree anti-entropy
- **Availability:** stays available when a replica is down
- **Interfaces:** HTTP/REST, gRPC and a [Go client package](client/)

## Install

```bash
go get github.com/codercollo/termite
```

## Usage

### Embedded

```go
ctx := context.Background()

db, err := termite.Open("./data")
if err != nil {
	log.Fatal(err)
}
defer db.Close()

if err := db.Put(ctx, []byte("user:1"), []byte("Collins")); err != nil {
	log.Fatal(err)
}

val, err := db.Get(ctx, []byte("user:1"))
if err != nil {
	log.Fatal(err)
}
fmt.Println(string(val))
```

### Cluster

Start three nodes:

```bash
docker compose up -d --build
```

The nodes serve HTTP on ports `8081`, `8082` and `8083`. Connect with the Go client:

```go
c, err := client.New("http://localhost:8081", client.WithAPIKey(key))
if err != nil {
	log.Fatal(err)
}

res, err := c.Get(ctx, "cart:9") // res.Values, res.Context
if err != nil {
	log.Fatal(err)
}

merged := merge(res.Values) // merge is your own conflict resolution function

if err := c.Put(ctx, "cart:9", merged, client.WithContext(res.Context)); err != nil {
	log.Fatal(err)
}
```

## Consistency

The cluster is **eventually consistent**. Concurrent writes are returned as separate values (`res.Values`) with causal context (`res.Context`) for you to merge.

> [!WARNING]
> `PutIfAbsent` is available in embedded mode only. Do not use a cluster to deduplicate payments.

## Development

| Command          | Description                                     |
| ---------------- | ----------------------------------------------- |
| `make build`     | Build all packages and the `cmd/termite` binary |
| `make test`      | Run unit tests                                  |
| `make test-race` | Run tests with the race detector                |
| `make proto`     | Generate gRPC code                              |
| `make server`    | Run a single Termite node                       |

## Documentation

The specification, system design, project structure and database schema are in [`docs/`](docs/).

## Contributing

Open an issue before large changes. Run `make test-race` before sending a pull request.

## License

See [LICENSE](LICENSE).
