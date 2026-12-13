<p align="center">
  <img src="docs/mascot.svg" alt="Termite mascot" width="180">
</p>

<h1 align="center">Termite</h1>

<p align="center">A small key-value store for Go. Embed it in your app or run it as a cluster.</p>

> **Status:** in design. The API below is planned and may change.

## Features

- Embedded store with crash recovery and `PutIfAbsent`
- Cluster mode with replication and tunable quorum
- Stays available when a replica is down
- gRPC and REST API

## Install

```sh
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
```

### Cluster

```sh
docker compose up --build   # starts three nodes
```

```go
c, err := client.New("localhost:8080", client.WithAPIKey(key))
res, err := c.Get(ctx, "cart:9") // res.Values, res.Context
err = c.Put(ctx, "cart:9", merged, client.WithContext(res.Context))
```

The cluster is eventually consistent. Concurrent writes are returned as separate values for you to merge. `PutIfAbsent` is available in embedded mode only, so do not use a cluster to deduplicate payments.

## Development

```sh
make test     # unit tests with the race detector
make proto    # generate gRPC, gateway and Swagger code
make server   # run a single node
```

## Documentation

- [Specification](docs/spec.md)
- [System design](docs/system-design.md)
- [Project structure](docs/project-structure.txt)

## Contributing

Open an issue before large changes. Run `make test` before sending a pull request.

## License

See [LICENSE](LICENSE).
