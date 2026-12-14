<p align="center">
  <img src="docs/mascot.svg" alt="Termite mascot" width="180">
</p>

<h1 align="center">Termite</h1>

<p align="center">A small key-value store for Go. Embed it in your app or run it as a cluster.</p>

## Features

- Embedded store with WAL crash recovery, memtables, SSTables, bloom filters, compaction, and `PutIfAbsent`
- Cluster mode with consistent hashing, zone awareness, gossip membership, vector clocks, tunable quorum, hinted handoff, and Merkle tree anti-entropy
- Stays available when a replica is down
- HTTP/REST, gRPC, and Go client package (`github.com/codercollo/termite/client`)

## Install

go get [github.com/codercollo/termite](https://github.com/codercollo/termite)

Usage
Embedded
Go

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

Cluster
Bash

docker compose up --build # starts three nodes

Go

c, err := client.New("http://localhost:8080", client.WithAPIKey(key))
if err != nil {
log.Fatal(err)
}

res, err := c.Get(ctx, "cart:9") // res.Values, res.Context
if err != nil {
log.Fatal(err)
}
err = c.Put(ctx, "cart:9", merged, client.WithContext(res.Context))
if err != nil {
log.Fatal(err)
}

The cluster is eventually consistent. Concurrent writes are returned as separate values (res.Values) with causal context (res.Context) for you to merge. PutIfAbsent is available in embedded mode only, so do not use a cluster to deduplicate payments.
Development
Bash

make build # build all packages and cmd/termite binary
make test # run unit tests
make test-race # run tests with the race detector
make proto # generate gRPC code
make server # run a single Termite node

Documentation

    Specification

    System design

    Project structure

    Database schema

Contributing

Open an issue before large changes. Run make test-race before sending a pull request.
License

See LICENSE.

```

```
