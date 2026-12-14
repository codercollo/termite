MODULE := github.com/codercollo/termite
CMD_PKG := ./cmd/termite
BIN_DIR := bin
PROTO_DIR := proto
PB_OUT := internal/pb
SWAGGER_OUT := docs/swagger

.PHONY: all build test test-race bench proto server clean

all: build test-race

build:
	go build ./...
	mkdir -p $(BIN_DIR)
	go build -o $(BIN_DIR)/termite $(CMD_PKG)

proto:
	mkdir -p $(PB_OUT) $(SWAGGER_OUT)
	protoc -I $(PROTO_DIR) \
		--go_out=$(PB_OUT) --go_opt=paths=source_relative \
		--go-grpc_out=$(PB_OUT) --go-grpc_opt=paths=source_relative \
		$(PROTO_DIR)/kv.proto $(PROTO_DIR)/internal.proto

test:
	go test ./...

test-race:
	go test -race ./...

bench:
	go test -bench=. -benchmem ./...

server:
	go run $(CMD_PKG)

clean:
	rm -rf $(BIN_DIR)/ dist/ $(PB_OUT)/* $(SWAGGER_OUT)/*