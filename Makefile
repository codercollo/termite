MODULE := github.com/codercollo/termite
PROTO_DIR := proto
PB_OUT := internal/pb
SWAGGER_OUT := docs/swagger

.PHONY: all test test-race bench proto clean

all: proto test-race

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

clean:
	rm -rf bin/ dist/ $(PB_OUT)/* $(SWAGGER_OUT)/*