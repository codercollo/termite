.PHONY: test vet build fmt proto clean

test:
	go test ./...

vet:
	go vet ./...

build:
	go build -o bin/termite ./cmd/termite

fmt:
	gofmt -w .

proto:
	protoc --go_out=. --go_opt=module=github.com/codercollo/termite \
		--go-grpc_out=. --go-grpc_opt=module=github.com/codercollo/termite \
		proto/kv.proto proto/internal.proto

clean:
	rm -rf bin dist
