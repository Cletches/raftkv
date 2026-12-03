.PHONY: test proto

test:
	go vet ./...
	go test -race ./...

# Needs protoc, protoc-gen-go, and protoc-gen-go-grpc on PATH.
proto:
	protoc --go_out=. --go_opt=module=github.com/Cletches/raftkv \
		--go-grpc_out=. --go-grpc_opt=module=github.com/Cletches/raftkv \
		proto/raft/v1/raft.proto
