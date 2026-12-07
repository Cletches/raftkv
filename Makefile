.PHONY: test proto

test:
	go vet ./...
	go test -race ./...

# Needs protoc (generated with 29.3), protoc-gen-go v1.36.6, and
# protoc-gen-go-grpc v1.5.1 on PATH. Generated code is committed under gen/.
proto:
	protoc --go_out=. --go_opt=module=github.com/Cletches/raftkv \
		--go-grpc_out=. --go-grpc_opt=module=github.com/Cletches/raftkv \
		proto/raft/v1/raft.proto proto/kv/v1/kv.proto
