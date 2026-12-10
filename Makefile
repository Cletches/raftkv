.PHONY: test lint fuzz proto

# A staticcheck that understands the toolchain in go.mod (go1.27).
STATICCHECK_VERSION = v0.8.2
FUZZTIME ?= 30s

test:
	go vet ./...
	go test -race ./...

# staticcheck, pinned so CI and local runs agree.
lint:
	go run honnef.co/go/tools/cmd/staticcheck@$(STATICCHECK_VERSION) ./...

# Each fuzz target for FUZZTIME (go test can fuzz only one target per run).
# A failing input is saved under testdata/fuzz and then runs as a regular
# test case until it is fixed.
fuzz:
	go test -run '^$$' -fuzz '^FuzzDecodeState$$' -fuzztime $(FUZZTIME) ./internal/storage
	go test -run '^$$' -fuzz '^FuzzDecodeSnapshot$$' -fuzztime $(FUZZTIME) ./internal/storage
	go test -run '^$$' -fuzz '^FuzzOpenSnapshot$$' -fuzztime $(FUZZTIME) ./internal/storage
	go test -run '^$$' -fuzz '^FuzzScanLog$$' -fuzztime $(FUZZTIME) ./internal/storage
	go test -run '^$$' -fuzz '^FuzzRestoreStateMachine$$' -fuzztime $(FUZZTIME) ./internal/kv
	go test -run '^$$' -fuzz '^FuzzApplyEntry$$' -fuzztime $(FUZZTIME) ./internal/kv
	go test -run '^$$' -fuzz '^FuzzDecodeMembership$$' -fuzztime $(FUZZTIME) ./internal/raft

# Needs protoc (generated with 29.3), protoc-gen-go v1.36.6, and
# protoc-gen-go-grpc v1.5.1 on PATH. Generated code is committed under gen/.
proto:
	protoc --go_out=. --go_opt=module=github.com/Cletches/raftkv \
		--go-grpc_out=. --go-grpc_opt=module=github.com/Cletches/raftkv \
		proto/raft/v1/raft.proto proto/kv/v1/kv.proto
