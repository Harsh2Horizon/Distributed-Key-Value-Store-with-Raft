.PHONY: build test race vet run-cluster stop-cluster clean

build:
	go build -o bin/raftkvd ./cmd/raftkvd
	go build -o bin/raftctl ./cmd/raftctl

test:
	go test -race ./...

# Quick non-race pass.
test-fast:
	go test ./...

vet:
	go vet ./...

# Bring up the 3-node cluster defined in cluster.json. Data and logs go under
# ./run so they are easy to wipe and are git-ignored.
run-cluster: build
	scripts/run-cluster.sh

stop-cluster:
	-pkill -f 'bin/raftkvd' || true

clean: stop-cluster
	rm -rf bin run
