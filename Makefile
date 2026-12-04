GO      ?= go
SEEDS   ?= 10000
PKGS    := ./...

.PHONY: all build test race lint sim replay determinism proto docker-up docker-down chaos-local chaos-sharded chaos-docker bench clean

all: lint test build

build:
	$(GO) build -o bin/ ./cmd/...

test:
	$(GO) test $(PKGS)

race:
	$(GO) test -race $(PKGS)

lint:
	golangci-lint run

# Seed sweeps over the deterministic simulator. SEEDS=10000 by default.
sim:
	$(GO) test ./sim -run 'TestSweep' -count=1 -seeds=$(SEEDS) -v -timeout 60m

# Replay one seed with a full event trace:
#   make replay SEED=1234 SCENARIO=crash
#   make replay SEED=1131 SCENARIO=fastcrash BUG=skipvotesync
replay:
	$(GO) test ./sim -run 'TestReplay' -count=1 -seed=$(SEED) -scenario=$(SCENARIO) -bug=$(BUG) -simtrace -v

determinism:
	$(GO) test ./sim -run 'TestDeterminism' -count=1 -v

proto:
	protoc --go_out=. --go_opt=paths=source_relative \
	       --go-grpc_out=. --go-grpc_opt=paths=source_relative proto/raftkv.proto

docker-up:
	docker compose -f deploy/docker-compose.yml up -d --build

docker-down:
	docker compose -f deploy/docker-compose.yml down -v

# Real-process cluster on localhost + kill -9 / SIGSTOP / partitions + Porcupine.
chaos-local: build
	./bin/chaos -nodes 5 -duration 60s -clients 8

chaos-sharded: build
	./bin/chaos -groups 3 -duration 60s -clients 8 -keys 16

chaos-docker: build
	./scripts/chaos-docker.sh 60

bench: build
	./bin/bench -sizes 3,5 -batches 1,16,64 -duration 10s

clean:
	rm -rf bin data results
