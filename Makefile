# Docker is the default: only Docker Desktop is needed. `local-*` targets use a local Go toolchain.
.PHONY: up down logs test bench faults codec proto local-build local-test

up:      ## postgres + redis + service (gRPC :9090, REST :8080)
	docker compose up -d --build
down:    ## stop everything and wipe the DB volume
	docker compose --profile tools --profile faults down -v
logs:
	docker compose logs -f server
test:    ## go test ./... inside a golang container
	docker compose run --rm test
bench:   ## gRPC vs REST/JSON -> results/bench_results.json + bench_log.txt
	docker compose run --rm --build bench
faults:  ## fault-injection demo -> results/fault_results.json
	docker compose --profile faults run --rm --build faultdemo
	docker compose --profile faults stop server-faults
codec:   ## serialization micro-benchmark -> results/codec_bench.txt
	docker compose run --rm test sh -c "go test ./internal/transport -run TestPayloadSizes -v -bench . -benchmem | tee results/codec_bench.txt"

proto:   ## regenerate gRPC code (needs buf, protoc-gen-go, protoc-gen-go-grpc)
	buf generate
local-build:
	go build -o bin/server ./cmd/server && go build -o bin/bench ./cmd/bench && go build -o bin/faultdemo ./cmd/faultdemo
local-test:
	go test ./... -count=1
