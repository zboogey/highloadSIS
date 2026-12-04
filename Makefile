# Docker is the default: only Docker Desktop is needed. `local-*` targets use a local Go toolchain.
.PHONY: up down logs test bench faults codec dbbench explain proto local-build local-test chaos loadtest-compose k8s-up k8s-down loadtest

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
dbbench:
	docker compose --profile tools run --rm --build dbbench
explain:
	DBBENCH_ARGS="seed explain" docker compose --profile tools run --rm --build dbbench
codec:   ## serialization micro-benchmark -> results/codec_bench.txt
	docker compose run --rm test sh -c "go test ./internal/transport -run TestPayloadSizes -v -bench . -benchmem | tee results/codec_bench.txt"

chaos:   ## SIS #4: Kafka/replica/Redis/worker failures against compose -> results/sis4/chaos_log.txt
	bash scripts/chaos.sh
loadtest-compose: ## SIS #4: k6 against compose (one API instance) -> results/sis4/compose/
	mkdir -p results/sis4/compose
	docker run --rm --add-host=host.docker.internal:host-gateway -v $(PWD)/loadtest:/s -e BASE_URL=http://host.docker.internal:8080 -e RATE=$${RATE:-1200} \
		-e WARM=15s -e RAMP=45s -e HOLD=60s -e DOWN=5s grafana/k6:0.57.0 run --quiet /s/k6.js | tee results/sis4/compose/k6_log.txt
k8s-up:  ## SIS #4: kind cluster + metrics-server + whole stack + 200k seed (needs kind, kubectl)
	bash scripts/k8s-up.sh
loadtest: ## SIS #4: k6 Job in the cluster, HPA timeline -> results/sis4/ (~10 min)
	bash scripts/loadtest.sh
k8s-down:
	bash scripts/k8s-down.sh

proto:   ## regenerate gRPC code (needs buf, protoc-gen-go, protoc-gen-go-grpc)
	buf generate
local-build:
	go build -o bin/server ./cmd/server && go build -o bin/bench ./cmd/bench && go build -o bin/faultdemo ./cmd/faultdemo && go build -o bin/dbbench ./cmd/dbbench && go build -o bin/worker ./cmd/worker
local-test:
	go test ./... -count=1
