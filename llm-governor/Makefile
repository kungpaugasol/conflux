SHELL := /usr/bin/env bash

GO_DIR    := services/gateway-go
PY_DIR    := services/intelligence-python
WFI_DIR   := services/workflow-intelligence
PROTO_DIR := contracts/protobuf
PROTO_BASELINE := contracts/protobuf-baseline
TOOL_BIN  := $(CURDIR)/.tools/bin

# Pinned toolchain versions.
BUF_VERSION                := v1.47.2
PROTOC_VERSION             := 36.1
PROTOC_GEN_GO_VERSION      := v1.36.12
PROTOC_GEN_GO_GRPC_VERSION := v1.5.1
GRPCIO_TOOLS_VERSION       := 1.86.0

BUF               ?= $(TOOL_BIN)/buf
PROTOC            ?= protoc
PROTOC_GEN_GO     ?= $(TOOL_BIN)/protoc-gen-go
PROTOC_GEN_GO_GRPC?= $(TOOL_BIN)/protoc-gen-go-grpc
GO_MODULE         := github.com/kungpaugasol/conflux/llm-governor/services/gateway-go

.PHONY: help proto proto-go proto-py proto-tools proto-check uv-lock build test lint check go-check py-check docs-check audit-verify replay bench bench-phase5 bench-phase7 bench-phase7-ledger bench-phase10 bench-phase10-graph bench-phase10-detectors metrics-lint fmt up down bench-perf bench-quick bench-results-check bench-config quality-regen claims-check reports-check repro perf-quick integration-check workflow-accept workflow-claims-check

help:
	@echo "targets: proto proto-check uv-lock build test lint check bench fmt up down"

proto-tools:
	@mkdir -p $(TOOL_BIN)
	@test -x $(TOOL_BIN)/buf || GOBIN=$(TOOL_BIN) go install github.com/bufbuild/buf/cmd/buf@$(BUF_VERSION)
	@test -x $(TOOL_BIN)/protoc-gen-go || GOBIN=$(TOOL_BIN) go install google.golang.org/protobuf/cmd/protoc-gen-go@$(PROTOC_GEN_GO_VERSION)
	@test -x $(TOOL_BIN)/protoc-gen-go-grpc || GOBIN=$(TOOL_BIN) go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@$(PROTOC_GEN_GO_GRPC_VERSION)

# Generate committed Go code and build-time Python gRPC stubs.
proto: proto-go proto-py

proto-go: proto-tools
	@test "$$($(PROTOC) --version | awk '{print $$2}')" = "$(PROTOC_VERSION)" || { echo "protoc $(PROTOC_VERSION) required"; exit 1; }
	@mkdir -p $(GO_DIR)/pkg/contracts/common/commonv1 $(GO_DIR)/internal/intelligence/contracts $(GO_DIR)/internal/workflow/contracts
	cd $(PROTO_DIR) && $(PROTOC) -I . \
		--plugin=protoc-gen-go=$(PROTOC_GEN_GO) \
		--plugin=protoc-gen-go-grpc=$(PROTOC_GEN_GO_GRPC) \
		--go_out=../../$(GO_DIR) --go_opt=module=$(GO_MODULE) \
		--go-grpc_out=../../$(GO_DIR) --go-grpc_opt=module=$(GO_MODULE) \
		common/v1/common.proto intelligence/v1/intelligence.proto workflow/v1/workflow.proto

proto-py:
	@mkdir -p $(PY_DIR)/common/v1 $(PY_DIR)/intelligence/v1 $(PY_DIR)/workflow/v1
	cd $(PY_DIR) && uv run --extra dev --with grpcio-tools==$(GRPCIO_TOOLS_VERSION) python -m grpc_tools.protoc \
		-I ../../$(PROTO_DIR) \
		--python_out=. --grpc_python_out=. \
		intelligence/v1/intelligence.proto \
		common/v1/common.proto \
		workflow/v1/workflow.proto
	@mkdir -p $(WFI_DIR)/common/v1 $(WFI_DIR)/workflow/v1
	cd $(WFI_DIR) && uv run --extra dev --with grpcio-tools==$(GRPCIO_TOOLS_VERSION) python -m grpc_tools.protoc \
		-I ../../$(PROTO_DIR) \
		--python_out=. --grpc_python_out=. \
		common/v1/common.proto \
		workflow/v1/workflow.proto

proto-check: proto-tools
	cd $(PROTO_DIR) && $(BUF) lint
	cd $(PROTO_DIR) && $(BUF) breaking --against ../protobuf-baseline

# Refresh the committed lockfile after editing pyproject.toml.
uv-lock:
	cd $(PY_DIR) && uv lock
	cd $(WFI_DIR) && uv lock

build: proto-py
	cd $(GO_DIR) && go build ./...
	cd $(PY_DIR) && uv run python -m compileall -q \
		app embeddings routing optimization training evaluation common intelligence
	cd $(WFI_DIR) && uv run python -m compileall -q \
		app api analysis optimization rules common workflow evaluation

test: proto-py
	cd $(GO_DIR) && go test ./...
	cd $(PY_DIR) && uv run --extra dev pytest -q
	cd $(WFI_DIR) && uv run --extra dev pytest -q

lint:
	cd $(GO_DIR) && go vet ./...
	cd $(PY_DIR) && uv run --extra dev ruff check .
	cd $(WFI_DIR) && uv run --extra dev ruff check .

go-check:
	cd $(GO_DIR) && go vet ./... && go build ./... && go test -race ./...

py-check: proto-py
	cd $(PY_DIR) && uv run --extra dev ruff check . && uv run --extra dev pytest -q
	cd $(WFI_DIR) && uv run --extra dev ruff check . && uv run --extra dev pytest -q

# Acceptance gate: must pass before any change is dispatched.
check: proto-check docs-check go-check py-check integration-check

replay:
	cd $(GO_DIR) && go test -race -run '^TestReplay$$' -count=1 -v ./internal/routing

bench:
	cd $(GO_DIR) && go test -run '^$$' -bench=. -benchmem -count=1 ./internal/api/handlers | tee ../../benchmarks/baseline/phase3.txt

bench-phase5:
	cd $(GO_DIR) && WRITE_PHASE5_BENCH=1 go test -run '^TestPhase5OverheadReport$$' -count=1 -v ./internal/routing

bench-phase7:
	cd $(GO_DIR) && WRITE_PHASE7_TELEMETRY_BENCH=1 go test -run '^TestPhase7TelemetryBenchmark$$' -count=1 -v ./internal/api/routes

metrics-lint:
	cd $(GO_DIR) && go test -run '^TestMetricLabelCardinalityBounded$$' -count=1 ./internal/telemetry/metrics

docs-check:
	./scripts/docs-check.sh

audit-verify:
	cd $(GO_DIR) && go run ./cmd/auditverify $(AUDIT_VERIFY_ARGS)

bench-phase10:
	cd $(GO_DIR) && WRITE_PHASE10_BENCH=1 go test -run '^TestPhase10WorkflowBenchmark$$' -count=1 -v ./internal/api/routes

bench-phase10-graph:
	cd $(GO_DIR) && WRITE_PHASE10_GRAPH_BENCH=1 go test -run '^TestPhase10GraphBenchmark$$' -count=1 -v ./internal/workflow/graph

bench-phase10-detectors:
	cd $(WFI_DIR) && uv run --extra dev python ../../benchmarks/workflow/evaluate_detectors.py --out-dir ../../benchmarks/workflow/results

bench-phase7-ledger:
	cd $(GO_DIR) && WRITE_PHASE7_LEDGER_BENCH=1 go test -run '^TestPhase7LedgerBenchmarkReport$$' -count=1 -v ./internal/audit/persistence

fmt:
	cd $(GO_DIR) && gofmt -w .
	cd $(PY_DIR) && uv run --extra dev ruff format .

up:
	docker compose up --build -d

down:
	docker compose down

BENCH_DATE ?= $(shell date +%F)
BENCH_RESULTS := benchmarks/results/$(BENCH_DATE)-perf
BENCH_COMPOSE := docker compose -p conflux-bench -f benchmarks/compose/docker-compose.bench.yml

bench-perf:
	python3 scripts/bench_perf.py --mode perf --date $(BENCH_DATE)
	python3 tests/performance/verify_results.py $(BENCH_RESULTS)

bench-quick:
	@python3 -c "import shutil; shutil.rmtree('.bench-quick', ignore_errors=True)" && mkdir -p .bench-quick
	python3 scripts/bench_perf.py --mode quick --date $(BENCH_DATE) --results-dir .bench-quick --no-report
	@python3 -c "import shutil; shutil.rmtree('.bench-quick', ignore_errors=True)"

bench-results-check:
	python3 tests/performance/verify_results.py $(BENCH_RESULTS)

bench-quality:
	python3 scripts/bench_quality.py --date $(BENCH_DATE)
	python3 scripts/verify_quality_results.py benchmarks/results/$(BENCH_DATE)-quality

bench-quality-check:
	@test -n "$(QUALITY_RESULTS)" || { echo "usage: make bench-quality-check QUALITY_RESULTS=benchmarks/results/<date>-quality"; exit 2; }
	python3 scripts/verify_quality_results.py $(QUALITY_RESULTS)

bench-config:
	@test -n "$(CONFIG)" || { echo "usage: make bench-config CONFIG=c1"; exit 2; }
	$(BENCH_COMPOSE) --profile $(CONFIG) up -d

quality-regen:
	cd $(PY_DIR) && uv run --extra dev python ../../benchmarks/routing/export_training_view.py
	cd $(PY_DIR) && uv run --extra dev python -m training.pipelines.train
	cd $(PY_DIR) && uv run --extra dev python -m evaluation.benchmarks.router_eval
	cd $(PY_DIR) && uv run --extra dev python ../../benchmarks/routing/ablate_c5.py
	cd $(PY_DIR) && uv run --extra dev python ../../benchmarks/routing/generate_reports.py

claims-check:
	cd $(PY_DIR) && uv run --extra dev python ../../benchmarks/routing/claims_check.py

reports-check:
	cd $(PY_DIR) && uv run --extra dev python ../../benchmarks/routing/reports_check.py

integration-check:
	cd tests/integration && go test -race ./...

workflow-accept:
	cd $(WFI_DIR) && uv run --extra dev python ../../benchmarks/workflow/runner/acceptance.py

workflow-claims-check:
	cd $(WFI_DIR) && uv run --extra dev python ../../benchmarks/workflow/runner/claims_check.py

perf-quick: bench-quick

repro: perf-quick quality-regen reports-check claims-check
