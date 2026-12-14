SHELL := /usr/bin/env bash

GO_DIR    := services/gateway-go
PY_DIR    := services/intelligence-python
PROTO_DIR := contracts/protobuf

.PHONY: help proto uv-lock build test lint check go-check py-check bench fmt up down

help:
	@echo "targets: proto uv-lock build test lint check bench fmt up down"

# Regenerate Python gRPC stubs from contracts/protobuf.
proto:
	cd $(PY_DIR) && uv run --extra dev python -m grpc_tools.protoc \
		-I ../../$(PROTO_DIR) \
		--python_out=. --grpc_python_out=. \
		intelligence/v1/intelligence.proto \
		common/v1/common.proto

# Refresh the committed lockfile after editing pyproject.toml.
uv-lock:
	cd $(PY_DIR) && uv lock

build:
	cd $(GO_DIR) && go build ./...
	cd $(PY_DIR) && uv run python -m compileall -q \
		app embeddings routing optimization training evaluation

test:
	cd $(GO_DIR) && go test ./...
	cd $(PY_DIR) && uv run --extra dev pytest -q

lint:
	cd $(GO_DIR) && go vet ./...
	cd $(PY_DIR) && uv run --extra dev ruff check .

go-check:
	cd $(GO_DIR) && go vet ./... && go build ./... && go test ./...

py-check:
	cd $(PY_DIR) && uv run --extra dev ruff check . && uv run --extra dev pytest -q

# Acceptance gate: must pass before any change is dispatched.
check: go-check py-check

bench:
	cd $(GO_DIR) && go test -run '^$$' -bench=. -benchmem -count=1 ./internal/api/handlers | tee ../../benchmarks/baseline/phase3.txt

fmt:
	cd $(GO_DIR) && gofmt -w .
	cd $(PY_DIR) && uv run --extra dev ruff format .

up:
	docker compose up --build -d

down:
	docker compose down
