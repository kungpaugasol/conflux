SHELL := /usr/bin/env bash

GO_DIR      := services/gateway-go
PY_DIR      := services/intelligence-python
PROTO_DIR   := contracts/protobuf

.PHONY: help proto build test lint check go-check py-check up down

help:
	@echo "targets: proto build test lint check go-check py-check up down"

proto:
	cd $(PY_DIR) && python -m grpc_tools.protoc \
		-I ../../$(PROTO_DIR) \
		--python_out=. --grpc_python_out=. \
		$(PROTO_DIR)/intelligence/v1/intelligence.proto \
		$(PROTO_DIR)/common/v1/common.proto

build:
	cd $(GO_DIR) && go build ./...
	cd $(PY_DIR) && python -m compileall -q .

test:
	cd $(GO_DIR) && go test ./...
	cd $(PY_DIR) && pytest -q

lint:
	cd $(GO_DIR) && go vet ./...
	cd $(PY_DIR) && ruff check .

go-check:
	cd $(GO_DIR) && go vet ./... && go test ./...

py-check:
	cd $(PY_DIR) && ruff check . && pytest -q

# Acceptance gate: must pass before any change is dispatched.
check: go-check py-check

up:
	docker compose up --build -d

down:
	docker compose down
