SHELL := /usr/bin/env bash

.PHONY: bench

bench:
	go test -run '^$$' -bench=. -benchmem -count=1 ./internal/api/handlers | tee ../../benchmarks/baseline/phase3.txt
