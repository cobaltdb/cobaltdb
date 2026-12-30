.PHONY: flaky-repeat
.PHONY: build test clean install test-coverage coverage-gate coverage-gate-self-test bench lint staticcheck fmt fmt-check deps run-server run-cli docker-build docker-run race vuln gosec verify verify-security all mysql-diff-84 mysql-diff-80

BINARY_SERVER=cobaltdb-server
BINARY_CLI=cobaltdb-cli
PKG=github.com/cobaltdb/cobaltdb
VERSION?=$(shell cat VERSION 2>/dev/null || echo dev)
LDFLAGS=-ldflags "-s -w -X main.version=$(VERSION)"

build:
	@echo "Building server..."
	@go build $(LDFLAGS) -o bin/$(BINARY_SERVER) $(PKG)/cmd/$(BINARY_SERVER)
	@echo "Building CLI..."
	@go build $(LDFLAGS) -o bin/$(BINARY_CLI) $(PKG)/cmd/$(BINARY_CLI)
	@echo "Build complete!"

test:
	@echo "Running tests..."
	@go test ./...

# flaky-repeat hammers the two load-sensitive concurrency tests.
#
# Both failed once inside a full `make verify-security` sweep and have NOT
# reproduced in 67 targeted attempts across five load conditions, so a single CI
# run is unlikely to catch them. -count gives a rare failure many more chances.
# lost_update_test.go now counts retry-exhaustion distinctly, so a reproduction
# separates "never applied" from "lost update" instead of reporting one number.
#
# Cost under -race is ~1.7s + ~1.4s per iteration (~10 min at count=200), so
# run this on a schedule rather than on every push.
FLAKY_COUNT ?= 200
flaky-repeat:
	@echo "Hammering flaky concurrency tests (count=$(FLAKY_COUNT))..."
	@CGO_ENABLED=1 go test -race -count=$(FLAKY_COUNT) \
		-run 'TestNoLostUpdatesAcrossConcurrencyModes/select_for_update' ./integration/
	@CGO_ENABLED=1 go test -race -count=$(FLAKY_COUNT) \
		-run 'TestRejoinedReplicaRequestsSnapshotOnStart' ./pkg/replication/
	@echo "flaky-repeat: no reproduction at count=$(FLAKY_COUNT)"

race:
	@echo "Running race detector (requires CGO toolchain)..."
	@CGO_ENABLED=1 go test -race -timeout 40m -skip TestReturningStatementAffinityUnderConcurrency ./...

vuln:
	@echo "Running govulncheck..."
	@go run golang.org/x/vuln/cmd/govulncheck@latest ./...

gosec:
	@echo "Running gosec..."
	@# G115 (integer conversions) and G602 (slice bounds) flag guarded code
	@# everywhere in a storage engine; conversions that need a range check carry
	@# one where they are made.
	@go run github.com/securego/gosec/v2/cmd/gosec@latest -exclude=G104,G115,G602 -exclude-dir=.temp_files ./...

test-coverage:
	@go run ./scripts/coverage-gate.go run
	@echo "Coverage reports generated: coverage.json, coverage.out, coverage.html"

coverage-gate:
	@go run ./scripts/coverage-gate.go check coverage.json

coverage-gate-self-test:
	@go run ./scripts/coverage-gate.go self-test

bench:
	@echo "Running benchmarks..."
	@go test -bench=. -benchmem ./...

bench-gate:
	@echo "Running benchmark regression gate..."
	@./scripts/benchmark-gate.sh

clean:
	@echo "Cleaning..."
	@rm -rf bin/
	@rm -f coverage.json coverage.out coverage.html
	@echo "Clean complete!"

install:
	@echo "Installing..."
	@go install $(PKG)/cmd/$(BINARY_SERVER)
	@go install $(PKG)/cmd/$(BINARY_CLI)
	@echo "Installation complete!"

lint:
	@echo "Running linter..."
	@golangci-lint run ./...

staticcheck:
	@echo "Running staticcheck..."
	@go run honnef.co/go/tools/cmd/staticcheck@latest ./...

fmt:
	@echo "Formatting code..."
	@go fmt ./...
	@echo "Format complete!"

fmt-check:
	@echo "Checking gofmt..."
	@unformatted="$$(gofmt -l ./pkg ./cmd ./sdk ./integration ./test 2>/dev/null)"; \
	if [ -n "$$unformatted" ]; then \
		echo "The following files are not gofmt-clean:"; \
		echo "$$unformatted"; \
		echo "Run 'make fmt' to fix."; \
		exit 1; \
	fi
	@echo "gofmt clean."

deps:
	@echo "Downloading dependencies..."
	@go mod download
	@go mod tidy
	@echo "Dependencies updated!"

# mysql-diff-84 runs the MySQL 8.4 differential baseline (test/testdata/mysqldiff/README.md):
# a fresh MySQL container on a loopback port against a freshly built
# cobaltdb-server. Needs Docker and the pinned image; not part of verify or CI.
MYSQLDIFF_SCOPE ?= $(shell command -v systemd-run >/dev/null 2>&1 && echo systemd-run --user --scope -q -p MemoryMax=6G -p MemorySwapMax=0)
mysql-diff-84:
	@$(MYSQLDIFF_SCOPE) go test -tags mysqldiff -p 1 -count=1 -timeout 20m -run '^TestMySQLDifferential$$' -v ./test/

# mysql-diff-80 runs the same fixture against MySQL 8.0.46 (the reference's
# per-version expectations apply).
mysql-diff-80:
	@MYSQLDIFF_REFERENCE=8.0 $(MYSQLDIFF_SCOPE) go test -tags mysqldiff -p 1 -count=1 -timeout 20m -run '^TestMySQLDifferential$$' -v ./test/

verify:
	@echo "Running core verification..."
	@$(MAKE) fmt-check
	@go build ./...
	@go vet ./...
	@go test ./...

verify-security:
	@echo "Running security and concurrency verification..."
	@$(MAKE) verify
	@$(MAKE) race
	@$(MAKE) vuln
	@$(MAKE) gosec
	@$(MAKE) staticcheck

run-server:
	@go run ./cmd/$(BINARY_SERVER)

run-cli:
	@go run ./cmd/$(BINARY_CLI)

docker-build:
	@docker build -t cobaltdb:latest .

docker-run:
	@docker run -p 4200:4200 cobaltdb:latest

release:
	@echo "Building release binaries..."
	@rm -rf dist && mkdir -p dist
	@set -e; version=$$(git describe --tags --always); \
	for goos in linux darwin windows; do \
		for goarch in amd64 arm64; do \
			if [ "$$goos" = "windows" ] && [ "$$goarch" = "arm64" ]; then continue; fi; \
			ext=""; if [ "$$goos" = "windows" ]; then ext=".exe"; fi; \
			for bin in $(BINARY_SERVER) $(BINARY_CLI) cobaltdb-migrate; do \
				echo "  $$bin $$goos/$$goarch"; \
				CGO_ENABLED=0 GOOS=$$goos GOARCH=$$goarch go build -trimpath \
					-ldflags="-s -w -X main.version=$$version" \
					-o "dist/$$bin-$$goos-$$goarch$$ext" \
					$(PKG)/cmd/$$bin; \
			done; \
		done; \
	done
	@# 5 platforms x 3 binaries: fail if any artifact is missing.
	@test "$$(ls dist | wc -l)" -eq 15 || { echo "release: expected 15 artifacts, found $$(ls dist | wc -l)"; exit 1; }
	@cd dist && sha256sum * > checksums.txt
	@echo "Release artifacts built in dist/"
	@echo "Checksums:"
	@cat dist/checksums.txt

all: deps fmt test build
