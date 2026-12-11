# Crucible build, lint and test entry points.
#
# PostgreSQL-backed tests run when CRUCIBLE_TEST_PG points at a server where
# the connecting role may create databases, for example
#   CRUCIBLE_TEST_PG=postgres://postgres@127.0.0.1:5432/postgres?sslmode=disable
# and are skipped otherwise.

GO          ?= go
UV          ?= uv
PKG         := github.com/crucible-verify/crucible
BIN         := bin/crucible
VERSION     ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo devel)
LDFLAGS     := -s -w -X $(PKG)/internal/buildinfo.Version=$(VERSION)
STATICCHECK := honnef.co/go/tools/cmd/staticcheck@v0.8.2
GOTEST_P    ?= 4

export CGO_ENABLED := 0

.PHONY: all build test test-short test-race lint fmt vet staticcheck tidy-check schema \
        py-sync py-test py-lint check clean

all: lint test build

build:
	$(GO) build -trimpath -ldflags '$(LDFLAGS)' -o $(BIN) ./cmd/crucible

test:
	$(GO) test -p $(GOTEST_P) -count=1 ./...

test-short:
	$(GO) test -p $(GOTEST_P) -short ./...

# The race detector needs cgo.
test-race:
	CGO_ENABLED=1 $(GO) test -p $(GOTEST_P) -race -count=1 ./...

lint: fmt vet staticcheck

fmt:
	@out=$$(gofmt -l cmd internal tests examples deploy sdk 2>/dev/null); \
	if [ -n "$$out" ]; then echo "gofmt needed:"; echo "$$out"; exit 1; fi

vet:
	$(GO) vet ./...

staticcheck:
	$(GO) run $(STATICCHECK) ./...

tidy-check:
	$(GO) mod tidy -diff

# Regenerate the published JSON Schemas for scenario, environment and
# project files.
schema:
	$(GO) run ./cmd/crucible schema --out schema

py-sync:
	cd sdk/python && $(UV) sync --locked
	cd examples/booking/agent && $(UV) sync --locked

py-test:
	cd sdk/python && $(UV) run --locked pytest -q
	cd examples/booking/agent && $(UV) run --locked pytest -q

py-lint:
	cd sdk/python && $(UV) run --locked ruff check . && $(UV) run --locked ruff format --check . && $(UV) run --locked mypy
	cd examples/booking/agent && $(UV) run --locked ruff check . && $(UV) run --locked ruff format --check .

check: lint tidy-check test py-lint py-test

clean:
	$(RM) -r bin dist
