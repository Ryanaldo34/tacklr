# The targets of a Go component, which its Makefile includes from the
# directory of its go.mod. Every component of the repository, of any
# language, has the two that CI runs (.github/workflows/component-ci.yml):
#
#	lint	formatting, lock files and static analysis
#	cover	every test and the coverage gate; it writes coverage-summary.md
#		and the badge docs/badges/$(BADGE).json
REPO := $(patsubst %/,%,$(dir $(abspath $(lastword $(MAKEFILE_LIST)))))
TOOLS := $(REPO)/.bin

# The packages whose coverage cover measures.
COVERPKG ?= ./...

.PHONY: build test integration vet fmt lint cover check

# The default target compiles every package and runs no test.
build:
	go build ./...

# The unit tests: no Docker, no /dev/kvm.
test:
	go test -race -count=1 ./...

# The whole suite, the integration tests (build tag integration) included.
# It needs Linux and Docker, for Testcontainers. -covermode=atomic is
# required with -race.
integration:
	go test -race -count=1 -covermode=atomic -tags integration ./...

vet:
	go vet -tags integration,e2e ./...

# Format all packages (gofmt + goimports if available).
fmt:
	$$(go env GOROOT)/bin/gofmt -w $$(go list -tags integration,e2e -f '{{.Dir}}' ./...)
	@command -v goimports >/dev/null 2>&1 && goimports -w -local github.com/ryanaldo34/tacklr $$(go list -tags integration,e2e -f '{{.Dir}}' ./...) || true

# golangci-lint checks the formatting too (config: .golangci.yml).
lint: vet
	go mod tidy -diff
	@GOBIN=$(TOOLS) go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.14.0
	$(TOOLS)/golangci-lint run --timeout=5m ./...

# Every test with its coverage, then the gate of .testcoverage.yml.
cover:
	go test -race -count=1 -covermode=atomic -tags integration -coverpkg=$(COVERPKG) -coverprofile=coverage.out ./...
	@go tool cover -html=coverage.out -o coverage.html
	@$(REPO)/scripts/coverage-summary.sh coverage.out >coverage-summary.md
	@cat coverage-summary.md
	@$(REPO)/scripts/update-coverage-badge.sh coverage.out $(REPO)/docs/badges/$(BADGE).json
	@go run github.com/vladopajic/go-test-coverage/v2@v2.21.0 --config=./.testcoverage.yml

# The full local gate.
check: lint cover
