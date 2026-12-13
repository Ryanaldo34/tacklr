# Requires Go 1.27 (go.mod).
.PHONY: build test integration e2e vet lint fmt cover coverage check deadcode sandbox-image engine-image gateway-image supervisor-image

# The default target compiles every package and runs no test.
build:
	go build ./...

# The unit tests: no Docker, no /dev/kvm.
test:
	go test -race -count=1 ./...

# The whole suite, the integration tests (build tag integration) included.
# It needs Linux and Docker: Testcontainers starts Postgres (pgvector),
# Helix, S3, Azurite, LocalStack and NATS. The sandbox tests boot their
# VMs in-process. -covermode=atomic is required with -race.
integration:
	go test -race -count=1 -covermode=atomic -tags integration ./...

# The end-to-end tests (build tag e2e) boot real Firecracker microVMs: they
# need /dev/kvm and unprivileged user namespaces, and build the guest
# image (make sandbox-image).
e2e:
	go test -race -count=1 -tags e2e ./...

vet:
	go vet -tags integration,e2e ./...

# Format all packages (gofmt + goimports if available).
fmt:
	gofmt -w .
	@command -v goimports >/dev/null 2>&1 && goimports -w -local github.com/ryanaldo34/tacklr . || true

# The guest image of the sandbox microVMs in sandbox/image/out:
# Firecracker, the guest kernel, and the root file system with the worker
# as init. It needs curl, Docker and the kernel's build tools. The e2e
# tests build it themselves.
sandbox-image:
	./scripts/sandbox-image.sh

# The engine's container image, tacklr-engine, from cmd/tacklr-engine.
engine-image:
	docker build -f cmd/tacklr-engine/Dockerfile -t tacklr-engine .

# The file gateway's container image, tacklr-gateway, from cmd/tacklr-gateway.
gateway-image:
	docker build -f cmd/tacklr-gateway/Dockerfile -t tacklr-gateway .

# The sandbox supervisor's container image, tacklr-supervisor, from
# cmd/tacklr-supervisor and the guest image of sandbox-image. It needs
# BuildKit (docker buildx) for the guest's build context.
supervisor-image: sandbox-image
	docker build -f cmd/tacklr-supervisor/Dockerfile --build-context guest=sandbox/image/out -t tacklr-supervisor .

# Functions nothing reaches: not the tests, not a main. Any finding fails.
DEADCODE = $(CURDIR)/.bin/deadcode
deadcode:
	@GOBIN=$(CURDIR)/.bin go install golang.org/x/tools/cmd/deadcode@v0.52.0
	@out=$$($(DEADCODE) -test -tags integration,e2e ./...); \
	if [ -n "$$out" ]; then echo "$$out"; echo "unreachable code: delete it or cover it"; exit 1; fi

# Static analysis via golangci-lint (config: .golangci.yml).
lint:
	golangci-lint run ./...

# Profile + threshold gate (writes coverage.out for tools; no HTML).
cover:
	go test -race -count=1 -covermode=atomic -tags integration -coverpkg=./... -coverprofile=coverage.out ./...
	@go run github.com/vladopajic/go-test-coverage/v2@v2.21.0 --config=./.testcoverage.yml
	@./scripts/coverage-summary.sh coverage.out
	@./scripts/update-coverage-badge.sh coverage.out docs/badges/coverage.json

# Alias for cover (CI-style thresholds).
coverage: cover

# Full local gate: format check + lint + vet + race tests + coverage thresholds.
check: vet lint deadcode cover
	@unformatted=$$(gofmt -l .); \
	if [ -n "$$unformatted" ]; then \
		echo "gofmt needed on:"; echo "$$unformatted"; exit 1; \
	fi

