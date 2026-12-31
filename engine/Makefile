# The engine, the file gateway and the sandbox supervisor. Requires Go 1.27
# (go.mod).
BADGE := engine

# The engine's tests also hold the coverage of the SDK module's packages of
# the links between the services.
SDK := github.com/ryanaldo34/tacklr/internal
COVERPKG := ./...,$(SDK)/telemetry,$(SDK)/wire/gateway,$(SDK)/wire/knowledge
include ../go.mk

.PHONY: e2e sandbox-image engine-image gateway-image supervisor-image

# The end-to-end tests (build tag e2e) boot real Firecracker microVMs: they
# need /dev/kvm and unprivileged user namespaces, and build the guest
# image (make sandbox-image).
e2e:
	go test -race -count=1 -tags e2e ./...

# The guest image of the sandbox microVMs in sandbox/image/out:
# Firecracker, the guest kernel, and the root file system with the worker
# as init. It needs curl, Docker and the kernel's build tools. The e2e
# tests build it themselves.
sandbox-image:
	./scripts/sandbox-image.sh

# The engine's container image, tacklr-engine, from cmd/tacklr-engine.
engine-image:
	docker build -f cmd/tacklr-engine/Dockerfile -t tacklr-engine $(REPO)

# The file gateway's container image, tacklr-gateway, from cmd/tacklr-gateway.
gateway-image:
	docker build -f cmd/tacklr-gateway/Dockerfile -t tacklr-gateway $(REPO)

# The sandbox supervisor's container image, tacklr-supervisor, from
# cmd/tacklr-supervisor and the guest image of sandbox-image. It needs
# BuildKit (docker buildx) for the guest's build context.
supervisor-image: sandbox-image
	docker build -f cmd/tacklr-supervisor/Dockerfile --build-context guest=sandbox/image/out -t tacklr-supervisor $(REPO)
