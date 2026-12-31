# The Go SDK, the repository's root module. Requires Go 1.27 (go.mod).
# The engine, the file gateway and the sandbox supervisor are the module of
# engine/Makefile.
BADGE := coverage
include go.mk

.PHONY: deadcode e2e

# Functions nothing reaches in either Go module: not the tests, not a main.
# Any finding fails. The modules are checked as one workspace, because the
# engine is what reaches much of the SDK's internal packages.
lint: deadcode
deadcode:
	@GOBIN=$(TOOLS) go install golang.org/x/tools/cmd/deadcode@v0.52.0
	@work=$$(mktemp -d) && trap 'rm -rf "$$work"' EXIT && export GOWORK=$$work/go.work && \
	go work init . ./engine && \
	out=$$($(TOOLS)/deadcode -test -tags integration,e2e ./... ./engine/...) && \
	if [ -n "$$out" ]; then echo "$$out"; echo "unreachable code: delete it or cover it"; exit 1; fi

# The engine's end-to-end tests.
e2e:
	$(MAKE) -C engine e2e
