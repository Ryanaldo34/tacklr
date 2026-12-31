# The file gateway's image: a static build of cmd/tacklr-gateway on a
# distroless base, run as its non-root user. /data, which the user owns, is
# where local mounts' volumes go: a new volume there takes its ownership.
# The build stage runs on the builder's platform and cross-compiles for the
# target's; a builder without BuildKit takes BUILDPLATFORM as a build arg.
# Build it from the repository's root: make -C engine gateway-image.
ARG BUILDPLATFORM
FROM --platform=$BUILDPLATFORM golang:1.27.5-alpine@sha256:8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa AS build
ARG TARGETOS TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
COPY engine/go.mod engine/go.sum engine/
RUN go -C engine mod download
COPY . .
WORKDIR /src/engine
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /out/tacklr-gateway ./cmd/tacklr-gateway && mkdir /out/data

FROM gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5
COPY --from=build /out/tacklr-gateway /tacklr-gateway
COPY --from=build --chown=65532:65532 /out/data /data
EXPOSE 9443
ENTRYPOINT ["/tacklr-gateway"]
