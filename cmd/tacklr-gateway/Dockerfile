# The file gateway's image: a static build of cmd/tacklr-gateway on a
# distroless base, run as its non-root user. /data, which the user owns, is
# where local mounts' volumes go: a new volume there takes its ownership.
# The build stage runs on the builder's platform and cross-compiles for the
# target's; a builder without BuildKit takes BUILDPLATFORM as a build arg.
# Build it from the module's root: make gateway-image.
ARG BUILDPLATFORM
FROM --platform=$BUILDPLATFORM golang:1.27.3-alpine@sha256:fa3d596898d9f126af7c01d14ee7597bab3f39cccf392ef36b69fe77cd681f18 AS build
ARG TARGETOS TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /out/tacklr-gateway ./cmd/tacklr-gateway && mkdir /out/data

FROM gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5
COPY --from=build /out/tacklr-gateway /tacklr-gateway
COPY --from=build --chown=65532:65532 /out/data /data
EXPOSE 9443
ENTRYPOINT ["/tacklr-gateway"]
