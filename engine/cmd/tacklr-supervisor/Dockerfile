# The sandbox supervisor's image: a static build of cmd/tacklr-supervisor,
# with Firecracker, the guest kernel and the guest's root file system of
# make sandbox-image (the build context guest), on a distroless base, run
# as its non-root user. Its container needs /dev/kvm, with the device's
# group added, and leave to make user namespaces. Build it from the
# repository's root: make -C engine supervisor-image.
FROM golang:1.27.4-alpine@sha256:70bd7ddea8b6cbe5d6943cde279d6b67feb10cc924fb9100d1d8757c1575b280 AS build
WORKDIR /src
COPY . .
WORKDIR /src/engine
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/tacklr-supervisor ./cmd/tacklr-supervisor

FROM gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5
COPY --from=build /out/tacklr-supervisor /tacklr-supervisor
COPY --from=guest firecracker /usr/local/bin/firecracker
COPY --from=guest vmlinux rootfs.ext4 /var/lib/tacklr/
EXPOSE 9444
ENTRYPOINT ["/tacklr-supervisor"]
