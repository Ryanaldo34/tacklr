# The sandbox supervisor's image: a static build of cmd/tacklr-supervisor,
# with Firecracker, the guest kernel and the guest's root file system of
# make sandbox-image (the build context guest), on a distroless base, run
# as its non-root user. Its container needs /dev/kvm, with the device's
# group added, and leave to make user namespaces. Build it from the
# module's root: make supervisor-image.
FROM golang:1.27.3-alpine AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/tacklr-supervisor ./cmd/tacklr-supervisor

FROM gcr.io/distroless/static-debian13:nonroot
COPY --from=build /out/tacklr-supervisor /tacklr-supervisor
COPY --from=guest firecracker /usr/local/bin/firecracker
COPY --from=guest vmlinux rootfs.ext4 /var/lib/tacklr/
EXPOSE 9444
ENTRYPOINT ["/tacklr-supervisor"]
