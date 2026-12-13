# The file gateway's image: a static build of cmd/tacklr-gateway on a
# distroless base, run as its non-root user. Build it from the module's
# root: make gateway-image.
FROM golang:1.27.3-alpine AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/tacklr-gateway ./cmd/tacklr-gateway

FROM gcr.io/distroless/static-debian13:nonroot
COPY --from=build /out/tacklr-gateway /tacklr-gateway
EXPOSE 9443
ENTRYPOINT ["/tacklr-gateway"]
