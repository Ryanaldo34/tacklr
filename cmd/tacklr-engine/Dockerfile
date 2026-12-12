# The engine's image: a static build of cmd/tacklr-engine on a distroless
# base, run as its non-root user. Build it from the module's root:
# make engine-image.
FROM golang:1.27.3-alpine AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/tacklr-engine ./cmd/tacklr-engine

FROM gcr.io/distroless/static-debian13:nonroot
COPY --from=build /out/tacklr-engine /tacklr-engine
EXPOSE 7443 8443
ENTRYPOINT ["/tacklr-engine"]
