# The example agent host's image: a static build of
# examples/engine/cmd/agenthost on a distroless base, run as its non-root
# user, with the shop's policies in /policies. compose.yaml builds it from
# the module's root.
FROM golang:1.27.3-alpine AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/agenthost ./examples/engine/cmd/agenthost

FROM gcr.io/distroless/static-debian13:nonroot
COPY --from=build /out/agenthost /agenthost
COPY examples/engine/policies /policies
ENTRYPOINT ["/agenthost"]
