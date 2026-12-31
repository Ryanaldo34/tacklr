# The example agent host's image: a static build of
# engine/example/cmd/agenthost on a distroless base, run as its non-root
# user, with the shop's policies in /policies. compose.yaml builds it from
# the repository's root.
FROM golang:1.27.5-alpine@sha256:8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa AS build
WORKDIR /src
COPY . .
WORKDIR /src/engine
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/agenthost ./example/cmd/agenthost

FROM gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5
COPY --from=build /out/agenthost /agenthost
COPY engine/example/policies /policies
ENTRYPOINT ["/agenthost"]
