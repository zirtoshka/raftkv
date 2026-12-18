# syntax=docker/dockerfile:1
FROM --platform=$BUILDPLATFORM golang:1.26-alpine AS build
ARG TARGETOS
ARG TARGETARCH
WORKDIR /src
COPY go.mod ./
COPY cmd ./cmd
COPY internal ./internal
COPY web ./web
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -o /out/raftkv-node ./cmd/node
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -o /out/raftkv-gateway ./cmd/gateway

FROM alpine:3.23
COPY --from=build /out/raftkv-node /out/raftkv-gateway /usr/local/bin/
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/raftkv-node"]
