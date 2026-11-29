# The example's own programs: the unmodified cache backend and the load
# generator. Build context is the repository root (see docker-compose.yml).
FROM golang:1.27-alpine AS build
ENV GOTOOLCHAIN=auto GOWORK=off CGO_ENABLED=0
WORKDIR /src
COPY go.mod go.sum ./
COPY gen/go.mod gen/go.sum ./gen/
RUN go mod download
COPY . .
RUN go build -trimpath -o /out/backend ./examples/envoy/backend \
 && go build -trimpath -o /out/loadgen ./examples/envoy/loadgen

FROM alpine:3.24
RUN apk --no-cache upgrade
COPY --from=build /out/ /usr/local/bin/
USER 65532:65532
