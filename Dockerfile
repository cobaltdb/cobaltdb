# Multi-stage build for CobaltDB
# Pinned, not floating. `golang:1.26-alpine3.23` tracks the latest 1.26.x
# patch, so the builder toolchain could resolve BELOW the go.mod
# `toolchain go1.26.10` directive and silently reintroduce the Go stdlib
# advisories GO-2026-6599..6617 that the toolchain bump fixes.
ARG GO_IMAGE=golang:1.26.10-alpine3.23
ARG RUNTIME_IMAGE=alpine:3.23

FROM ${GO_IMAGE} AS builder

ARG VERSION=dev
ARG BUILD_TIME=unknown
ARG TARGETOS=linux
ARG TARGETARCH=amd64

# Build dependencies (go is already in the golang base image)
RUN apk add --no-cache ca-certificates tzdata

# Set working directory
WORKDIR /build

# Copy go mod files
COPY go.mod go.sum ./
RUN go mod download

# Copy source code
COPY . .

# Build server binary
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build \
    -ldflags="-w -s -X main.version=${VERSION} -X main.buildTime=${BUILD_TIME}" \
    -o /build/cobaltdb-server \
    ./cmd/cobaltdb-server

# Build CLI binary
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build \
    -ldflags="-w -s -X main.version=${VERSION}" \
    -o /build/cobaltdb-cli \
    ./cmd/cobaltdb-cli

# Runtime stage
FROM ${RUNTIME_IMAGE}

# Install runtime dependencies
RUN apk add --no-cache ca-certificates tzdata wget

# Create non-root user
RUN addgroup -g 1000 -S cobaltdb && \
    adduser -u 1000 -S cobaltdb -G cobaltdb

# Create data and certs directories
RUN mkdir -p /data/cobaltdb /backups /etc/cobaltdb/certs && \
    chown -R cobaltdb:cobaltdb /data/cobaltdb /backups

# Copy binaries from builder
COPY --from=builder /build/cobaltdb-server /usr/local/bin/
COPY --from=builder /build/cobaltdb-cli /usr/local/bin/

# Run as the unprivileged user directly. The image used to start as root and
# drop privileges with su-exec, which fails under cap_drop: ALL
# ("su-exec: setgroups(1000): Operation not permitted"), so the hardened
# production compose file never started. A named volume takes the ownership
# of /data/cobaltdb from the image on first mount; a bind mount must be owned
# by UID/GID 1000.
USER 1000:1000

# Expose ports: 4200=wire protocol, 3307=MySQL protocol, 8420=health checks
EXPOSE 4200 3307 8420

# Volume for data persistence
VOLUME ["/data/cobaltdb"]

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=15s --retries=5 \
    CMD wget -q -O - http://127.0.0.1:8420/ready >/dev/null || exit 1

# Default command
ENTRYPOINT ["cobaltdb-server"]
CMD ["-addr", ":4200", "-mysql-addr", ":3307", "-health-addr", ":8420", "-data", "/data/cobaltdb"]
