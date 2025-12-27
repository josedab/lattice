# Build stage
FROM golang:1.22-alpine AS builder

# Install build dependencies
RUN apk add --no-cache git ca-certificates

WORKDIR /app

# Copy go mod files
COPY go.mod go.sum ./

# Download dependencies
RUN go mod download

# Copy source code
COPY . .

# Build the binary
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build \
    -ldflags="-w -s -X main.version=docker -X main.buildDate=$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
    -o /lattice ./cmd/lattice

# Runtime stage
FROM alpine:3.19

# Install runtime dependencies
RUN apk add --no-cache ca-certificates tzdata

# Create non-root user
RUN addgroup -g 1000 lattice && \
    adduser -u 1000 -G lattice -s /bin/sh -D lattice

WORKDIR /app

# Copy binary from builder
COPY --from=builder /lattice /app/lattice

# Copy example config
COPY configs/example.yaml /app/config.yaml

# Create directories for certificates and logs
RUN mkdir -p /certs /var/log/lattice && \
    chown -R lattice:lattice /app /certs /var/log/lattice

# Switch to non-root user
USER lattice

# Expose ports
# 8080 - HTTP proxy
# 8443 - HTTPS proxy
# 15000 - Admin API
EXPOSE 8080 8443 15000

# Health check
HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
    CMD wget --no-verbose --tries=1 --spider http://localhost:15000/health || exit 1

# Default command
ENTRYPOINT ["/app/lattice"]
CMD ["-c", "/app/config.yaml"]
