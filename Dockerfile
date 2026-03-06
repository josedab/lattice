# Build stage
FROM golang:1.26-alpine AS builder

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
FROM gcr.io/distroless/static:nonroot

WORKDIR /app

# Copy binary from builder
COPY --from=builder /lattice /app/lattice

# Copy example config
COPY configs/example.yaml /app/config.yaml

# Copy CA certificates from builder
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/

# Use non-root user (provided by distroless:nonroot)
USER nonroot:nonroot

# Expose ports
# 8080 - HTTP proxy
# 8443 - HTTPS proxy
# 15000 - Admin API
EXPOSE 8080 8443 15000

# Default command
ENTRYPOINT ["/app/lattice"]
CMD ["-c", "/app/config.yaml"]
