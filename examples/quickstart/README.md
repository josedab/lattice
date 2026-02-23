# Lattice Quickstart

Get Lattice running with two backend servers in under a minute.

## Prerequisites

- [Docker](https://docs.docker.com/get-docker/) and Docker Compose

## Start

```bash
docker-compose up --build -d
```

This starts:
- **Lattice** proxy on `localhost:8080`
- **Admin API** on `localhost:15000`
- **Two nginx backends** (round-robin load balanced)
- **Prometheus** on `localhost:9090`

## Verify

```bash
# Health check
curl http://localhost:15000/health
# → {"status":"ok"}

# Server info
curl http://localhost:15000/server_info

# Cluster status
curl http://localhost:15000/clusters

# Send traffic through the proxy (round-robin between backends)
curl http://localhost:8080/
curl http://localhost:8080/
```

## Explore

```bash
# View stats
curl http://localhost:15000/stats

# Prometheus metrics
curl http://localhost:15000/metrics

# Prometheus UI
open http://localhost:9090
```

## Stop

```bash
docker-compose down
```
