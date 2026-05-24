# StreamForge Docker Setup Guide

This directory contains Docker configurations for running the complete StreamForge distributed streaming platform with a 3-broker cluster, admin console, and monitoring stack.

## Quick Start

### Prerequisites
- Docker Engine 20.10+
- Docker Compose 2.0+
- 4GB minimum available memory

### Start Fresh Cluster

#### 1. Clean Up Old Images & Containers (Optional but Recommended)
```bash
cd docker/
docker-compose down -v
docker rmi docker-broker-1:latest docker-broker-2:latest docker-broker-3:latest docker-admin:latest 2>/dev/null || true
docker image prune -f
```

#### 2. Build Fresh Docker Images
```bash
docker-compose build --no-cache
```

This builds:
- **docker-broker-1**, **docker-broker-2**, **docker-broker-3**: Rust broker images (152MB each)
- **docker-admin**: Go admin CLI image (35MB)

#### 3. Start the Cluster
```bash
docker-compose up -d
```

Verify all services are running:
```bash
docker-compose ps
```

Expected output:
```
NAME                      IMAGE           STATUS              PORTS
streamforge-admin         docker-admin    Up (healthy)        0.0.0.0:8080->8080/tcp
streamforge-broker-1      docker-broker-1 Up (health:...)     0.0.0.0:9092->9092/tcp, 0.0.0.0:9101->9101/tcp
streamforge-broker-2      docker-broker-2 Up (health:...)     0.0.0.0:9093->9092/tcp, 0.0.0.0:9102->9101/tcp
streamforge-broker-3      docker-broker-3 Up (health:...)     0.0.0.0:9094->9092/tcp, 0.0.0.0:9103->9101/tcp
streamforge-prometheus    prom/prometheus Up (healthy)        0.0.0.0:9090->9090/tcp
streamforge-grafana       grafana/grafana Up (healthy)        0.0.0.0:3000->3000/tcp
```

## Services

### Brokers
| Service | Port | Metrics Port | Purpose |
|---------|------|--------------|---------|
| streamforge-broker-1 | 9092 | 9101 | Leader broker |
| streamforge-broker-2 | 9093 | 9102 | Follower broker |
| streamforge-broker-3 | 9094 | 9103 | Follower broker |

All brokers are configured to communicate within the Docker network as `broker-1:9092`, `broker-2:9092`, `broker-3:9092`.

### Admin Console
- **URL**: http://localhost:8080
- **REST API Base**: http://localhost:8080/api/v1
- **Functions**: Topic management, message produce/consume, consumer group management

### Monitoring Stack
- **Prometheus**: http://localhost:9090 - Metrics collection and queries
- **Grafana**: http://localhost:3000 - Visualization (admin/admin123)

## Common Operations

### Test Cluster Health
```bash
curl http://localhost:8080/health | jq .
```

### List Brokers
```bash
curl http://localhost:8080/api/v1/brokers | jq .
```

### List Topics
```bash
curl http://localhost:8080/api/v1/topics | jq .
```

### Create a Topic
```bash
docker exec streamforge-admin ./streamforge-admin topic create my-topic \
  --partitions 3 \
  --replication-factor 2 \
  --brokers broker-1:9092,broker-2:9092,broker-3:9092
```

### Produce Messages (REST API)
```bash
curl -X POST http://localhost:8080/api/v1/produce \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "my-topic",
    "partition": 0,
    "key": "key1",
    "value": "message1"
  }' | jq .
```

### Consume Messages (REST API)
```bash
curl -X POST http://localhost:8080/api/v1/consume \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "my-topic",
    "partition": 0,
    "group_id": "my-consumer-group",
    "from_offset": 0,
    "max_messages": 10
  }' | jq .
```

### View Broker Logs
```bash
# Broker 1 logs
docker-compose logs broker-1 -f

# Admin logs
docker-compose logs admin -f

# All services
docker-compose logs -f
```

## Environment Configuration

Edit `docker-compose.yml` to customize environment variables:

### Broker Configuration
- `BROKER_ID`: Broker identifier (1, 2, or 3)
- `LISTEN_ADDR`: Listen address (default: 0.0.0.0)
- `PORT`: Internal port for broker communication (default: 9092)
- `METRICS_PORT`: Prometheus metrics port (9101, 9102, 9103)
- `LOG_LEVEL`: Log verbosity (debug, info, warn, error)
- `DATA_DIR`: Persistent data directory inside container (default: /data/streamforge)

### Admin Configuration
- `ADMIN_PORT`: REST API port (default: 8080)
- `BROKERS`: Comma-separated broker addresses
- `LOG_LEVEL`: Log verbosity

### Grafana Configuration
- `GF_SECURITY_ADMIN_USER`: Dashboard admin username (default: admin)
- `GF_SECURITY_ADMIN_PASSWORD`: Dashboard admin password (default: admin123)

## Storage Persistence

Data is persisted in named Docker volumes:
- `broker1_data`: Broker 1 message log
- `broker2_data`: Broker 2 message log
- `broker3_data`: Broker 3 message log
- `prometheus_data`: Metrics storage
- `grafana_data`: Grafana configuration

These volumes persist even after containers are stopped, unless explicitly removed with `docker-compose down -v`.

## Troubleshooting

### Containers Won't Start
```bash
# Check logs
docker-compose logs broker-1

# Rebuild images
docker-compose build --no-cache

# Start with verbose output
docker-compose up
```

### Cannot Connect to Broker
```bash
# Verify brokers are listening
docker exec streamforge-broker-1 netstat -tlnp | grep 9092

# Test connectivity from admin container
docker exec streamforge-admin nc -zv broker-1 9092
```

### Reset Everything
```bash
# Stop everything
docker-compose down -v

# Remove all images
docker rmi docker-broker-1:latest docker-broker-2:latest docker-broker-3:latest docker-admin:latest 2>/dev/null || true

# Clean up
docker image prune -f

# Rebuild and restart
docker-compose build --no-cache
docker-compose up -d
```

### Metrics Not Showing in Prometheus
```bash
# Check Prometheus targets
curl http://localhost:9090/api/v1/targets | jq '.data.activeTargets'

# Verify metrics endpoints are accessible
curl http://localhost:9101/metrics
```

## Docker Compose Services Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                    Docker Network: streamforge-net          │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐     │
│  │  Broker 1    │  │  Broker 2    │  │  Broker 3    │     │
│  │  :9092       │  │  :9093       │  │  :9094       │     │
│  │  (Leader)    │  │  (Follower)  │  │  (Follower)  │     │
│  └──────────────┘  └──────────────┘  └──────────────┘     │
│         │                 │                 │              │
│         └─────────────────┼─────────────────┘              │
│                           │ (Replication)                  │
│                           ▼                                │
│                  ┌──────────────────┐                      │
│                  │  Admin Console   │                      │
│                  │  REST API :8080  │                      │
│                  └──────────────────┘                      │
│                           │                                │
│         ┌─────────────────┼─────────────────┐             │
│         ▼                 ▼                 ▼              │
│    ┌─────────┐       ┌───────────┐     ┌────────┐        │
│    │Prometheus│       │ Grafana   │     │ Client │        │
│    │ :9090    │       │  :3000    │     │ (SDK)  │        │
│    └─────────┘       └───────────┘     └────────┘        │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

## Performance Notes

- **Single machine clusters**: 3-broker setup suitable for development/testing
- **Production deployments**: Consider separate Docker Swarm or Kubernetes clusters
- **Storage**: Default uses local volumes. For high availability, use external storage solutions
- **Network**: All inter-broker communication happens on the internal Docker network

## Next Steps

1. Start the fresh cluster as described above
2. Create topics and test message flow via REST API
3. Access Grafana dashboard at http://localhost:3000
4. Review Go SDK examples in `../sdk-go/examples/`
5. Check broker logs for detailed operation info

## Support

For issues or questions:
- Check broker logs: `docker-compose logs -f`
- Review the main project README: `../README.md`
- See Admin CLI documentation: `../admin/README.md`
- Go SDK documentation: `../sdk-go/README.md`
