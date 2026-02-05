# MQTT Request-Response Benchmark

Benchmark tool for testing MQTT request-response patterns with high concurrency.

## Architecture

```
┌─────────────┐     req/{shard}      ┌─────────┐     resp/{shard}    ┌─────────────┐
│   loadgen   │ ──────────────────►  │  EMQX   │ ◄────────────────── │   worker    │
│  (clients)  │ ◄──────────────────  │ broker  │ ──────────────────► │   (pool)    │
└─────────────┘     resp/{shard}     └─────────┘     req/+           └─────────────┘
```

- **loadgen**: Generates N clients, each sends requests and measures response latency
- **worker**: Subscribes to `req/+`, processes messages, responds to `resp/{shard}`
- **EMQX**: MQTT broker handling all pub/sub traffic

## Quick Start

```bash
# Start with default settings (1 loadgen = 10k clients)
docker compose up -d

# Scale to more clients (e.g., 3 loadgens = 30k clients)
docker compose up -d --scale loadgen=3

# View logs
docker compose logs -f worker
docker compose logs -f loadgen

# Stop
docker compose down
```

## Configuration

### Worker

| Environment Variable | Default | Description |
|---------------------|---------|-------------|
| `MQTT_BROKER` | `tcp://127.0.0.1:1883` | MQTT broker address |
| `MQTT_SUB` | `req/+` | Topic pattern to subscribe |
| `MQTT_QOS` | `0` | QoS level (0, 1, 2) |
| `WORKERS` | `GOMAXPROCS` | Number of worker goroutines |
| `QUEUE_CAP` | `200000` | Internal queue capacity |
| `MODE` | `health` | Work simulation: `health` (no-op), `sleep`, `cpu` |
| `SLEEP_MS` | `2` | Sleep duration in `sleep` mode |
| `CPU_WORK` | `2000` | CPU burn iterations in `cpu` mode |
| `METRICS_PORT` | `8080` | Metrics HTTP port |
| `PPROF_PORT` | `6060` | pprof HTTP port |

### Loadgen

| Environment Variable | Default | Description |
|---------------------|---------|-------------|
| `MQTT_BROKER` | `tcp://127.0.0.1:1883` | MQTT broker address |
| `CLIENTS` | `20000` | Number of MQTT clients per instance |
| `SHARDS` | `128` | Number of shards for topic partitioning |
| `INTERVAL_MS` | `1000` | Target interval between requests per client |
| `REQ_QOS` | `0` | QoS for request messages |
| `RESP_QOS` | `0` | QoS for response subscription |
| `WARMUP_SEC` | `5` | Warmup period (latency not recorded) |
| `DURATION_SEC` | `60` | Total test duration |
| `MAX_INFLIGHT_PER_CLIENT` | `1` | Max pending requests per client |
| `CLIENT_ID_PREFIX` | hostname | Prefix for client IDs |
| `CONNECT_RETRIES` | `10` | Connection retry attempts |
| `CONNECT_BACKOFF_MS` | `200` | Backoff between retries |
| `METRICS_PORT` | `8090` | Metrics HTTP port |

## Metrics

### Worker Metrics (http://localhost:8080/debug/vars)

| Metric | Description |
|--------|-------------|
| `recv_total` | Total messages received |
| `enq_total` | Messages enqueued successfully |
| `drop_total` | Messages dropped (queue full) |
| `resp_total` | Responses sent |
| `queue_depth` | Current queue depth |

### Loadgen Metrics (http://localhost:8090/debug/vars)

| Metric | Description |
|--------|-------------|
| `sent_total` | Total requests sent |
| `recv_match_total` | Responses received (matching client) |
| `recv_ignore_total` | Responses ignored (other clients in shard) |
| `lat_p50_us` | P50 latency (microseconds) |
| `lat_p95_us` | P95 latency (microseconds) |
| `lat_p99_us` | P99 latency (microseconds) |
| `pub_err_total` | Publish errors |
| `conn_retry_total` | Connection retries |

## Scaling

```bash
# 30k clients (3 loadgen instances)
docker compose up -d --scale loadgen=3

# 50k clients (5 loadgen instances)
docker compose up -d --scale loadgen=5
```

**Note**: Scaling beyond ~50k clients on a single EMQX node may require:
- Increasing EMQX resources (CPU/memory)
- Tuning kernel parameters (`ulimit`, `sysctl`)
- Using EMQX cluster

## EMQX Dashboard

Access at http://localhost:18083
- Username: `admin`
- Password: `public`

## Development

```bash
# Rebuild after code changes
docker compose build --no-cache

# Rebuild specific service
docker compose build worker
docker compose build loadgen
```
