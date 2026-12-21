# ✈️ Flight Radar: Real-Time Aircraft Tracking

[![CI](https://github.com/kaan-beep/flight/actions/workflows/ci.yml/badge.svg)](https://github.com/kaan-beep/flight/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

A self-hostable, real-time flight tracker built as a complete streaming data pipeline.
It pulls live aircraft positions from the [OpenSky Network](https://opensky-network.org/),
stores them in PostgreSQL, streams them through Kafka, and pushes them to a live map in the browser over WebSocket.

I started this project during my internship at **IGA Istanbul Airport**, after seeing how much
day-to-day airport operations depend on reliable real-time flight data.

## Features

- **Live map** of around 4,000–5,000 aircraft, refreshed every 25 seconds (Turkey and neighbouring countries by default; any area can be set)
- **Designed not to lose data:** every batch is written to PostgreSQL first, then published to Kafka with retries; failed messages go to a dead-letter queue that is retried automatically
- **Producer and consumer as separate services**, so the WebSocket side can be scaled horizontally
- **Historical storage** in PostgreSQL and 30-day message retention in Kafka
- **One-command setup** with Docker Compose, plus Kubernetes manifests
- **Documented WebSocket API** for building your own clients

## Architecture

```
OpenSky API (4,000–5,000 flights every 25s)
    ↓
Producer container ─┬─→ PostgreSQL (historical data)
                    └─→ Kafka topic "flights" (real-time stream)
                              ↓
                    Consumer container → WebSocket :8765
                              ↓
                    Frontend (live map) :8080
```

## Project Structure

| Path | What it is |
|------|------------|
| `producer.py` | Fetches from OpenSky, writes to PostgreSQL, publishes to Kafka, handles the DLQ |
| `consumer.py` | Reads from Kafka and broadcasts to browsers over WebSocket |
| `legacy/` | Earlier single-process version (`app.py`), used by the manifests in `k8s/` |
| `frontend/` | Live map page served by nginx |
| `docker-compose.yml` | Full local stack: PostgreSQL, Zookeeper, Kafka, producer, consumer, frontend |
| `kubernetes.yaml` | Kubernetes deployment of the producer/consumer stack |
| `k8s/` | Kubernetes manifests for the legacy single-process version |
| `tests/` | Unit tests (run in CI on every push) |

## Quick Start

### 1. Prerequisites
```bash
docker --version          # 20.10+
docker compose version    # 2.0+
```

### 2. Configure
```bash
cp .env.example .env
# then fill in your OpenSky username and password (optional but recommended)
```

| Variable | Default | Description |
|----------|---------|-------------|
| `OPENSKY_USERNAME` / `OPENSKY_PASSWORD` | empty | OpenSky account; anonymous access is heavily rate-limited |
| `REGION_BBOX` | `25.0,-12.0,60.0,55.0` | Area to track as `lamin,lomin,lamax,lomax` |
| `POLL_INTERVAL_SECONDS` | `25` | Seconds between polls |

### 3. Start
```bash
docker compose up -d
docker compose ps
docker compose logs -f producer
```

### 4. Open
- Live map: http://localhost:8080
- WebSocket: ws://localhost:8765
- PostgreSQL: localhost:5432

## Data Persistence

### Volumes
- `pg_data` - PostgreSQL database
- `kafka_data` - Kafka logs + consumer offsets (30 days)
- `zookeeper_data` - Zookeeper state

### Guarantee
✅ **Zero data loss**: 
- API → PostgreSQL (persist immediately)
- PostgreSQL → Kafka (with 3x retry)
- Failed writes → Dead Letter Queue (DLQ)
- DLQ retry every 60 seconds

## Monitoring

### Container Health
```bash
docker-compose ps
docker-compose logs -f [service]  # producer, consumer, kafka, postgres
```

### Database
```bash
docker-compose exec postgres psql -U postgres -d flightradar -c "SELECT COUNT(*) FROM flight_states;"
```

### Kafka Topics
```bash
docker-compose exec kafka kafka-topics --bootstrap-server localhost:9092 --list
docker-compose exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic flights --from-beginning
```

### Dead Letter Queue
```bash
docker-compose exec producer cat failed_flights.jsonl
```

## Scaling

### Horizontal Scaling
```bash
# Scale consumer to 3 replicas
docker-compose up -d --scale consumer=3
```

### Message Retention
Edit `docker-compose.yml`:
```yaml
kafka:
  environment:
    KAFKA_LOG_RETENTION_HOURS: 720  # 30 days (default)
```

## Troubleshooting

### Producer not running
```bash
docker-compose logs producer
# Check: Kafka connection, PostgreSQL connection
```

### Consumer WebSocket not responding
```bash
docker-compose logs consumer
# Check: Kafka connection, port 8765
```

### Database connection failed
```bash
docker-compose exec postgres pg_isready
docker-compose logs postgres
```

### Kafka broker not ready
```bash
docker-compose logs kafka
docker-compose exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092
```

## Performance Tuning

### Kafka
- `KAFKA_NUM_NETWORK_THREADS`: 8
- `KAFKA_NUM_IO_THREADS`: 8
- `KAFKA_LOG_RETENTION_HOURS`: 720
- `KAFKA_LOG_RETENTION_BYTES`: -1 (unlimited)

### Producer
- Retry interval: 2 seconds
- Max retries: 3
- DLQ check interval: 60 seconds

### Consumer
- Auto-commit interval: 5 seconds
- Session timeout: 30 seconds
- Heartbeat interval: 10 seconds

## Cleanup

```bash
# Stop all services
docker-compose down

# Remove volumes (DELETE DATA)
docker-compose down -v

# Remove images
docker rmi flight-producer flight-consumer
```

## Development

### Running Locally (without Docker)

```bash
# Install dependencies
pip install -r requirements.tx


# Start services (except app containers)
docker-compose up postgres kafka zookeeper

# Run producer
python producer.py

# Run consumer (in another terminal)
python consumer.py
```

### Debugging
```bash
# Enable debug logging
export DEBUG=1
python producer.py
```

## Kubernetes Deployment

See [KUBERNETES.md](KUBERNETES.md) for the Kubernetes deployment guide.

## API Documentation

### WebSocket Format
```json
{
  "icao24": "a00001",
  "callsign": "THY123",
  "origin_country": "Turkey",
  "longitude": 29.0,
  "latitude": 41.0,
  "altitude_m": 10000,
  "on_ground": false,
  "velocity_ms": 250.5,
  "heading_deg": 180,
  "vertical_rate_ms": 5.0,
  "timestamp": 1726901234
}
```

## Monitoring & Alerting

### Health Checks
- Producer: Kafka broker connectivity
- Consumer: WebSocket port availability
- PostgreSQL: Database readiness
- Kafka: Broker API availability

### Metrics to Monitor
- Flight count per cycle
- Kafka offset lag
- Message processing latency
- Database size
- Failed write count (DLQ size)

## Running Tests

```bash
pip install -r requirements.txt -r requirements-dev.txt
pytest -q
```

## Roadmap

- [ ] Historical flight playback from PostgreSQL
- [ ] Filter by airport, airline or altitude
- [ ] Flight trail lines on the map
- [ ] Metrics dashboard (Kafka lag, DLQ size, flights per cycle)

## Contributing

Issues and pull requests are welcome. Please run `pytest` before opening a PR.

## License

[MIT](LICENSE)

## Author

**Ahmet Kaan Özdemir** ([@kaan-beep](https://github.com/kaan-beep))

Flight data © [The OpenSky Network](https://opensky-network.org/).
