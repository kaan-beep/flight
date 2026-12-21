# Flight Radar on Kubernetes

This guide deploys the producer/consumer stack from [`kubernetes.yaml`](kubernetes.yaml).
It covers a local cluster (Docker Desktop, minikube) first, then a real cluster with an image registry.

> The manifests in [`k8s/`](k8s/) are for the legacy single-process version; see [`legacy/`](legacy/).

## Architecture

```
┌──────────────── namespace: flight-radar ────────────────┐
│                                                         │
│   Producer ──▶ Kafka ◀── Consumer ──▶ WebSocket :8765    │
│      │           │                                      │
│      ▼           ▼                                      │
│  PostgreSQL   Zookeeper                                 │
│                                                         │
└─────────────────────────────────────────────────────────┘
```

## Prerequisites

- A Kubernetes cluster (1.24+): Docker Desktop, minikube, AKS, EKS or GKE
- `kubectl` configured for that cluster
- Docker

## 1. Local cluster (Docker Desktop / minikube)

Optionally set OpenSky credentials first (anonymous access is heavily rate-limited):

```bash
export OPENSKY_USERNAME="your_username"
export OPENSKY_PASSWORD="your_password"
```

**Automated:**

```bash
bash setup-kubernetes.sh
```

**Manual:**

```bash
# Tags must match the image names in kubernetes.yaml
docker build -f Dockerfile.producer -t flight-producer:local .
docker build -f Dockerfile.consumer -t flight-consumer:local .

kubectl apply -f kubernetes.yaml

kubectl get pods -n flight-radar
kubectl get services -n flight-radar
```

Access from the host:

| Service | Address |
|---------|---------|
| WebSocket | `ws://localhost:30765` |
| Kafka | `kubectl port-forward -n flight-radar svc/kafka 9092:9092` |
| PostgreSQL | `kubectl port-forward -n flight-radar svc/postgres 5432:5432` |

## 2. Real cluster with a registry

### Registry credentials

```bash
REGISTRY="your-registry.azurecr.io"

kubectl create namespace flight-radar

kubectl create secret docker-registry registry-credentials \
  --docker-server=$REGISTRY \
  --docker-username=<username> \
  --docker-password=<password> \
  -n flight-radar
```

### Build and push images

```bash
docker build -t $REGISTRY/flight-producer:latest -f Dockerfile.producer .
docker push $REGISTRY/flight-producer:latest

docker build -t $REGISTRY/flight-consumer:latest -f Dockerfile.consumer .
docker push $REGISTRY/flight-consumer:latest
```

Then, in `kubernetes.yaml`, change the producer and consumer `image:` values from `flight-producer:local` and
`flight-consumer:local` to the images you pushed, and add `imagePullSecrets: [{name: registry-credentials}]` to both pod specs.

### Secrets

`kubernetes.yaml` ships with placeholder secrets. Replace them before deploying anywhere public:

```bash
kubectl -n flight-radar create secret generic flight-secrets \
  --from-literal=PG_PASSWORD=your-password \
  --from-literal=OPENSKY_USERNAME=your-username \
  --from-literal=OPENSKY_PASSWORD=your-password \
  --dry-run=client -o yaml | kubectl apply -f -
```

### Deploy and verify

```bash
kubectl apply -f kubernetes.yaml

kubectl -n flight-radar get pods
kubectl -n flight-radar get svc
kubectl -n flight-radar get pvc

kubectl -n flight-radar port-forward svc/consumer 8765:8765
# then connect to ws://localhost:8765
```

For production, use a real storage class (Azure Disk, AWS EBS, …) for the volumes.

## Configuration

**ConfigMap `flight-config`:** `KAFKA_BROKER`, `KAFKA_TOPIC`, `PG_HOST`, `PG_PORT`, `PG_DB`, `PG_USER`

**Secret `flight-secrets`:** `PG_PASSWORD`, `OPENSKY_USERNAME`, `OPENSKY_PASSWORD`

## Storage

| Volume | Size | Contents |
|--------|------|----------|
| PostgreSQL | 10Gi | Historical flight data |
| Kafka | 20Gi | Topic logs and consumer offsets |
| Zookeeper | 5Gi | Cluster state |

## Resource limits

| Service | Memory | CPU |
|---------|--------|-----|
| Producer | 160Mi | 500m |
| Consumer | 128Mi | 500m |
| Kafka | 448Mi | 1000m |
| PostgreSQL | 192Mi | 500m |
| Zookeeper | 192Mi | 200m |

These limits are sized for a small local cluster. Change them in the `resources` section of each deployment in `kubernetes.yaml`.

## Scaling

```bash
# More WebSocket consumers
kubectl -n flight-radar scale deployment consumer --replicas=3

# Or autoscale on CPU
kubectl -n flight-radar autoscale deployment consumer --min=1 --max=5 --cpu-percent=80
```

## Logs and monitoring

```bash
kubectl -n flight-radar logs -f deployment/producer
kubectl -n flight-radar logs -f deployment/consumer
kubectl -n flight-radar logs -f deployment/kafka

kubectl -n flight-radar top pods
kubectl -n flight-radar get events --sort-by='.lastTimestamp'
```

## Troubleshooting

**Pod not starting**

```bash
kubectl -n flight-radar describe pod <pod-name>
kubectl -n flight-radar logs <pod-name>
```

**Image pull failing (registry auth)**

```bash
kubectl -n flight-radar get events | grep -i pull
```

**Kafka not reachable**

```bash
kubectl -n flight-radar get svc kafka
kubectl -n flight-radar logs deployment/kafka
```

**PostgreSQL connection failing**

```bash
kubectl -n flight-radar exec -it deployment/postgres -- \
  psql -U postgres -d flightradar -c "SELECT 1;"
```

**Producer dead-letter queue**

```bash
kubectl -n flight-radar exec -it deployment/producer -- cat failed_flights.jsonl
```

## Cleanup

```bash
kubectl delete namespace flight-radar
```

## Next steps

- Ingress for the WebSocket and frontend
- Prometheus and Grafana monitoring
- Multi-broker Kafka for replication
