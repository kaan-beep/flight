# Legacy single-process version

`app.py` is the first version of Flight Radar: fetching from OpenSky, writing to
PostgreSQL and Kafka, and serving the WebSocket all happen in one process.

The current architecture splits this into `producer.py` and `consumer.py` (see the
main [README](../README.md)), so each side can be restarted and scaled on its own.

This version is kept because the manifests in [`k8s/`](../k8s/) deploy it.

```bash
# Build from the repository root
docker build -f legacy/Dockerfile -t flight-radar:latest .
```
