# ShardFS on Kubernetes

Sketches for a single-namespace demo cluster. Prefer Docker Compose for local work.

```bash
kubectl apply -f namespace.yaml
kubectl apply -f configmap.yaml
cp secrets.example.yaml secrets.yaml   # edit values, do not commit
kubectl apply -f secrets.yaml
kubectl apply -f mongo.yaml
kubectl apply -f auth.yaml
kubectl apply -f master.yaml
kubectl apply -f master-standby.yaml
kubectl apply -f gateway.yaml
kubectl apply -f chunk-servers.yaml
```

Images are expected to be built and loaded into the cluster (`kind load` / registry).
Env var names match the Compose stack (`MASTER_SEEDS`, `AUTH_JWKS_URL`, `SERVICE_CLIENT_SECRET`, etc.).

Chunk gRPC ports: `50051` / `50053` / `50054`. Optional `HEALTH_ADDR=:8088` serves `GET /healthz`.
