# ShardFS on Kubernetes

Demo manifests with PersistentVolumeClaims, readiness/liveness probes, and resource requests.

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

Build and load images (`shardfs/master-server`, `shardfs/auth-server`, `shardfs/api-gateway`, `shardfs/chunkserver`) into the cluster (`kind load` / registry).

Chunk servers use a 3-replica StatefulSet with per-pod PVCs. Set `CHUNK_ADDR_SUFFIX` so each pod advertises `$(SERVER_ID).chunk-server.shardfs.svc.cluster.local:50051`.

Prefer Docker Compose for local work.
