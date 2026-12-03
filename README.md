# ShardFS

GFS-style distributed file system in Go: content-defined chunking (FastCDC), master primary/standby HA, three chunk servers with chain replication, JWT auth (Ed25519/JWKS), HTTP API gateway, and a CLI client.

## Architecture

```
gfs-client ──login──► auth-server (:8081)
          ──files──► api-gateway (:8080) ──gRPC──► master primary/standby (:50052 / :50055)
          ──chunks─► chunk servers (:50051 / :50053 / :50054)  [capability JWT]
```

| Component | Role |
|-----------|------|
| **auth-server** | Users, RBAC, signs access/capability/service JWTs; publishes JWKS |
| **api-gateway** | Verifies JWTs via cached JWKS, enforces RBAC, talks to master |
| **Master** | Namespace, placement, heartbeats; primary + hot standby (Mongo lease + event log) |
| **Chunk servers** | Single `chunkserver` module; three replicas store CDC chunks with chain replication |
| **gfs-client** | Session CLI: login / write / read / append / list / ls / mkdir / rmdir / rename / delete / **sync** |

## Quick start

```powershell
cd ShardFS-main
copy .env.example .env   # optional; edit secrets
.\scripts\up.ps1
.\scripts\e2e_cdc.ps1 -SkipFailover   # or full e2e
```

Unified compose: [`docker-compose.yml`](docker-compose.yml) (creates network `shared_file_network`).

### Ports

| Service | Host ports |
|---------|------------|
| MongoDB | 27017 |
| Master primary / standby | 50052 / 50055 (+ health 8082 / 8083) |
| Auth | 8081 |
| Gateway | 8080 (+ `/admin`) |
| Chunk 1 / 2 / 3 | 50051 / 50053 / 50054 |

### CLI examples

```powershell
docker compose run --rm -e AUTH_URL=http://auth:8081 -e GATEWAY_URL=http://gateway:8080 `
  -e SHARDFS_PASSWORD=admin-change-me gfs-client login admin --password admin-change-me

docker compose run --rm -e AUTH_URL=http://auth:8081 -e GATEWAY_URL=http://gateway:8080 `
  -v ${PWD}/gfs-client/data:/data gfs-client write /data/hello.txt /data/demo/hello.txt

docker compose run --rm -e GATEWAY_URL=http://gateway:8080 gfs-client list
docker compose run --rm -e GATEWAY_URL=http://gateway:8080 `
  -v ${PWD}/gfs-client/data:/data gfs-client read /data/demo/hello.txt /data/out.txt
```

### Multi-device folder sync

Keep a local folder mirrored with a remote prefix (other laptops pull the same prefix):

```powershell
gfs-client login admin --password admin-change-me
gfs-client sync --local $HOME\ShardFS --remote /sync/me --device laptop-a --watch
# on another machine (same account):
gfs-client sync --local $HOME\ShardFS --remote /sync/me --device laptop-b --watch
```

- Local edits are uploaded (whole-file CDC overwrite).
- Remote changes arrive via poll + optional SSE (`GET /v1/sync/watch`).
- Conflicts **keep both**: `file (conflict-<device>).ext` plus upload of the sibling.
- Offline writes queue under `.shardfs-sync/offline.json`.

Details: [docs/SYNC.md](docs/SYNC.md).

Default bootstrap admin: `admin` / `admin-change-me` (override via `BOOTSTRAP_ADMIN_*`).

### Important env vars

See [`.env.example`](.env.example). Highlights:

- `SERVICE_CLIENT_SECRET` — shared by master/chunks/gateway to mint service tokens from auth
- `MASTER_SEEDS` — comma-separated masters for primary discovery
- `LEASE_TTL_SEC` — master lease TTL (default 4)
- `QUOTA_RPS` / `QUOTA_BURST` — gateway per-user rate limit
- `STORAGE_QUOTA_BYTES` — gateway per-user storage cap (`0` disables)
- `AUTH_URL` / `GATEWAY_URL` — client control plane
- Master reclaim: `DELETE_RETRY_INTERVAL_SEC`, `ORPHAN_GC_INTERVAL_SEC`, `ORPHAN_GC_GRACE_SEC`

## Development

```powershell
# unit tests (requires Go 1.22+)
cd auth-server; go test ./...
cd ../api-gateway; go test ./...
cd ../gfs-client; go test ./...
cd ../Master_Server; go test ./server -count=1
cd ../Chunk_Servers/chunkserver; go test ./... -count=1
```

Health: `/healthz`, readiness `/readyz`, Prometheus text `/metrics` on master (`HEALTH_ADDR`), gateway, and chunk servers.

CI: [`.github/workflows/ci.yml`](.github/workflows/ci.yml) (unit + `go vet` + compose config + k8s dry-run).

Kubernetes: [`deploy/k8s/`](deploy/k8s/) (PVCs, probes, StatefulSet chunk servers).

Backup: [`deploy/BACKUP.md`](deploy/BACKUP.md).

## Notes

- Chunk bytes never pass through the gateway; the client uses short-lived **capability** JWTs (revocable per file via `/v1/capabilities/revoke-file`).
- Standby master shares the primary Mongo URI for metadata (HA hardening).
- Namespaces: `POST/GET/DELETE /v1/dirs`, `POST /v1/dirs/rename`; CLI `mkdir` / `ls` / `rmdir` / `rename`.
- Write leases + chunk version fencing on `ReportChunk`; drain/rebalance/compaction via `/v1/admin/*`.
- Optional gRPC TLS: `GRPC_TLS_CA_FILE` (+ client cert/key for mTLS).
- CDC defaults: min 16 MiB / avg 64 MiB / max 128 MiB (`SHARDFS_*_CHUNK_BYTES`).
- Multi-device folder sync: `gfs-client sync` + `/v1/sync/changes` / `/v1/sync/watch` (see [docs/SYNC.md](docs/SYNC.md)).
