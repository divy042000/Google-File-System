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
| **Chunk servers** | Store CDC chunks; leader write + chain replicate |
| **gfs-client** | Session CLI: login / write / read / append / list / delete |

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

Default bootstrap admin: `admin` / `admin-change-me` (override via `BOOTSTRAP_ADMIN_*`).

### Important env vars

See [`.env.example`](.env.example). Highlights:

- `SERVICE_CLIENT_SECRET` — shared by master/chunks/gateway to mint service tokens from auth
- `MASTER_SEEDS` — comma-separated masters for primary discovery
- `LEASE_TTL_SEC` — master lease TTL (default 4)
- `QUOTA_RPS` / `QUOTA_BURST` — gateway per-user rate limit
- `AUTH_URL` / `GATEWAY_URL` — client control plane

## Development

```powershell
# unit tests (requires Go 1.22+)
cd auth-server; go test ./...
cd ../api-gateway; go test ./...
cd ../gfs-client; go test ./...
cd ../Master_Server; go test ./server -count=1
```

CI: [`.github/workflows/ci.yml`](.github/workflows/ci.yml).

Kubernetes sketches: [`deploy/k8s/`](deploy/k8s/).

## Notes

- Chunk bytes never pass through the gateway; the client uses short-lived **capability** JWTs.
- Standby master shares the primary Mongo URI for metadata (HA hardening).
- CDC defaults: min 16 MiB / avg 64 MiB / max 128 MiB (`SHARDFS_*_CHUNK_BYTES`).
