# ShardFS backup & restore

## Metadata (MongoDB)

Primary metadata lives in Mongo (`gfs_db`): `file_metadata`, `directories`, `chunk_refs`, `pending_deletes`, event log, leases.

```bash
# Backup
docker exec master_server_mongodb_1 mongodump --db gfs_db --out /data/db/dump
docker cp master_server_mongodb_1:/data/db/dump ./backup-mongo

# Restore
docker cp ./backup-mongo master_server_mongodb_1:/data/db/dump
docker exec master_server_mongodb_1 mongorestore --db gfs_db /data/db/dump/gfs_db
```

## Chunk volumes

Compose named volumes `chunk_data_1..3` hold CDC blobs. Snapshot with Docker volume backup tools or bind-mount host paths in production.

Kubernetes: chunk StatefulSet PVCs and `mongo-data` / `master-data` PVCs should be covered by your CSI snapshot class.

## Auth keys

Auth signing key volume `auth_keys` (or PVC `auth-keys`) must be backed up with Mongo user/RBAC data; losing keys invalidates outstanding JWTs (expected after rotate).
