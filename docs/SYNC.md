# Multi-device write sync

## Model

- **Cluster is source of truth.** Each laptop runs `gfs-client sync` against the same remote prefix (e.g. `/sync/me`).
- **Whole-file sync** via FastCDC upload/overwrite (not byte-range).
- **Conflicts:** keep-both — rename local dirty file to `name (conflict-<device>).ext` and still apply the remote version.

## Components

| Piece | Role |
|-------|------|
| Master `sync_events` | Changelog (`put` / `delete` / `rename`) with monotonic `seq` |
| `GET /v1/sync/changes?since=&prefix=` | Poll API (gateway, authenticated) |
| `GET /v1/sync/watch` | SSE push (gateway proxies master) |
| `gfs-client sync` | Local scan + upload, remote pull, offline queue, optional SSE |

## State on disk

Under `<local>/.shardfs-sync/`:

- `index.json` — path → local hash, remote hashes, cursor
- `offline.json` — queued puts/deletes while disconnected

## Suggested usage

1. Create the same remote prefix on every device (`mkdir` happens automatically).
2. Point `--local` at the folder you edit day-to-day.
3. Use a unique `--device` per laptop.
4. Leave `--watch` on for near-real-time; poll still runs as backup.

## Limits

- Empty files are skipped (CDC upload requires bytes).
- Very large folders: use `--include` prefixes for selective sync.
- Simultaneous edits within one poll window produce conflict siblings intentionally.
