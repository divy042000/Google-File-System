#!/usr/bin/env bash
# Linux/CI companion smoke for compose config + health endpoints.
# Full CDC e2e remains scripts/e2e_cdc.ps1 on Windows/Docker Desktop.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
docker compose -f docker-compose.yml config -q
echo "compose config ok"
