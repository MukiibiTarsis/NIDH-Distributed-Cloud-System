#!/usr/bin/env bash
set -euo pipefail
[ -f .env ] || cp .env.example .env
command -v docker >/dev/null || { echo 'Docker is required'; exit 1; }
echo 'Starting broker seed and database seed...'
docker compose up -d rabbit1 yb1
sleep 20
echo 'Starting replicas...'
docker compose up -d rabbit2 rabbit3 yb2 yb3 postgres_read redis
sleep 25
echo 'Starting API + worker; check logs before considering startup successful...'
docker compose up -d --build api worker projector
echo 'Inspect: docker compose ps; docker compose logs --tail=60 worker projector postgres_read'
echo 'Verify quorum membership manually; this script does NOT certify fault tolerance.'
