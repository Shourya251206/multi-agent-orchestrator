#!/usr/bin/env bash
# Bring the full stack up under Docker Compose, run two workflows (clean + one revision), audit, tear down.
set -uo pipefail
# NOTE: removes the local mao:local image and the compose volume of project 'mao' (both created by this repo).
cd "$(dirname "$0")/.."
out=results/${1:-gate2}/compose
mkdir -p "$out"
# Build from THIS checkout (downloads pinned wheels first). A build failure must fail the run: an earlier
# version ignored it and silently reused a stale image (bug #5, found by the clean-checkout verification).
docker image rm -f mao:local >/dev/null 2>&1 || true
if ! scripts/build_images.sh > "$out/build.log" 2>&1; then echo "image build FAILED (see $out/build.log)"; exit 1; fi
echo "image=$(docker image inspect mao:local --format '{{.Id}}')" | tee "$out/image.txt"
docker compose up -d --wait 2>&1 | tail -2
docker compose ps --format '{{.Service}} {{.Name}} {{.Status}}' > "$out/ps.txt"
docker compose run --rm cli submit --namespace compose --task dev-001 --run-id compose-dev-001 > "$out/submit1.json"
docker compose run --rm cli submit --namespace compose --task dev-002 --run-id compose-dev-002 > "$out/submit2.json"
docker compose run --rm cli wait --namespace compose --run-id compose-dev-001 --timeout 60 > "$out/wait1.json"; rc1=$?
docker compose run --rm cli wait --namespace compose --run-id compose-dev-002 --timeout 60 > "$out/wait2.json"; rc2=$?
docker compose run --rm cli result --namespace compose --run-id compose-dev-002 > "$out/result2.json"
docker compose run --rm cli audit --namespace compose > "$out/audit.json"; rca=$?
docker compose exec -T redis redis-cli INFO persistence | tr -d '\r' | grep -E "aof_enabled|aof_last_write_status|aof_rewrite_in_progress" > "$out/redis_persistence.txt"
docker compose logs --no-color > "$out/compose_logs.txt" 2>&1
docker compose down -v 2>&1 | tail -1
echo "wait1=$rc1 wait2=$rc2 audit=$rca" | tee "$out/exit_codes.txt"
[ $rc1 -eq 0 ] && [ $rc2 -eq 0 ] && [ $rca -eq 0 ]
