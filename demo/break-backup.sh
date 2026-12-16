#!/usr/bin/env sh
# Corrupts the newest backup on purpose, then runs a check.
# Watch the alert arrive at http://localhost:8025 and the report turn red at http://localhost:8080.
set -eu
cd "$(dirname "$0")"

newest=$(docker compose exec -T pgguard sh -c 'ls -1d /var/lib/pgguard/backups/20*Z | tail -n 1')
echo "Corrupting ${newest}/shop.dump ..."
docker compose exec -T pgguard sh -c \
  "printf 'this is not a backup' | dd of='${newest}/shop.dump' bs=1 seek=4096 conv=notrunc 2>/dev/null"

echo "Running pgguard verify:"
docker compose exec -T pgguard pgguard verify || true
docker compose exec -T pgguard pgguard -q report >/dev/null
echo
echo "Alert email:  http://localhost:8025"
echo "Report:       http://localhost:8080"
echo "The next scheduled backup is a fresh one, so the report turns green again after it."
