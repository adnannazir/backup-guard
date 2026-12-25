#!/usr/bin/env sh
# Corrupts the newest database dump on purpose, then runs a check.
# Watch the alert arrive at http://localhost:8025 and the report turn red at http://localhost:8080.
set -eu
cd "$(dirname "$0")"
pgguard() { docker compose exec -T pgguard pgguard -q "$@"; }

newest=$(pgguard list | awk '$2 == "logical" && $3 == "ok" {run = $1} END {print run}')
[ -n "$newest" ] || { echo "No backup yet. Try again in a minute."; exit 1; }
echo "Corrupting shop.dump in backup $newest ..."
docker compose exec -T pgguard sh -c \
  "printf 'this is not a backup' | dd of=/var/lib/pgguard/backups/$newest/shop.dump bs=1 seek=4096 conv=notrunc 2>/dev/null"

echo "Running pgguard verify:"
pgguard verify "$newest" || true
pgguard report >/dev/null
echo
echo "Alert email:  http://localhost:8025"
echo "Report:       http://localhost:8080"
echo "Nothing is deleted while a backup is bad. Remove this one with:"
echo "  docker compose exec pgguard pgguard delete $newest --yes --force"
