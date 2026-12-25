#!/usr/bin/env sh
# Corrupts the newest database dump on purpose, then runs a check.
# Watch the alert arrive at http://localhost:8025 and the report turn red at http://localhost:8080.
set -eu
cd "$(dirname "$0")"
guard() { docker compose exec -T backup-guard backup-guard -q "$@"; }

newest=$(guard list | awk '$2 == "logical" && $3 == "ok" {run = $1} END {print run}')
[ -n "$newest" ] || { echo "No backup yet. Try again in a minute."; exit 1; }
echo "Corrupting shop.dump in backup $newest ..."
docker compose exec -T backup-guard sh -c \
  "printf 'this is not a backup' | dd of=/var/lib/backup-guard/backups/$newest/shop.dump bs=1 seek=4096 conv=notrunc 2>/dev/null"

echo "Running backup-guard verify:"
for _ in $(seq 60); do
  said=$(guard verify "$newest" 2>&1) || true
  case $said in
    *"another backup-guard run"*) sleep 2 ;;      # the scheduled run has to finish first
    *) break ;;
  esac
done
echo "$said"
guard report >/dev/null
echo
echo "Alert email:  http://localhost:8025"
echo "Report:       http://localhost:8080"
echo "Nothing is deleted while a backup is bad. Remove this one with:"
echo "  docker compose exec backup-guard backup-guard delete $newest --yes --force"
