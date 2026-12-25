#!/usr/bin/env sh
# Corrupts the newest database dump on purpose, then runs a check.
# For the MySQL demo:  ./break-backup.sh mysql
# Watch the alert arrive at http://localhost:8025 and the report turn red at http://localhost:8080.
set -eu
cd "$(dirname "$0")"
file=shop.dump
if [ "${1:-}" = mysql ]; then
  export COMPOSE_FILE=docker-compose.mysql.yml
  file=shop.sql.gz
fi
guard() { docker compose exec -T backup-guard backup-guard -q "$@"; }

newest=$(guard list | awk '$2 == "logical" && $3 == "ok" {run = $1} END {print run}')
[ -n "$newest" ] || { echo "No backup yet. Try again in a minute."; exit 1; }
echo "Corrupting $file in backup $newest ..."
docker compose exec -T backup-guard sh -c \
  "printf 'this is not a backup' | dd of=/var/lib/backup-guard/backups/$newest/$file bs=1 seek=4096 conv=notrunc 2>/dev/null"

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
echo "  docker compose${COMPOSE_FILE:+ -f $COMPOSE_FILE} exec backup-guard backup-guard delete $newest --yes --force"
