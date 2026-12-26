#!/usr/bin/env sh
# Starts a built image and looks whether everything is in it.
#   tests/smoke-image.sh ghcr.io/adnannazir/backup-guard:mysql-8.4 linux/arm64
set -eu
image=$1
platform=${2:-linux/amd64}
expected=$(sed -n 's/^__version__ = "\(.*\)"/\1/p' "$(dirname "$0")/../src/backup_guard/__init__.py")
run() { docker run --rm --platform "$platform" --network none "$@"; }

run "$image" --version | grep -F "$expected"
run --entrypoint python3 "$image" -c 'import backup_guard, boto3, oracledb, psycopg, pymysql, pyrage'
[ "$(run --entrypoint id "$image" -u)" != 0 ] || { echo "it runs as root"; exit 1; }
run --entrypoint sh "$image" -c 'touch /var/lib/backup-guard/backups/x'

tag=${image##*:}
case $tag in
  *postgres-*) want="(PostgreSQL) ${tag##*-}." program=pg_dump ;;
  *mysql-*) want="Ver ${tag##*-}." program=mysqldump ;;
  *mariadb-*) want="${tag##*-}." program=mariadb-dump ;;
  *) want= program=pg_dump ;;
esac
run --entrypoint "$program" "$image" --version | grep -F -- "$want"
echo "$image ($platform): works"
