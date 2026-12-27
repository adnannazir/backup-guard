#!/usr/bin/env sh
# Runs the MySQL and MariaDB tests against throw-away servers in Docker.
#
#   tests/run-mysql.sh mysql:8.4                  the servers and the client programs
#   tests/run-mysql.sh mysql:8.0 mysql:8.4        an older server with newer client programs
#   tests/run-mysql.sh mariadb:11.8 mariadb:11.8 -k accounts     and arguments for pytest
#   SCRATCH=mysql:8.0 tests/run-mysql.sh mysql:5.7 mysql:8.0 -k moving     a newer scratch server
set -eu
cd "$(dirname "$0")/.."
server=${1:?which image? for example mysql:8.4}
client=${2:-$server}
[ $# -gt 2 ] && shift 2 || shift $#

tag=backup-guard-test:$(echo "$client" | tr -c 'a-z0-9.\n' '-')
net=backup-guard-test-$$
password=test-only-password

tools=$(mktemp -d)
chmod 755 "$tools"  # the tests run as another user

cleanup() {
  docker rm -fv "$net-source" "$net-scratch" "$net-s3" >/dev/null 2>&1 || true
  docker network rm "$net" >/dev/null 2>&1 || true
  rm -f "$tools/mariadb-binlog"
  rmdir "$tools"
}
trap cleanup EXIT
trap 'exit 1' INT TERM

docker build -q -f Dockerfile.mysql --build-arg "CLIENT=$client" -t "$tag" . >/dev/null
docker network create "$net" >/dev/null
start() {
  name=$1 image=$2
  shift 2
  docker run -d --name "$net-$name" --network "$net" --network-alias "$name" \
    -e MYSQL_ROOT_PASSWORD=$password -e MARIADB_ROOT_PASSWORD=$password "$image" "$@" >/dev/null
}
# The source writes a binary log, as most real servers do. A scratch server needs none.
set_up="--log-bin=binlog --server-id=1"
case $server in
  mysql:5.*)  # rows in the log became the default with 5.7.7
    set_up="$set_up --binlog-format=ROW"
    ;;
  mariadb:11.4*)  # one of them stores its files in another way, which a copy has to notice
    set_up="$set_up --innodb-page-size=8k --innodb-data-file-path=ibdata1:12M;ibdata2:12M:autoextend"
    ;;
esac
# shellcheck disable=SC2086  # several words
start source "$server" $set_up
case $server in
  mysql*) start scratch "${SCRATCH:-$server}" --skip-log-bin ;;
  *)
    start scratch "${SCRATCH:-$server}"
    # For the test of recovery by hand. The images of MySQL do not have this program.
    docker cp "$net-source:/usr/bin/mariadb-binlog" "$tools/" >/dev/null
    ;;
esac

# For the off-site copies
docker run -d --name "$net-s3" --network "$net" --network-alias s3 \
  -v "$PWD/demo/s3.demo.json:/etc/s3.json:ro" chrislusf/seaweedfs:latest \
  server -s3 -s3.config=/etc/s3.json -dir=/data >/dev/null

# The files of the source are there as well, because mariadb-backup reads them.
docker run --rm --network "$net" --volumes-from "$net-source:ro" \
  -v "$PWD:/src:ro" -v "$tools:/tools:ro" -w /tmp --user 0 --entrypoint sh \
  -e HOME=/tmp -e PYTHONPATH=/src/src -e PYTHONDONTWRITEBYTECODE=1 \
  -e BACKUP_GUARD_TEST_MYSQL_SOURCE="host=source user=root password=$password" \
  -e BACKUP_GUARD_TEST_MYSQL_SCRATCH="host=scratch user=root password=$password" \
  -e BACKUP_GUARD_TEST_ENCRYPTED -e BACKUP_GUARD_TEST_S3_ENDPOINT=http://s3:8333 \
  -e BACKUP_GUARD_TEST_S3_KEY=demo-access-key -e BACKUP_GUARD_TEST_S3_SECRET=demo-secret-key \
  "$tag" -c '
    export PATH="$PATH:/tools"
    /opt/backup-guard/bin/pip install -q --disable-pip-version-check --root-user-action=ignore \
      pytest pytest-xdist
    python3 /src/tests/mysql_servers.py
    python3 -c "
import time, urllib.request
for _ in range(60):
    try:
        urllib.request.urlopen(\"http://s3:8333/status\", timeout=2)
        break
    except OSError:
        time.sleep(1)"
    # As the user of the image, because the database servers refuse root.
    run() { setpriv --reuid 999 --regid 999 --clear-groups python3 -m pytest -p no:cacheprovider -c /src/pyproject.toml --rootdir /src -rs "$@"; }
    result=0
    run -n auto /src/tests/test_mysql.py "$@" || result=$?
    # These need the servers for themselves, so they run alone, one after the other.
    run /src/tests/test_binlog_servers.py "$@" || second=$?
    run /src/tests/test_server_copies.py "$@" || third=$?
    # 5 means that -k chose none of the tests in that file.
    for code in "$result" "${second:-0}" "${third:-0}"; do
      case $code in 0 | 5) ;; *) exit "$code" ;; esac
    done' sh "$@"
