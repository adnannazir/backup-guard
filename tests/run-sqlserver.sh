#!/usr/bin/env sh
# Runs the SQL Server tests against two throw-away servers in Docker.
#
#   ACCEPT_EULA=Y tests/run-sqlserver.sh 2022
#   ACCEPT_EULA=Y tests/run-sqlserver.sh 2019 2022 -k rights     from one version to a newer one,
#                                                                and arguments for pytest
#
# The servers are Microsoft's Developer edition, which is not for production. ACCEPT_EULA=Y says
# that you accept its license: https://go.microsoft.com/fwlink/?LinkId=746388
set -eu
cd "$(dirname "$0")/.."
: "${ACCEPT_EULA:?read the license first, see the top of this script}"
source=${1:?which version? for example 2022}
shift
case ${1:-} in
  20??) scratch=$1; shift ;;
  *) scratch=$source ;;
esac
net=backup-guard-test-$$
password=Test-only-passw0rd

cleanup() {
  docker rm -fv "$net-source" "$net-scratch" >/dev/null 2>&1 || true
  docker volume rm "$net-source" "$net-scratch" >/dev/null 2>&1 || true
  docker network rm "$net" >/dev/null 2>&1 || true
}
trap cleanup EXIT
trap 'exit 1' INT TERM

docker build -q -t backup-guard-test:sqlserver . >/dev/null
docker network create "$net" >/dev/null
for name in source scratch; do
  [ $name = source ] && version=$source || version=$scratch
  image=mcr.microsoft.com/mssql/server:$version-latest
  group=$(docker run --rm --entrypoint id "$image" -g)
  docker volume create "$net-$name" >/dev/null
  # The group of the server gets access to the shared folder, and nobody else.
  docker run --rm --user 0 --entrypoint sh -v "$net-$name:/transfer" backup-guard-test:sqlserver \
    -c "chown :$group /transfer && chmod 2770 /transfer"
  docker run -d --name "$net-$name" --network "$net" --network-alias "$name" \
    -v "$net-$name:/transfer" -e ACCEPT_EULA="$ACCEPT_EULA" -e MSSQL_PID=Developer \
    -e MSSQL_SA_PASSWORD=$password -e MSSQL_MEMORY_LIMIT_MB=2048 \
    "$image" >/dev/null
done

login="user=sa password=$password server_dir=/transfer"
result=0
docker run --rm --network "$net" -v "$PWD:/src:ro" -w /tmp --user 0 --entrypoint sh \
  -v "$net-source:/source" -v "$net-scratch:/scratch" \
  -e PYTHONPATH=/src/src -e PYTHONDONTWRITEBYTECODE=1 -e BACKUP_GUARD_TEST_ENCRYPTED \
  -e BACKUP_GUARD_TEST_MSSQL_SOURCE="host=source local_dir=/source $login" \
  -e BACKUP_GUARD_TEST_MSSQL_SCRATCH="host=scratch local_dir=/scratch $login" \
  backup-guard-test:sqlserver -c '
    /opt/backup-guard/bin/pip install -q --disable-pip-version-check --root-user-action=ignore \
      pytest
    python3 /src/tests/sqlserver_servers.py
    exec python3 -m pytest -p no:cacheprovider -c /src/pyproject.toml --rootdir /src \
      -rs --durations 5 /src/tests/test_sqlserver.py "$@"' sh "$@" || result=$?

# A server that did not start, or did not survive, says why.
for name in source scratch; do
  if [ "$(docker inspect -f '{{.State.Running}}' "$net-$name")" != true ]; then
    echo "The $name server is not running:"
    docker logs --tail 40 "$net-$name"
  fi
done
exit "$result"
