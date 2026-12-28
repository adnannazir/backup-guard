#!/usr/bin/env sh
# Runs the Oracle tests against two throw-away databases in Docker.
#
#   tests/run-oracle.sh gvenzl/oracle-free:23-slim
#   tests/run-oracle.sh gvenzl/oracle-xe:18-slim -k rights      and arguments for pytest
#
# The images hold Oracle Database Free or Express Edition, which come with a licence of their own:
# https://www.oracle.com/downloads/licenses/oracle-free-license.html
set -eu
cd "$(dirname "$0")/.."
server=${1:?which image? for example gvenzl/oracle-free:23-slim}
shift
case $server in
  *oracle-xe*) service=XEPDB1 ;;
  *) service=FREEPDB1 ;;
esac
net=backup-guard-test-$$
password=test-only-password

cleanup() {
  docker rm -fv "$net-source" "$net-scratch" "$net-s3" >/dev/null 2>&1 || true
  docker network rm "$net" >/dev/null 2>&1 || true
}
trap cleanup EXIT
trap 'exit 1' INT TERM

docker build -q -t backup-guard-test:oracle . >/dev/null
docker network create "$net" >/dev/null
for name in source scratch; do
  docker run -d --name "$net-$name" --network "$net" --network-alias "$name" \
    -e ORACLE_PASSWORD=$password "$server" >/dev/null
done

# For the off-site copies
docker run -d --name "$net-s3" --network "$net" --network-alias s3 \
  -v "$PWD/demo/s3.demo.json:/etc/s3.json:ro" chrislusf/seaweedfs:latest \
  server -s3 -s3.config=/etc/s3.json -dir=/data >/dev/null

result=0
docker run --rm --network "$net" -v "$PWD:/src:ro" -w /tmp --user 0 --entrypoint sh \
  -e PYTHONPATH=/src/src -e PYTHONDONTWRITEBYTECODE=1 \
  -e BACKUP_GUARD_TEST_ORACLE_SOURCE="host=source service=$service user=system password=$password" \
  -e BACKUP_GUARD_TEST_ORACLE_SCRATCH="host=scratch service=$service user=system password=$password" \
  -e BACKUP_GUARD_TEST_ENCRYPTED -e BACKUP_GUARD_TEST_S3_ENDPOINT=http://s3:8333 \
  -e BACKUP_GUARD_TEST_S3_KEY=demo-access-key -e BACKUP_GUARD_TEST_S3_SECRET=demo-secret-key \
  backup-guard-test:oracle -c '
    /opt/backup-guard/bin/pip install -q --disable-pip-version-check --root-user-action=ignore \
      pytest pytest-xdist
    python3 /src/tests/oracle_servers.py
    exec python3 -m pytest -p no:cacheprovider -c /src/pyproject.toml --rootdir /src \
      -n 2 --dist worksteal -rs --durations 5 /src/tests/test_oracle.py "$@"' sh "$@" || result=$?

# A server that did not start, or did not survive, says why.
for name in source scratch; do
  if [ "$(docker inspect -f '{{.State.Running}}' "$net-$name")" != true ]; then
    echo "The $name server is not running:"
    docker inspect -f '{{json .State}}' "$net-$name"
    docker logs --tail 40 "$net-$name"
  fi
done
exit "$result"
