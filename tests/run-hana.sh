#!/usr/bin/env sh
# Runs the SAP HANA tests against a throw-away HANA express in Docker. It needs about 10 GB of
# memory and 15 GB of disk, and takes about half an hour.
#
#   AGREE_TO_SAP_LICENSE=yes tests/run-hana.sh
#   AGREE_TO_SAP_LICENSE=yes tests/run-hana.sh -k rights          arguments for pytest
#
# The variable says that you agree to SAP's developer license, for HANA express and for its Python
# driver, which is taken out of the same image: https://hub.docker.com/r/saplabs/hanaexpress
#
# HANA may need more of the machine than the usual settings give, as root:
#   sysctl -w fs.aio-max-nr=1048576 vm.max_map_count=2147483
set -eu
cd "$(dirname "$0")/.."
[ "${AGREE_TO_SAP_LICENSE:-}" = yes ] || { echo "Read the top of this script first" >&2; exit 2; }
image=${HANA_IMAGE:-saplabs/hanaexpress:latest}
name=backup-guard-test-$$
password=TestOnlyPassw0rd
files=$(ulimit -Hn)

cleanup() {
  docker rm -fv "$name" >/dev/null 2>&1 || true
  docker volume rm "$name-mounts" "$name-transfer" "$name-driver" >/dev/null 2>&1 || true
  docker network rm "$name" >/dev/null 2>&1 || true
}
trap cleanup EXIT
trap 'exit 1' INT TERM

docker build -q -t backup-guard-test:hana . >/dev/null
docker network create "$name" >/dev/null
docker run --rm --user 0 --entrypoint sh -v "$name-mounts:/hana" -v "$name-transfer:/transfer" \
  backup-guard-test:hana -c "echo '{\"master_password\": \"$password\"}' > /hana/password.json
    chown -R 12000:79 /hana /transfer; chmod 600 /hana/password.json; chmod 2770 /transfer"
# The driver: a few Python files and two libraries
docker run --rm --user 0 --entrypoint sh -v "$name-driver:/driver" "$image" -c '
  cd /hana/shared/HXE/exe/linuxx86_64/HDB_* && cp -rL python_support/hdbcli /driver/
  cp -L Py3/pyhdbcli.abi3.so libSQLDBCHDB.so /driver/ && chmod -R a+rX /driver'
docker run -d --name "$name" --hostname hana --network "$name" --network-alias hana \
  -v "$name-mounts:/hana/mounts" -v "$name-transfer:/transfer" --ulimit "nofile=$files:$files" \
  --sysctl net.ipv4.ip_local_port_range="60000 65535" "$image" \
  --agree-to-sap-license --passwords-url file:///hana/mounts/password.json >/dev/null

result=0
docker run --rm --network "$name" -v "$PWD:/src:ro" -w /tmp --user 0 --entrypoint sh \
  -v "$name-transfer:/local" -v "$name-driver:/driver:ro" \
  -e PYTHONPATH=/src/src:/driver -e PYTHONDONTWRITEBYTECODE=1 -e BACKUP_GUARD_TEST_ENCRYPTED \
  -e BACKUP_GUARD_TEST_HANA="host=hana port=39017 user=SYSTEM password=$password \
server_dir=/transfer local_dir=/local" \
  backup-guard-test:hana -c '
    /opt/backup-guard/bin/pip install -q --disable-pip-version-check --root-user-action=ignore \
      pytest
    python3 /src/tests/hana_servers.py
    exec python3 -m pytest -p no:cacheprovider -c /src/pyproject.toml --rootdir /src \
      -rs --durations 5 /src/tests/test_hana.py "$@"' sh "$@" || result=$?
[ "$(docker inspect -f '{{.State.Running}}' "$name")" = true ] || docker logs --tail 40 "$name"
exit "$result"
