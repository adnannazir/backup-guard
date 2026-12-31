#!/usr/bin/env sh
# Installs a built package in an empty environment and uses it.
#   tests/smoke-package.sh dist/backup_guard-0.6.1-py3-none-any.whl
set -eu
package=$(realpath "$1")
expected=$(sed -n 's/^__version__ = "\(.*\)"/\1/p' "$(dirname "$0")/../src/backup_guard/__init__.py")
place=$(mktemp -d)
cd "$place"      # away from the source, which must not be found by accident

python3 -m venv venv
venv/bin/pip install -q --disable-pip-version-check "$package"
venv/bin/backup-guard --version | grep -F "$expected"
# Without the extras, a config that needs one says which.
printf 'source: {engine: mysql, host: 127.0.0.1}\nbackup: {storage: %s/b}\n' "$place" > c.yml
venv/bin/backup-guard -c c.yml doctor 2>&1 | grep -F 'backup-guard[mysql]'

venv/bin/pip install -q --disable-pip-version-check "$package[all]"
venv/bin/python -c 'import boto3, OpenSSL, oracledb, psycopg, pymysql, pyrage, pytds'
# The files that are not code: the report needs its template.
printf 'source: {host: 127.0.0.1}\nbackup: {storage: %s/b}\n' "$place" > c.yml
mkdir -p b
venv/bin/backup-guard -c c.yml report -o report.html
grep -q '<html' report.html
echo "$(basename "$package"): works"
