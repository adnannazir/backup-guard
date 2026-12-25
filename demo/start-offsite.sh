#!/bin/sh
# Makes a bucket and a key pair for the demo, then starts the scheduler.
set -eu
backups=/var/lib/pgguard/backups
[ -f "$backups/demo.key" ] || pgguard keygen -o "$backups/demo.key" > "$backups/demo.pub"
/opt/pgguard/bin/python - <<'PY'
import os
import boto3

s3 = boto3.client(
    "s3",
    endpoint_url="http://s3:8333",
    region_name="us-east-1",
    aws_access_key_id=os.environ["S3_ACCESS_KEY"],
    aws_secret_access_key=os.environ["S3_SECRET_KEY"],
)
if "backups" not in {b["Name"] for b in s3.list_buckets().get("Buckets", [])}:
    s3.create_bucket(Bucket="backups")
PY
exec pgguard schedule --now
