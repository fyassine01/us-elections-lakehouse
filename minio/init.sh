#!/bin/sh
# One-shot MinIO bootstrap (idempotent: safe to run many times).
#  - creates the medallion buckets + the MLflow artifact bucket
#  - keeps every bucket PRIVATE (no anonymous access)
#  - creates the application account used by Spark / NiFi / MLflow, so the
#    root credentials are never handed to applications (least privilege)
set -eu

: "${MINIO_ROOT_USER:?missing}" "${MINIO_ROOT_PASSWORD:?missing}"
: "${S3_ACCESS_KEY:?missing}" "${S3_SECRET_KEY:?missing}"

echo "Waiting for MinIO..."
tries=0
until mc alias set local "http://minio:9000" "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null 2>&1; do
  tries=$((tries + 1))
  [ "$tries" -ge 60 ] && { echo "MinIO not reachable after 120 s"; exit 1; }
  sleep 2
done

for bucket in bronze silver gold mlflow; do
  mc mb --ignore-existing "local/${bucket}"
  mc anonymous set none "local/${bucket}" >/dev/null
done

# Policy: the application user may only touch the four project buckets
# (no bucket creation/deletion, no admin API).
cat > /tmp/lakehouse-rw.json <<'POLICY'
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:GetBucketLocation", "s3:ListBucket", "s3:ListBucketMultipartUploads"],
      "Resource": ["arn:aws:s3:::bronze", "arn:aws:s3:::silver", "arn:aws:s3:::gold", "arn:aws:s3:::mlflow"]
    },
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject",
                 "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"],
      "Resource": ["arn:aws:s3:::bronze/*", "arn:aws:s3:::silver/*", "arn:aws:s3:::gold/*", "arn:aws:s3:::mlflow/*"]
    }
  ]
}
POLICY

mc admin policy create local lakehouse-rw /tmp/lakehouse-rw.json
mc admin user add local "$S3_ACCESS_KEY" "$S3_SECRET_KEY"
mc admin policy attach local lakehouse-rw --user "$S3_ACCESS_KEY" 2>/dev/null \
  || echo "policy lakehouse-rw already attached to ${S3_ACCESS_KEY}"

echo "Buckets:"
mc ls local
echo "MinIO bootstrap done."
