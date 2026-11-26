"""First task of the batch DAG: are the source files where the batch jobs expect them?

    docker compose run --rm spark python jobs/check_sources.py

Lists s3a://bronze/landing/<source>/ingest_date=YYYY-MM-DD/ (written by the
NiFi BATCH_FILES and CENSUS_API flows, chunk 3) with boto3 only: no JVM, so
it answers in a second. Exit code 1 if a source has no landing file.
"""
import os
import re
import sys

import boto3
from botocore.config import Config

SOURCES = {"medsl": r"countypres_.*\.csv$", "census": r"acs5_\d{4}_county\.json$"}
BUCKET = "bronze"


def main() -> int:
    s3 = boto3.client("s3", endpoint_url=os.getenv("S3_ENDPOINT", "http://minio:9000"),
                      aws_access_key_id=os.getenv("S3_ACCESS_KEY"),
                      aws_secret_access_key=os.getenv("S3_SECRET_KEY"),
                      region_name="us-east-1",
                      config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 3}))
    ok = True
    for source, pattern in SOURCES.items():
        prefix = f"landing/{source}/"
        files = []
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
            files += [o for o in page.get("Contents", []) if re.search(pattern, o["Key"])]
        dates = sorted({m.group(1) for o in files if (m := re.search(r"ingest_date=([\d-]+)/", o["Key"]))})
        if not files:
            ok = False
            print(f"[sources] MISSING {source}: no file matching {pattern} under s3://{BUCKET}/{prefix} "
                  "(run the NiFi flows of chunk 3)")
            continue
        latest = [o for o in files if f"ingest_date={dates[-1]}/" in o["Key"]] if dates else files
        size = sum(o["Size"] for o in latest)
        print(f"[sources] {source}: {len(latest)} file(s), {size / 1e6:.1f} MB in the latest "
              f"ingest_date={dates[-1] if dates else '?'} ({len(dates)} ingest date(s) in total)")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
