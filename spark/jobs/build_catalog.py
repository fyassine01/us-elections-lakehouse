"""Build the data catalogue and the lineage documents from catalog.yml + the REAL tables (chunk 12).

    docker compose run --rm -v "$(pwd)/docs:/docs" spark python jobs/build_catalog.py           # make catalog
    docker compose run --rm -v "$(pwd)/docs:/docs" spark python jobs/build_catalog.py --check   # T18 gate

What it does
  1. loads docs/catalog.yml and validates it (required fields, unique names,
     known owners/sensitivity, inputs that exist, no cycle in the lineage)
  2. reads the facts of every catalogued table:
       Delta      -> schema, rows, version, last write + operation, files, size,
                     partition columns, delta.appendOnly (DESCRIBE DETAIL + history)
       PostgreSQL -> columns and types (information_schema), rows, last success
                     (dw.pipeline_freshness), in a READ-ONLY session
  3. discovers what really exists: every `_delta_log/` in the bronze, silver
     and gold buckets (boto3 listing) and every table/view of schema dw
  4. writes docs/data_catalog.md, docs/lineage.md and
     reports/governance/catalog_check.json

`--check` fails (exit 1) when a table exists that the catalogue does not
document, or when catalog.yml is invalid; `--strict` also fails when a
documented table is missing (use it after a full end-to-end run).
"""
from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import json
import os
import pathlib
import sys

import boto3
import psycopg2
from botocore.config import Config
from delta.tables import DeltaTable
from psycopg2 import sql

from lakehouse import catalog
from lakehouse.config import LAYERS, SETTINGS
from lakehouse.gold import is_delta
from lakehouse.session import create_spark

REPORT = pathlib.Path("/reports/governance/catalog_check.json")
IGNORED_PREFIXES = ("_checkpoints", "_smoke_test")      # stream state and the chunk-1 smoke table


# ------------------------------------------------------------------ Delta
def delta_facts(spark, path: str, count_rows: bool) -> dict:
    if not is_delta(spark, path):
        return {"status": "MISSING"}
    history = DeltaTable.forPath(spark, path).history(1).first()
    detail = spark.sql(f"DESCRIBE DETAIL delta.`{path}`").first()
    df = spark.read.format("delta").load(path)
    props = detail["properties"] or {}
    return {
        "status": "present",
        "columns": [(f.name, f.dataType.simpleString(), f.nullable) for f in df.schema.fields],
        "rows": df.count() if count_rows else None,
        "version": int(history["version"]),
        "last_write": str(history["timestamp"])[:19] + " UTC",
        "operation": history["operation"],
        "files": int(detail["numFiles"]),
        "bytes": int(detail["sizeInBytes"]),
        "partitions": list(detail["partitionColumns"] or []),
        "append_only": props.get("delta.appendOnly"),
    }


def discover_delta() -> set[str]:
    """s3a paths of every Delta table in the medallion buckets (a table = a prefix holding _delta_log/)."""
    s3 = boto3.client("s3", endpoint_url=SETTINGS.s3_endpoint, region_name="us-east-1",
                      aws_access_key_id=SETTINGS.s3_access_key, aws_secret_access_key=SETTINGS.s3_secret_key,
                      config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 3}))
    found: set[str] = set()
    for bucket in LAYERS:
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                if "/_delta_log/" not in key:
                    continue
                prefix = key.split("/_delta_log/", 1)[0]
                if not prefix.startswith(IGNORED_PREFIXES) and "/_checkpoints/" not in f"/{prefix}/":
                    found.add(f"s3a://{bucket}/{prefix}")
    return found


# ------------------------------------------------------------------ PostgreSQL
def pg_connect():
    s = SETTINGS
    return psycopg2.connect(host=s.pg_host, port=s.pg_port, dbname=s.pg_db, user=s.pg_user,
                            password=s.pg_password, connect_timeout=10, application_name="build_catalog",
                            options="-c default_transaction_read_only=on -c statement_timeout=60000")


def warehouse_facts(count_rows: bool) -> tuple[dict[str, dict], set[str]]:
    """({'dw.x': facts}, every table/view that exists in schema dw)."""
    facts: dict[str, dict] = {}
    with contextlib.closing(pg_connect()) as conn, conn.cursor() as cur:
        cur.execute("""SELECT table_name, table_type FROM information_schema.tables
                       WHERE table_schema = 'dw' ORDER BY table_name""")
        existing = {f"dw.{name}": kind for name, kind in cur.fetchall()}
        cur.execute("""SELECT table_name, column_name, data_type, is_nullable = 'YES'
                       FROM information_schema.columns WHERE table_schema = 'dw'
                       ORDER BY table_name, ordinal_position""")
        for table, column, dtype, nullable in cur.fetchall():
            facts.setdefault(f"dw.{table}", {"columns": []})["columns"].append((column, dtype, nullable))
        cur.execute("""SELECT dataset, to_char(last_success_ts AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
                       FROM dw.pipeline_freshness""")
        freshness = {name: f"{ts} UTC" for name, ts in cur.fetchall()}
        for obj, kind in existing.items():
            f = facts.setdefault(obj, {"columns": []})
            f["status"] = "present" if kind == "BASE TABLE" else "present (view)"
            if count_rows and kind == "BASE TABLE":
                cur.execute(sql.SQL("SELECT count(*) FROM dw.{}").format(sql.Identifier(obj.split(".", 1)[1])))
                f["rows"] = int(cur.fetchone()[0])
            if obj in freshness:
                f["last_write"] = freshness[obj]
    return facts, set(existing)


def give_back(*paths: pathlib.Path) -> None:
    """The container runs as root: hand the generated docs back to the host user (Linux bind mounts)."""
    uid, gid = os.getenv("HOST_UID"), os.getenv("HOST_GID")
    if hasattr(os, "geteuid") and os.geteuid() == 0 and uid and gid:
        for path in paths:
            with contextlib.suppress(OSError, ValueError):
                os.chown(path, int(uid), int(gid))


# ------------------------------------------------------------------ main
def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--catalog", default="/docs/catalog.yml")
    p.add_argument("--out", default="/docs", help="where data_catalog.md and lineage.md are written")
    p.add_argument("--check", action="store_true", help="exit 1 if a real table is not documented")
    p.add_argument("--strict", action="store_true", help="with --check: also fail on documented but missing tables")
    p.add_argument("--no-counts", action="store_true", help="skip row counts (faster)")
    args = p.parse_args()

    doc = catalog.load(args.catalog)
    errors = catalog.validate(doc)
    now = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M UTC")

    spark = create_spark("build_catalog")
    facts: dict[str, dict] = {}
    for ds in doc["datasets"]:
        if ds["kind"] == "delta":
            facts[ds["name"]] = delta_facts(spark, ds["path"], not args.no_counts)
    spark.stop()

    dw_facts, dw_existing = warehouse_facts(not args.no_counts)
    for obj, name in catalog.warehouse_objects(doc).items():
        facts[name] = dw_facts.get(obj, {"status": "MISSING"})

    documented_delta = catalog.delta_paths(doc)
    real_delta = discover_delta()
    undocumented = sorted(real_delta - set(documented_delta)) + sorted(dw_existing - set(catalog.warehouse_objects(doc)))
    missing = sorted(name for name, f in facts.items() if f.get("status") == "MISSING")
    # raw data must stay immutable: every Bronze Delta table keeps delta.appendOnly=true
    for ds in doc["datasets"]:
        f = facts.get(ds["name"], {})
        if ds["kind"] == "delta" and ds["layer"] == "bronze" and f.get("status") == "present" \
                and str(f.get("append_only")).lower() != "true":
            errors.append(f"{ds['name']}: delta.appendOnly is not true (raw data must be immutable)")

    out = pathlib.Path(args.out)
    (out / "data_catalog.md").write_text(catalog.render_catalog(doc, facts, now), encoding="utf-8")
    (out / "lineage.md").write_text(catalog.render_lineage(doc, now), encoding="utf-8")
    give_back(out / "data_catalog.md", out / "lineage.md")

    ok = not errors and not undocumented and (not args.strict or not missing)
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    REPORT.write_text(json.dumps({
        "generated_at": now, "datasets": len(doc["datasets"]), "catalog_errors": errors,
        "undocumented": undocumented, "missing": missing, "strict": args.strict, "ok": ok,
    }, indent=2), encoding="utf-8")

    print(f"\n{len(doc['datasets'])} datasets documented; {len(real_delta)} Delta tables and "
          f"{len(dw_existing)} dw objects found")
    print(f"written: {out / 'data_catalog.md'}, {out / 'lineage.md'}, {REPORT}")
    for e in errors:
        print(f"[ERROR] {e}")
    for path in undocumented:
        print(f"[UNDOCUMENTED] {path}: add it to docs/catalog.yml")
    for name in missing:
        print(f"[{'MISSING' if args.strict else 'not built yet'}] {name}")
    if args.check:
        print("T18 catalogue check: " + ("PASS" if ok else "FAIL"))
        return 0 if ok else 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
