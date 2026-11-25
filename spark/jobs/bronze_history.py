"""Batch layer: MEDSL landing CSV (copied by NiFi) -> Bronze Delta table medsl_history.

  input : s3a://bronze/landing/medsl/ingest_date=<latest>/countypres_*.csv
  output: s3a://bronze/medsl_history  (append-only, partitioned by _ingest_date)

Bronze keeps every row and every column AS TEXT, exactly as in the file,
plus lineage columns (_source_file, _ingest_date, _ingestion_ts, _source).
Re-running the job for an ingest_date already loaded does nothing (idempotent).

    docker compose run --rm spark python jobs/bronze_history.py [--ingest-date 2026-11-25] [--include-synthetic]
"""
import argparse
import sys

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from lakehouse.config import BRONZE, landing_path, table_path
from lakehouse.session import create_spark
from lakehouse.storage import latest_partition, list_children

EXPECTED_COLUMNS = ["year", "state", "state_po", "county_name", "county_fips", "office",
                    "candidate", "party", "candidatevotes", "totalvotes", "version", "mode"]
TARGET = table_path(BRONZE, "medsl_history")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--ingest-date", default=None, help="default: latest landing partition")
    parser.add_argument("--include-synthetic", action="store_true")
    args = parser.parse_args()

    spark = create_spark("bronze-medsl-history")
    base = landing_path("medsl")
    ingest_date = args.ingest_date or latest_partition(spark, base)
    if not ingest_date:
        print(f"No landing partition under {base}: run the NiFi BATCH_FILES flow (chunk 3).")
        return 1
    folder = f"{base}/ingest_date={ingest_date}"
    files = [f for f in list_children(spark, folder, dirs=False)
             if f.startswith("countypres_") and f.endswith(".csv")
             and (args.include_synthetic or "synthetic" not in f)]
    if not files:
        print(f"No countypres_*.csv in {folder}")
        return 1

    if DeltaTable.isDeltaTable(spark, TARGET):
        loaded = {(r["_source_file"]) for r in
                  spark.read.format("delta").load(TARGET)
                       .filter(F.col("_ingest_date") == F.lit(ingest_date).cast("date"))
                       .select("_source_file").distinct().collect()}
        files = [f for f in files if f not in loaded]
        if not files:
            print(f"Already loaded for ingest_date={ingest_date}: nothing to do.")
            return 0

    for name in files:
        # No inferSchema: every column stays a string, exactly as received.
        df = spark.read.option("header", True).option("encoding", "UTF-8").csv(f"{folder}/{name}")
        missing = [c for c in EXPECTED_COLUMNS if c not in df.columns]
        if missing:
            raise SystemExit(f"{name}: schema changed, missing columns {missing}. "
                             "Update EXPECTED_COLUMNS and the data dictionary first.")
        source = F.col("_source") if "_source" in df.columns else F.lit("medsl")
        out = df.select(
            *[F.col(c) for c in EXPECTED_COLUMNS],
            source.alias("_source"),
            F.lit(name).alias("_source_file"),
            F.lit(ingest_date).cast("date").alias("_ingest_date"),
            F.current_timestamp().alias("_ingestion_ts"),
        )
        first_load = not DeltaTable.isDeltaTable(spark, TARGET)
        out.write.format("delta").mode("append").partitionBy("_ingest_date").save(TARGET)
        if first_load:  # Bronze is immutable: forbid UPDATE / DELETE from now on
            spark.sql(f"ALTER TABLE delta.`{TARGET}` SET TBLPROPERTIES ('delta.appendOnly' = 'true')")
        print(f"[bronze] {name} ({ingest_date}) -> {TARGET}: {out.count():,} rows")

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
