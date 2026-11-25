"""Batch layer: Census ACS landing JSON (copied by NiFi) -> Bronze Delta table census_acs.

  input : s3a://bronze/landing/census/ingest_date=<latest>/acs5_<vintage>_county.json
  output: s3a://bronze/census_acs  (append-only, partitioned by _ingest_date)

Each file is the raw API answer: a JSON array of arrays whose first row is the
header. One Bronze row = one county of one vintage, every value kept as TEXT.

    docker compose run --rm spark python jobs/bronze_census.py [--ingest-date 2026-11-25] [--include-synthetic]
"""
import argparse
import re
import sys

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from lakehouse.config import BRONZE, landing_path, table_path
from lakehouse.session import create_spark
from lakehouse.storage import latest_partition, list_children

REQUIRED = ["NAME", "B01003_001E", "B19013_001E", "B15003_001E", "B15003_022E",
            "B15003_023E", "B15003_024E", "B15003_025E", "state", "county"]
FILE_RE = re.compile(r"^acs5_(\d{4})_county(_synthetic)?\.json$")
TARGET = table_path(BRONZE, "census_acs")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--ingest-date", default=None)
    parser.add_argument("--include-synthetic", action="store_true")
    args = parser.parse_args()

    spark = create_spark("bronze-census-acs")
    base = landing_path("census")
    ingest_date = args.ingest_date or latest_partition(spark, base)
    if not ingest_date:
        print(f"No landing partition under {base}: run the NiFi CENSUS_API flow (chunk 3).")
        return 1
    folder = f"{base}/ingest_date={ingest_date}"
    files = [f for f in list_children(spark, folder, dirs=False)
             if FILE_RE.match(f) and (args.include_synthetic or "synthetic" not in f)]

    if DeltaTable.isDeltaTable(spark, TARGET):
        loaded = {r["_source_file"] for r in spark.read.format("delta").load(TARGET)
                  .filter(F.col("_ingest_date") == F.lit(ingest_date).cast("date"))
                  .select("_source_file").distinct().collect()}
        files = [f for f in files if f not in loaded]
    if not files:
        print(f"Nothing new to load in {folder}.")
        return 0

    for name in files:
        vintage = FILE_RE.match(name).group(1)
        # Pass wholetext=True to .text() directly: .option("wholetext", True).text(p)
        # gets clobbered by .text()'s default wholetext=False in PySpark 3.5.
        raw = spark.read.text(f"{folder}/{name}", wholetext=True)
        rows = raw.select(F.posexplode(F.from_json("value", "array<array<string>>")).alias("pos", "r"))
        header_row = rows.filter("pos = 0").first()
        if header_row is None:
            raise SystemExit(f"{name}: not a JSON array of arrays (was the API answer an error page?)")
        header = list(header_row["r"])
        missing = [c for c in REQUIRED if c not in header]
        if missing:
            raise SystemExit(f"{name}: missing ACS columns {missing}")
        source = (F.col("r")[header.index("_source")] if "_source" in header else F.lit("census_acs5"))
        out = rows.filter("pos > 0").select(
            F.lit(vintage).alias("vintage"),
            *[F.col("r")[header.index(c)].alias(c) for c in REQUIRED],
            source.alias("_source"),
            F.lit(name).alias("_source_file"),
            F.lit(ingest_date).cast("date").alias("_ingest_date"),
            F.current_timestamp().alias("_ingestion_ts"),
        )
        first_load = not DeltaTable.isDeltaTable(spark, TARGET)
        out.write.format("delta").mode("append").partitionBy("_ingest_date").save(TARGET)
        if first_load:
            spark.sql(f"ALTER TABLE delta.`{TARGET}` SET TBLPROPERTIES ('delta.appendOnly' = 'true')")
        print(f"[bronze] {name} -> {TARGET}: {out.count():,} counties (vintage {vintage})")

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
