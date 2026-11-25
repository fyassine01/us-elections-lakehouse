"""Batch layer: Bronze medsl_history -> Silver history tables (full recompute, idempotent).

Outputs
  s3a://silver/history_county        year x county: dem / rep / other / total votes
  s3a://silver/history_noncounty     year x non-county unit (statewide write-ins,
                                     overseas, city units): needed for exact STATE totals
  s3a://silver/_quarantine/medsl_history   rejected raw rows + dq_failed_rules

Order of operations (each step justified by the chunk-2 profiling report):
  1. take ONE source file, its latest ingest_date (never mix two releases)
  2. type the text columns; zero-pad and remap FIPS
  3. drop exact duplicate rows (counted)
  4. keep the studied years (others are out of scope, not errors)
  5. apply the hard rules -> quarantine
  6. mode rule (TOTAL if present, else sum of modes) and party grouping
  7. aggregate per unit and recompute the total from candidate votes

The batch layer RECOMPUTES Silver from Bronze each time (overwrite): this is
the Lambda principle, and Delta time travel keeps the previous versions.

    docker compose run --rm spark python jobs/silver_history.py [--source-file countypres_2000-2024.csv]
"""
import argparse
import datetime as dt
import sys

from pyspark.sql import functions as F

from lakehouse import transforms as T
from lakehouse.config import BRONZE, SILVER, quarantine_path, table_path
from lakehouse.dq import record_dq, update_freshness
from lakehouse.quality import add_quarantine_metadata, rule_failure_counts, split_valid, with_rule_results
from lakehouse.session import create_spark

RAW_COLUMNS = ["year", "state", "state_po", "county_name", "county_fips", "office",
               "candidate", "party", "candidatevotes", "totalvotes", "version", "mode"]


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source-file", default=None,
                        help="Bronze _source_file to use (default: newest non-synthetic file)")
    args = parser.parse_args()
    run_id = f"silver_history-{dt.datetime.now(dt.timezone.utc):%Y%m%dT%H%M%S}"
    spark = create_spark("silver-history")

    bronze = spark.read.format("delta").load(table_path(BRONZE, "medsl_history"))
    if args.source_file:
        source_file = args.source_file
    else:
        files = [r["_source_file"] for r in bronze.select("_source_file").distinct().collect()]
        real = sorted(f for f in files if "synthetic" not in f)
        source_file = (real or sorted(files))[-1]
    latest = (bronze.filter(F.col("_source_file") == source_file)
                    .agg(F.max("_ingest_date")).first()[0])
    raw = bronze.filter((F.col("_source_file") == source_file) & (F.col("_ingest_date") == latest))
    print(f"[silver] source {source_file}, ingest_date {latest}")

    rows_in = raw.count()
    deduped = raw.dropDuplicates(RAW_COLUMNS)
    duplicates = rows_in - deduped.count()

    typed = T.medsl_in_scope(T.medsl_typed(deduped))
    out_of_scope = deduped.count() - typed.count()
    checked = with_rule_results(typed, T.medsl_rules()).cache()
    valid, rejected = split_valid(checked)

    county = T.history_county(valid)
    noncounty = T.history_noncounty(valid)
    lineage = [F.lit(source_file).alias("_source_file"), F.lit(latest).alias("_ingest_date"),
               F.current_timestamp().alias("_silver_ts")]
    source_label = valid.select("_source").distinct().first()
    source_value = source_label["_source"] if source_label else "medsl"

    (county.select("*", F.lit(source_value).alias("_source"), *lineage)
           .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
           .partitionBy("election_year").save(table_path(SILVER, "history_county")))
    (noncounty.select("*", F.lit(source_value).alias("_source"), *lineage)
              .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
              .save(table_path(SILVER, "history_noncounty")))
    (add_quarantine_metadata(rejected, "medsl_history", run_id)
        .select(*RAW_COLUMNS, "dq_failed_rules", "_source_file", "_ingest_date",
                "_dq_dataset", "_dq_run_id", "_quarantined_ts")
        .write.format("delta").mode("append").save(quarantine_path("medsl_history")))

    n_valid, n_rejected = valid.count(), rejected.count()
    failures = rule_failure_counts(rejected)
    county_rows = spark.read.format("delta").load(table_path(SILVER, "history_county"))
    per_year = {r["election_year"]: r["n"] for r in
                county_rows.groupBy("election_year").agg(F.count("*").alias("n")).collect()}
    modes = {r["mode_used"]: r["n"] for r in
             county_rows.groupBy("mode_used").agg(F.count("*").alias("n")).collect()}
    record_dq(spark, run_id=run_id, dataset="medsl_history", layer="silver",
              rows_in=rows_in, rows_valid=n_valid, rows_quarantined=n_rejected,
              duplicates_removed=duplicates, rule_failures=failures,
              extra={"source_file": source_file, "ingest_date": str(latest),
                     "rows_out_of_scope_years": out_of_scope,
                     "county_rows_per_year": per_year, "county_rows_by_mode_rule": modes,
                     "noncounty_units": noncounty.count()})
    update_freshness("silver.history_county", county_rows.count())

    # Small, readable summary for the console / report (compare with official totals).
    (county_rows.groupBy("election_year")
        .agg(F.count("*").alias("counties"), F.sum("total_votes").alias("votes_in_counties"))
        .join(spark.read.format("delta").load(table_path(SILVER, "history_noncounty"))
                   .groupBy("election_year").agg(F.sum("total_votes").alias("votes_outside_counties")),
              "election_year", "left")
        .withColumn("national_total", F.col("votes_in_counties") + F.coalesce("votes_outside_counties", F.lit(0)))
        .orderBy("election_year").show(truncate=False))
    checked.unpersist()
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
