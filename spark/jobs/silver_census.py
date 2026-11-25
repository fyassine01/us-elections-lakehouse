"""Batch layer: Bronze census_acs -> Silver census_county (full recompute, idempotent).

Output: s3a://silver/census_county   vintage x county, typed socio-economic indicators
        s3a://silver/_quarantine/census_acs

Rules (from the chunk-2 profiling report):
  - latest ingest_date per vintage (the NiFi API flow and the script fallback
    may both have delivered the same vintage)
  - Census annotation codes (-666666666, ...) -> NULL, never kept as numbers
  - Puerto Rico / island areas: out of scope (no presidential vote), not errors
  - FIPS harmonised with MEDSL (Oglala Lakota, Bedford), duplicates after remap removed
  - bachelor_rate = (bachelor + master + professional + doctorate) / population 25+

    docker compose run --rm spark python jobs/silver_census.py
"""
import datetime as dt
import sys

from pyspark.sql import Window
from pyspark.sql import functions as F

from lakehouse import transforms as T
from lakehouse.config import BRONZE, SILVER, quarantine_path, table_path
from lakehouse.dq import record_dq, update_freshness
from lakehouse.quality import add_quarantine_metadata, rule_failure_counts, split_valid, with_rule_results
from lakehouse.session import create_spark

OUTPUT_COLUMNS = ["vintage", "county_fips", "state_po", "county_name", "population", "median_income",
                  "pop_25plus", "bachelor_plus", "bachelor_rate", "fips_remapped", "county_fips_raw",
                  "_source", "_source_file", "_ingest_date"]


def main() -> int:
    run_id = f"silver_census-{dt.datetime.now(dt.timezone.utc):%Y%m%dT%H%M%S}"
    spark = create_spark("silver-census")
    bronze = spark.read.format("delta").load(table_path(BRONZE, "census_acs"))

    # Latest delivery per vintage; real data preferred over synthetic.
    pick = Window.partitionBy("vintage").orderBy(
        F.col("_source").contains("synthetic").asc(), F.desc("_ingest_date"), F.desc("_ingestion_ts"))
    chosen = (bronze.select("vintage", "_source", "_source_file", "_ingest_date", "_ingestion_ts").distinct()
                    .withColumn("_rk", F.row_number().over(pick)).filter("_rk = 1")
                    .select("vintage", "_source_file", "_ingest_date"))
    raw = bronze.join(chosen, ["vintage", "_source_file", "_ingest_date"], "inner")
    rows_in = raw.count()

    typed = T.census_typed(raw)
    in_scope = T.census_in_scope(typed)
    out_of_scope = typed.count() - in_scope.count()
    checked = with_rule_results(in_scope, T.census_rules()).cache()
    valid, rejected = split_valid(checked)
    before = valid.count()
    final = T.census_dedup_after_remap(valid)
    merged_units = before - final.count()

    (final.select(*OUTPUT_COLUMNS, F.current_timestamp().alias("_silver_ts"))
          .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
          .partitionBy("vintage").save(table_path(SILVER, "census_county")))
    (add_quarantine_metadata(rejected, "census_acs", run_id)
        .select("vintage", "NAME", "state", "county", "county_fips", "population",
                "dq_failed_rules", "_source_file", "_ingest_date", "_dq_dataset", "_dq_run_id", "_quarantined_ts")
        .write.format("delta").mode("append").save(quarantine_path("census_acs")))

    silver = spark.read.format("delta").load(table_path(SILVER, "census_county"))
    per_vintage = {r["vintage"]: r["n"] for r in silver.groupBy("vintage").agg(F.count("*").alias("n")).collect()}
    nulls = silver.select(*[F.sum(F.col(c).isNull().cast("int")).alias(c)
                            for c in ("median_income", "bachelor_rate", "population")]).first().asDict()
    record_dq(spark, run_id=run_id, dataset="census_acs", layer="silver",
              rows_in=rows_in, rows_valid=final.count(), rows_quarantined=rejected.count(),
              duplicates_removed=merged_units, rule_failures=rule_failure_counts(rejected),
              extra={"rows_out_of_scope": out_of_scope, "rows_per_vintage": per_vintage,
                     "null_after_sentinel_cleaning": nulls})
    update_freshness("silver.census_county", silver.count())

    silver.groupBy("vintage").agg(
        F.count("*").alias("counties"),
        F.round(F.expr("percentile_approx(median_income, 0.5)"), 0).alias("median_of_median_income"),
        F.round(F.avg("bachelor_rate"), 4).alias("avg_bachelor_rate"),
    ).orderBy("vintage").show()
    checked.unpersist()
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
