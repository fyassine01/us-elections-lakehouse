"""Batch layer, Gold: Silver history + Census -> Gold business tables (test T10).

    docker compose run --rm spark python jobs/gold_batch.py

Outputs (Delta, full recompute = overwrite; Delta keeps the old versions)
  s3a://gold/county_features   vintage x county   population, income, education, bands
  s3a://gold/state_history     year x state       votes, margin, winner, swing, flipped
  s3a://gold/county_history    year x county      same definitions at county grain
  s3a://gold/election_cube     ROLLUP(region, state) x CUBE(size, income) per year

Every transformation is a Spark SQL file in spark/sql/gold/. This job only
registers the input views, runs the SQL, writes the result and checks it.
"""
import datetime as dt
import json
import pathlib
import sys

from pyspark.sql import functions as F

from lakehouse.dq import update_freshness
from lakehouse.gold import register_gold, register_reference, register_silver, write_gold
from lakehouse.session import create_spark
from lakehouse.sql import run_sql

REPORTS = pathlib.Path("/reports/gold")

# (table, sql file, partition columns) in dependency order: the cube needs county_features.
STEPS = [
    ("county_features", "gold/county_features", ["vintage"]),
    ("state_history", "gold/state_history", None),
    ("county_history", "gold/county_history", ["election_year"]),
    ("election_cube", "gold/election_cube", ["election_year"]),
]


def main() -> int:
    run_id = f"gold_batch-{dt.datetime.utcnow():%Y%m%dT%H%M%S}"
    spark = create_spark("gold-batch")
    missing = register_silver(spark, ["silver_history_county", "silver_history_noncounty",
                                      "silver_census_county"])
    if missing:
        print(f"[gold] missing Silver tables {missing}: run 'make silver-batch' first (chunk 5).")
        return 1
    register_reference(spark)

    counts = {}
    for table, sql_name, partitions in STEPS:
        df = run_sql(spark, sql_name)
        path = write_gold(df, table, partitions)
        register_gold(spark, [table])                       # later steps read it back from Delta
        counts[table] = spark.table(f"gold_{table}").count()
        update_freshness(f"gold.{table}", counts[table])
        print(f"[gold] {table:16s} {counts[table]:>8,} rows -> {path}", flush=True)

    # ---- readable control: national totals per election, two independent ways
    national = (spark.table("gold_state_history").groupBy("election_year")
                     .agg(F.count("*").alias("states"),
                          F.sum("total_votes").alias("state_sum"),
                          F.sum("votes_outside_counties").alias("outside_counties"),
                          F.sum(F.col("flipped").cast("int")).alias("states_flipped")))
    cube_total = (spark.table("gold_election_cube").filter(F.col("cube_level") == "year")
                       .select("election_year", F.col("total_votes").alias("cube_total")))
    control = national.join(cube_total, "election_year").orderBy("election_year")
    control.show(truncate=False)
    bad = control.filter(F.col("state_sum") != F.col("cube_total")).count()

    REPORTS.mkdir(parents=True, exist_ok=True)
    report = {"run_id": run_id, "row_counts": counts,
              "national": [r.asDict() for r in control.collect()],
              "state_sum_equals_cube_total": bad == 0}
    (REPORTS / f"{run_id}.json").write_text(json.dumps(report, indent=2, default=str) + "\n", encoding="utf-8")
    print(f"[gold] report: reports/gold/{run_id}.json")
    spark.stop()
    if bad:
        print("[gold] ERROR: the cube grand total differs from the sum of the states")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
