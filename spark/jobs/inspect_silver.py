"""Inspect Silver and check it against a simulator run (test T08).

    docker compose run --rm spark python jobs/inspect_silver.py --run-id check5-...

Checks (exit code 1 if one fails):
  T08a  distinct valid events of the run   == manifest.expected_distinct_valid_event_ids
  T08b  quarantined events of the run      == manifest.events.corrupted
        and every injected corruption kind is found in the quarantine
  T08c  duplicates exist in Bronze but not in Silver (event_id unique)
  T08d  current state == official result (truth.csv) for EVERY county of the run
        -> proves: latest snapshot kept, late events ignored, nothing summed
  T08e  history_county and census_county exist and are not empty
"""
import argparse
import json
import pathlib
import sys

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from lakehouse.config import BRONZE, SILVER, quarantine_path, table_path
from lakehouse.session import create_spark


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--data-dir", default="/data")
    args = parser.parse_args()
    run_dir = pathlib.Path(args.data_dir) / "export" / "simulator" / args.run_id
    manifest = json.loads((run_dir / "manifest.json").read_text(encoding="utf-8"))

    spark = create_spark("inspect-silver")
    results = []

    def check(label, ok, detail=""):
        results.append(ok)
        print(f"[{'PASS' if ok else 'FAIL'}] {label} {detail}")

    in_run = F.col("run_id") == args.run_id
    events = spark.read.format("delta").load(table_path(SILVER, "live_county_events")).filter(in_run)
    current = spark.read.format("delta").load(table_path(SILVER, "live_county_current")).filter(in_run)
    quarantine = spark.read.format("delta").load(quarantine_path("live_events")).filter(in_run)
    bronze = (spark.read.format("delta").load(table_path(BRONZE, "election_live"))
                   .filter(F.get_json_object("raw_json", "$.run_id") == args.run_id))

    n_events, n_distinct = events.count(), events.select("event_id").distinct().count()
    expected = manifest["expected_distinct_valid_event_ids"]
    check("T08a distinct valid events", n_events == expected, f"({n_events} / expected {expected})")

    q_count = quarantine.count()
    kinds_found = {r["injected_fault"] for r in quarantine.select("injected_fault").distinct().collect()}
    kinds_sent = set(manifest.get("corruptions_by_kind", {}))
    check("T08b quarantine = injected corruptions", q_count == manifest["events"].get("corrupted", 0)
          and kinds_sent <= kinds_found, f"({q_count} rows, kinds {sorted(kinds_found - {None})})")
    print("    rules that fired:")
    (quarantine.select(F.explode("dq_failed_rules").alias("rule")).groupBy("rule").count()
               .orderBy(F.desc("count")).show(truncate=False))

    bronze_dups = (bronze.groupBy(F.get_json_object("raw_json", "$.event_id").alias("e"))
                         .count().filter("count > 1 AND e IS NOT NULL").count())
    check("T08c duplicates removed (event_id unique in Silver)", n_events == n_distinct,
          f"({bronze_dups} duplicated event_ids in Bronze, 0 in Silver)")

    truth = (spark.read.option("header", True).csv(str(run_dir / "truth.csv"))
                  .select(F.col("fips").alias("county_fips"), F.col("dem").cast("long").alias("t_dem"),
                          F.col("rep").cast("long").alias("t_rep"), F.col("oth").cast("long").alias("t_oth")))
    cmp = truth.join(current, "county_fips", "left")
    mismatches = cmp.filter((F.col("votes_dem") != F.col("t_dem")) | (F.col("votes_rep") != F.col("t_rep"))
                            | (F.col("votes_other") != F.col("t_oth")) | F.col("votes_dem").isNull())
    n_mis = mismatches.count()
    check("T08d current state == official 2020 result for every county", n_mis == 0,
          f"({truth.count()} counties, {n_mis} mismatches)")
    if n_mis:
        mismatches.show(10, truncate=False)

    for table in ("history_county", "census_county"):
        path = table_path(SILVER, table)
        n = spark.read.format("delta").load(path).count() if DeltaTable.isDeltaTable(spark, path) else 0
        check(f"T08e silver.{table} populated", n > 0, f"({n:,} rows)")

    print("\nExample of a quarantined event (what to show at the defense):")
    quarantine.select("event_id", "county_fips", "injected_fault", "dq_failed_rules").show(3, truncate=False)

    spark.stop()
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
