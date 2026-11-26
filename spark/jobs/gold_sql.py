"""Spark SQL on the lakehouse: run the analytics queries of spark/sql/analytics/.

    docker compose run --rm spark python jobs/gold_sql.py --list
    docker compose run --rm spark python jobs/gold_sql.py                         # all queries
    docker compose run --rm spark python jobs/gold_sql.py --query 03_cube_region_by_income
    docker compose run --rm spark python jobs/gold_sql.py --sql "SELECT * FROM gold_state_history LIMIT 5"

Every Silver and Gold table is available as a view (silver_history_county,
gold_state_history, gold_election_cube, ...). Queries that use :run_id get the
latest simulation run unless --run-id is given.
"""
import argparse
import sys

from lakehouse.gold import (SILVER_VIEWS, check_run_id, latest_live_run, register_gold,
                            register_reference, register_silver)
from lakehouse.session import create_spark
from lakehouse.sql import list_queries, load_sql, markers, run_sql

GOLD_TABLES = ["state_history", "county_history", "county_features", "election_cube", "state_live",
               "county_live_final", "reconciliation_county", "reconciliation_state"]


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--list", action="store_true", help="list the queries and views")
    parser.add_argument("--query", nargs="*", default=None, help="query names (default: all)")
    parser.add_argument("--sql", default=None, help="ad-hoc Spark SQL text")
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--rows", type=int, default=30)
    args = parser.parse_args()

    queries = list_queries("analytics")
    if args.list:
        print("queries:", *queries, sep="\n  ")
        print("views:", *SILVER_VIEWS, *[f"gold_{t}" for t in GOLD_TABLES], "ref_state", sep="\n  ")
        return 0

    spark = create_spark("gold-sql")
    missing = register_silver(spark, list(SILVER_VIEWS)) + register_gold(spark, GOLD_TABLES)
    register_reference(spark)
    if missing:
        print(f"[sql] not available yet (skipped by the queries that need them): {missing}")
    run_id = args.run_id or latest_live_run(spark)

    if args.sql:
        spark.sql(args.sql).show(args.rows, truncate=False)
        spark.stop()
        return 0

    failed = 0
    for name in args.query or queries:
        text = load_sql(f"analytics/{name}")
        print(f"\n===== {name} =====\n{text}\n")
        if "run_id" in markers(text) and not run_id:
            print("(skipped: no simulation run yet)")
            continue
        try:
            df = run_sql(spark, f"analytics/{name}", run_id=check_run_id(run_id) if run_id else None)
            if "operationMetrics" in df.columns:          # DESCRIBE HISTORY: keep it readable
                df = df.select("version", "timestamp", "operation", "operationMetrics")
            df.show(args.rows, truncate=False)
        except Exception as exc:  # noqa: BLE001 - show the error, run the other queries
            failed += 1
            print(f"ERROR: {str(exc).splitlines()[0]}")
    spark.stop()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
