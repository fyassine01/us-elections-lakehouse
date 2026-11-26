"""Acceptance checks of the Gold layer (T10) and of the Lambda reconciliation (T11).

    docker compose run --rm spark python jobs/inspect_gold.py                 # T10 + latest run
    docker compose run --rm spark python jobs/inspect_gold.py --run-id swing2020 --strict

--strict (used by check_chunk7.sh on a finished short run): every county must
MATCH to the vote, except zero-vote units the simulator does not replay.
Exit code 1 if any check fails.
"""
import argparse
import pathlib
import sys

from pyspark.sql import Window
from pyspark.sql import functions as F

from lakehouse.gold import check_run_id, latest_live_run, register_gold, register_silver
from lakehouse.session import create_spark
from lakehouse.sql import run_sql

results: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    results.append((name, bool(ok), detail))
    print(f"[{'PASS' if ok else 'FAIL'}] {name}  {detail}", flush=True)


def t10(spark) -> None:
    sh = spark.table("gold_state_history")
    real = spark.table("silver_history_county").filter(F.col("_source") != "synthetic").limit(1).count() > 0

    dup = sh.groupBy("election_year", "state_po").count().filter("count > 1").count()
    per_year = {r["election_year"]: r["n"] for r in sh.groupBy("election_year").agg(F.count("*").alias("n")).collect()}
    ok = dup == 0 and (all(n == 51 for n in per_year.values()) if real else len(per_year) > 0)
    check("T10a state_history: one row per state and election", ok,
          f"years={dict(sorted(per_year.items()))} duplicates={dup}" + ("" if real else " (synthetic data)"))

    silver_total = (spark.table("silver_history_county").groupBy("election_year").agg(F.sum("total_votes").alias("c"))
                         .join(spark.table("silver_history_noncounty").groupBy("election_year")
                                    .agg(F.sum("total_votes").alias("n")), "election_year", "left")
                         .select("election_year", (F.col("c") + F.coalesce("n", F.lit(0))).alias("silver")))
    gold_total = sh.groupBy("election_year").agg(F.sum("total_votes").alias("gold"))
    diff = silver_total.join(gold_total, "election_year").filter(F.col("silver") != F.col("gold")).count()
    check("T10b state totals = Silver counties + non-county units", diff == 0, f"years with a gap: {diff}")

    bad = sh.filter((F.col("dem_votes") + F.col("rep_votes") + F.col("other_votes") != F.col("total_votes"))
                    | ((F.col("winner_party") == "DEMOCRAT") & (F.col("margin_pct") <= 0))
                    | ((F.col("winner_party") == "REPUBLICAN") & (F.col("margin_pct") >= 0))).count()
    check("T10c margin, winner and totals are consistent", bad == 0, f"bad rows: {bad}")

    cube = spark.table("gold_election_cube")
    grand = cube.filter(F.col("cube_level") == "year").select("election_year", F.col("total_votes").alias("cube"))
    regions = (cube.filter(F.col("cube_level") == "year x region").groupBy("election_year")
                   .agg(F.sum("total_votes").alias("regions")))
    gaps = (grand.join(gold_total, "election_year").join(regions, "election_year")
                 .filter((F.col("cube") != F.col("gold")) | (F.col("regions") != F.col("gold"))).count())
    levels = cube.select("cube_level").distinct().count()
    check("T10d cube: grand total and region rollup = sum of states", gaps == 0 and levels == 12,
          f"cube levels={levels} (expected 12), years with a gap={gaps}")

    q = run_sql(spark, "analytics/01_votes_by_state_year")
    check("T10e Spark SQL example query of the guide runs", q.count() == sh.count(),
          f"{q.count()} rows (state x year)")


def t11(spark, run_id: str, strict: bool) -> None:
    for t in ("state_live", "county_live_final", "reconciliation_county", "reconciliation_state"):
        spark.table(f"gold_{t}").filter(F.col("run_id") == run_id).createOrReplaceTempView(f"r_{t}")
    live = spark.table("r_state_live")
    if live.limit(1).count() == 0:
        check("T11 run present in Gold", False, f"run {run_id} not built: run make gold-live run={run_id}")
        return

    current = (spark.table("silver_live_current").filter(F.col("run_id") == run_id)
                    .groupBy("state_po").agg(F.sum("total_votes_counted").alias("silver")))
    final = live.filter("is_final_snapshot").select("state_po", F.col("total_counted").alias("gold"))
    gaps = current.join(final, "state_po", "full").filter(
        F.coalesce("silver", F.lit(-1)) != F.coalesce("gold", F.lit(-2))).count()
    check("T11a final snapshot = Silver current state (per state)", gaps == 0, f"states with a gap: {gaps}")

    w = Window.partitionBy("state_po").orderBy("snapshot_ts")
    decreasing = (live.withColumn("prev", F.lag("total_counted").over(w))
                      .filter(F.col("total_counted") < F.col("prev")).count())
    max_final = live.groupBy("state_po").agg(F.max("total_counted").alias("mx")).join(final, "state_po")
    above = max_final.filter(F.col("mx") > F.col("gold")).count()
    check("T11b counts never decrease and never exceed the final count (no double counting)",
          decreasing == 0 and above == 0, f"decreases={decreasing}, above final={above}")

    pct_bad = live.filter((F.col("pct_reporting").isNotNull() & ~F.col("expected_reliable"))
                          | ~F.coalesce(F.col("pct_reporting").between(0, 100), F.lit(True))).count()
    with_pct = live.filter(F.col("pct_reporting").isNotNull()).count()
    check("T11c pct_reporting only with a reliable expected total, within 0-100", pct_bad == 0,
          f"bad={pct_bad}, rows with a pct={with_pct:,} of {live.count():,}")

    county = spark.table("r_reconciliation_county")
    reasons = {r["reason"]: r["n"] for r in county.groupBy("reason").agg(F.count("*").alias("n")).collect()}
    allowed = {"exact", "zero_vote_county_not_simulated"}
    ok = "unexplained" not in reasons and (set(reasons) <= allowed if strict else True)
    check("T11d reconciliation computed, every gap explained" + (" (strict)" if strict else ""),
          ok and county.count() > 0, f"counties by reason {reasons}")

    states = spark.table("r_reconciliation_state")
    report = pathlib.Path(f"/reports/reconciliation/{run_id}.md")
    check("T11e state reconciliation + written explanation", states.count() > 0 and report.is_file(),
          f"{states.count()} states, report {'reports/reconciliation/' + run_id + '.md' if report.is_file() else 'MISSING'}")
    states.select("state_po", "status", "batch_total", "live_total", "abs_diff",
                  "batch_votes_outside_counties", "reason").orderBy("state_po").show(60, truncate=False)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--strict", action="store_true")
    parser.add_argument("--skip-live", action="store_true", help="T10 only")
    args = parser.parse_args()

    spark = create_spark("inspect-gold")
    missing = register_silver(spark, ["silver_history_county", "silver_history_noncounty", "silver_live_current"])
    missing += register_gold(spark, ["state_history", "election_cube"])
    if missing:
        print(f"missing tables: {missing} (run make gold-batch)")
        return 1
    t10(spark)
    if not args.skip_live:
        run_id = args.run_id or latest_live_run(spark)
        absent = register_gold(spark, ["state_live", "county_live_final", "reconciliation_county",
                                       "reconciliation_state"])
        if not run_id or absent:
            check("T11 live Gold tables present", False, f"run={run_id}, missing={absent} (run make gold-live)")
        else:
            t11(spark, check_run_id(run_id), args.strict)
    spark.stop()

    failed = [n for n, ok, _ in results if not ok]
    print(f"\n{len(results) - len(failed)}/{len(results)} checks passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
