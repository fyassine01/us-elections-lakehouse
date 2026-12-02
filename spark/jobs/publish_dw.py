"""Publish Gold (Delta) into the PostgreSQL warehouse dw (test T15).

    docker compose run --rm spark python jobs/publish_dw.py --scope batch
    docker compose run --rm spark python jobs/publish_dw.py --scope live [--run-id swing2020]
    docker compose run --rm spark python jobs/publish_dw.py --scope all --check-only
    docker compose --profile live up -d publish-live   # chunk 10: --scope live --watch 20

How (atomic for the dashboard)
  1. Spark JDBC writes every target into the schema "stage" (stage.<table>,
     dropped and recreated: nobody reads it)
  2. ONE PostgreSQL transaction per scope: delete the old rows of the scope,
     INSERT ... SELECT from stage, commit. A reader sees the old version or the
     new one, never an empty or half-written table.
  3. Row counts in dw are compared with Gold; dw.pipeline_freshness is updated.

Only one publisher at a time: a PostgreSQL advisory lock is held from the
first stage write to the commit, so Airflow (refresh_serving) and the
publish-live service (chunk 10) can never interleave on the same stage tables.

Watch mode (chunk 10, service publish-live, never started by Airflow): every N
seconds, re-publish the live scope when gold/state_live or
gold/state_predictions got a new Delta version. With the gold-live service
this brings a simulated night into PostgreSQL within about a minute.

Scopes
  batch : dim_county (upsert), fact_state_history, fact_county_history, fact_flip_score
  live  : live_run (upsert), fact_state_live, fact_swing_prediction, fact_reconciliation
          for ONE simulation run (default: the run most recently written to Gold)
"""
import argparse
import contextlib
import signal
import sys
import time
from dataclasses import dataclass

import psycopg2
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse.config import GOLD, SETTINGS, table_path
from lakehouse.dq import update_freshness
from lakehouse.gold import check_run_id, is_delta, table_version
from lakehouse.session import MAX_CONSECUTIVE_FAILURES, create_spark, jvm_is_gone


@dataclass
class Target:
    dw_table: str
    columns: list[str]
    delete_sql: str | None        # None = upsert
    upsert_key: str | None = None


BATCH = {
    "dim_county": Target("dim_county", ["county_fips", "state_po", "county_name", "population", "median_income",
                                       "bachelor_rate", "acs_year", "source"], None, "county_fips"),
    "fact_state_history": Target("fact_state_history", ["election_year", "state_po", "dem_votes", "rep_votes",
                                 "other_votes", "total_votes", "margin_pct", "winner_party"],
                                 "DELETE FROM dw.fact_state_history"),
    "fact_county_history": Target("fact_county_history", ["election_year", "county_fips", "state_po", "dem_votes",
                                  "rep_votes", "other_votes", "total_votes", "margin_pct", "winner_party"],
                                  "DELETE FROM dw.fact_county_history"),
    "fact_flip_score": Target("fact_flip_score", ["election_year", "state_po", "flip_probability", "predicted_flip",
                              "actual_flipped", "split", "model_name", "model_version", "mlflow_run_id"],
                              "DELETE FROM dw.fact_flip_score"),
}
LIVE = {
    "live_run": Target("live_run", ["run_id", "election_year", "first_snapshot_ts", "last_snapshot_ts", "states",
                                   "is_simulated"], None, "run_id"),
    "fact_state_live": Target("fact_state_live", [
        "run_id", "snapshot_ts", "state_po", "election_year", "dem_votes", "rep_votes", "other_votes",
        "total_counted", "expected_total", "expected_reliable", "pct_reporting", "counties_reporting",
        "counties_expected", "counties_reporting_pct", "margin_pct", "leader", "last_event_ts",
        "is_final_snapshot", "is_simulated"], "DELETE FROM dw.fact_state_live WHERE run_id = %(run_id)s"),
    "fact_swing_prediction": Target("fact_swing_prediction", [
        "run_id", "snapshot_ts", "state_po", "election_year", "flip_probability", "predicted_flip",
        "prev_winner_party", "live_leader", "live_margin_pct", "counties_reporting_pct", "live_signal",
        "model_name", "model_version", "mlflow_run_id", "threshold", "scored_at", "is_experimental"],
        "DELETE FROM dw.fact_swing_prediction WHERE run_id = %(run_id)s"),
    "fact_reconciliation": Target("fact_reconciliation", [
        "run_id", "election_year", "grain", "entity_key", "state_po", "batch_total", "live_total", "abs_diff",
        "abs_diff_by_party", "rel_diff_pct", "status", "reason", "computed_at"],
        "DELETE FROM dw.fact_reconciliation WHERE run_id = %(run_id)s"),
}
REQUIRED = {"batch": ["state_history", "county_history", "county_features"],
            "live": ["state_live", "reconciliation_county", "reconciliation_state"]}


def gold(spark: SparkSession, table: str) -> DataFrame:
    return spark.read.format("delta").load(table_path(GOLD, table))


def batch_frames(spark: SparkSession) -> dict[str, DataFrame]:
    feats = gold(spark, "county_features")
    latest = feats.agg(F.max("vintage")).first()[0]
    frames = {
        "dim_county": feats.filter(F.col("vintage") == latest).select(
            "county_fips", "state_po", "county_name", "population",
            F.round("median_income", 2).alias("median_income"), F.round("bachelor_rate", 4).alias("bachelor_rate"),
            F.col("vintage").alias("acs_year"), F.lit("census_acs5").alias("source")),
        "fact_state_history": gold(spark, "state_history"),
        "fact_county_history": gold(spark, "county_history"),
    }
    if is_delta(spark, table_path(GOLD, "state_flip_scores")):      # chunk 8 (optional)
        frames["fact_flip_score"] = gold(spark, "state_flip_scores").select(
            "election_year", "state_po", "flip_probability", "predicted_flip",
            F.col("label").alias("actual_flipped"), "split", "model_name", "model_version", "mlflow_run_id")
    return frames


def latest_gold_run(spark: SparkSession) -> str | None:
    row = (gold(spark, "state_live").filter(F.col("run_id").isNotNull())
               .groupBy("run_id").agg(F.max("_gold_ts").alias("ts"))
               .orderBy(F.desc("ts")).first())
    return row["run_id"] if row else None


def live_frames(spark: SparkSession, run_id: str) -> dict[str, DataFrame]:
    live = gold(spark, "state_live").filter(F.col("run_id") == run_id)
    frames = {
        "live_run": live.groupBy("run_id", "election_year").agg(
            F.min("snapshot_ts").alias("first_snapshot_ts"), F.max("snapshot_ts").alias("last_snapshot_ts"),
            F.countDistinct("state_po").cast("short").alias("states"), F.lit(True).alias("is_simulated")),
        "fact_state_live": live,
    }
    if is_delta(spark, table_path(GOLD, "state_predictions")):      # chunk 8 (optional)
        pred = gold(spark, "state_predictions").filter(F.col("run_id") == run_id)
        if pred.limit(1).count():
            frames["fact_swing_prediction"] = pred
    rec_cols = ["run_id", "election_year", "grain", "entity_key", "state_po", "batch_total", "live_total",
                "abs_diff", "abs_diff_by_party", "rel_diff_pct", "status", "reason",
                F.col("_gold_ts").alias("computed_at")]
    frames["fact_reconciliation"] = (
        gold(spark, "reconciliation_county").filter(F.col("run_id") == run_id).select(*rec_cols)
        .unionByName(gold(spark, "reconciliation_state").filter(F.col("run_id") == run_id).select(*rec_cols)))
    return frames


PUBLISH_LOCK = 7_200_909          # any constant: the key of the advisory lock


@contextlib.contextmanager
def publish_lock(wait_seconds: int = 600):
    """Session-level advisory lock on its own connection, held for the whole publish."""
    conn = psycopg2.connect(host=SETTINGS.pg_host, port=SETTINGS.pg_port, dbname=SETTINGS.pg_db,
                            user=SETTINGS.pg_user, password=SETTINGS.pg_password, connect_timeout=10)
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            deadline = time.monotonic() + wait_seconds
            while True:
                cur.execute("SELECT pg_try_advisory_lock(%s)", (PUBLISH_LOCK,))
                if cur.fetchone()[0]:
                    break
                if time.monotonic() > deadline:
                    raise TimeoutError("another publish_dw has held the lock for too long")
                print("[publish] another publish is running, waiting...", flush=True)
                time.sleep(5)
        yield
    finally:
        conn.close()                      # closing the session releases the lock


def to_stage(df: DataFrame, name: str, columns: list[str]) -> int:
    out = df.select(*columns)
    (out.write.format("jdbc").mode("overwrite")
        .option("url", SETTINGS.jdbc_url).option("dbtable", f"stage.{name}")
        .option("user", SETTINGS.pg_user).option("password", SETTINGS.pg_password)
        .option("driver", "org.postgresql.Driver").option("batchsize", 5000)
        .save())
    return out.count()


def swap(targets: dict[str, Target], names: list[str], params: dict) -> None:
    """Everything of one scope in ONE transaction (all or nothing)."""
    with psycopg2.connect(host=SETTINGS.pg_host, port=SETTINGS.pg_port, dbname=SETTINGS.pg_db,
                          user=SETTINGS.pg_user, password=SETTINGS.pg_password) as conn, conn.cursor() as cur:
        cur.execute("SET LOCAL TIME ZONE 'UTC'")       # stage timestamps are UTC wall-clock values
        for name in names:
            t = targets[name]
            cols = ", ".join(t.columns)
            if t.delete_sql:
                cur.execute(t.delete_sql, params)
                cur.execute(f"INSERT INTO dw.{t.dw_table} ({cols}) SELECT {cols} FROM stage.{name}")
            else:
                updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in t.columns if c != t.upsert_key)
                extra = ", published_at = now()" if t.dw_table == "live_run" else ", updated_at = now()"
                cur.execute(f"INSERT INTO dw.{t.dw_table} ({cols}) SELECT {cols} FROM stage.{name} "
                            f"ON CONFLICT ({t.upsert_key}) DO UPDATE SET {updates}{extra}")
            print(f"[publish] dw.{t.dw_table}: {cur.rowcount:,} rows written", flush=True)


def dw_count(sql: str, params: dict) -> int:
    with psycopg2.connect(host=SETTINGS.pg_host, port=SETTINGS.pg_port, dbname=SETTINGS.pg_db,
                          user=SETTINGS.pg_user, password=SETTINGS.pg_password) as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        return int(cur.fetchone()[0])


def publish(spark: SparkSession, scope: str, frames: dict[str, DataFrame], targets: dict[str, Target],
            params: dict) -> bool:
    order = [n for n in targets if n in frames]           # dict order = FK order (live_run first)
    expected = {n: to_stage(frames[n], n, targets[n].columns) for n in order}
    swap(targets, order, params)
    ok = True
    for n in order:
        t = targets[n]
        where = " WHERE run_id = %(run_id)s" if scope == "live" else ""
        if t.upsert_key:      # upserted dims keep rows that left Gold: count only the published keys
            got = dw_count(f"SELECT count(*) FROM dw.{t.dw_table} d JOIN stage.{n} s USING ({t.upsert_key})", params)
        else:
            got = dw_count(f"SELECT count(*) FROM dw.{t.dw_table}{where}", params)
        status = "ok" if got == expected[n] else "MISMATCH"
        ok &= got == expected[n]
        print(f"[publish] check dw.{t.dw_table}: gold={expected[n]:,} dw={got:,} {status}", flush=True)
        update_freshness(f"dw.{t.dw_table}", got)
    return ok


def publish_live(spark: SparkSession, run_id: str | None) -> bool:
    run_id = run_id or latest_gold_run(spark)
    if not run_id:
        print("[publish] no simulation run in gold/state_live: live scope skipped")
        return True
    run_id = check_run_id(run_id)
    print(f"[publish] live scope: run {run_id}")
    return publish(spark, "live", live_frames(spark, run_id), LIVE, {"run_id": run_id})


def watch(spark: SparkSession, seconds: int, run_id: str | None) -> int:
    """Service publish-live: cheap Delta version check, publish only on change."""
    stop = {"requested": False}
    signal.signal(signal.SIGTERM, lambda *_: stop.update(requested=True))
    signal.signal(signal.SIGINT, lambda *_: stop.update(requested=True))
    last_seen, failures, tag = None, 0, "publish"
    while not stop["requested"]:
        try:
            seen = (table_version(spark, GOLD, "state_live"), table_version(spark, GOLD, "state_predictions"))
            if seen[0] is not None and seen != last_seen:
                with publish_lock():
                    publish_live(spark, run_id)
                last_seen = seen
            failures = 0
        except Exception as exc:  # noqa: BLE001 - a transient error: the next round retries
            failures += 1
            print(f"[{tag}] round failed ({failures}/{MAX_CONSECUTIVE_FAILURES}): {exc}", flush=True)
            if jvm_is_gone(exc) or failures >= MAX_CONSECUTIVE_FAILURES:
                # The Spark JVM is dead (OOM kill, crash): retrying cannot work. Exit non-zero
                # so Docker ("restart: unless-stopped") restarts the service with a fresh JVM.
                print(f"[{tag}] Spark is not usable any more: exiting so Docker restarts the service",
                      flush=True)
                return 1
        for _ in range(seconds):
            if stop["requested"]:
                break
            time.sleep(1)
    spark.stop()
    return 0


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--scope", choices=["batch", "live", "all"], default="all")
    p.add_argument("--run-id", default=None, help="live scope: simulation run (default: latest in Gold)")
    p.add_argument("--check-only", action="store_true", help="only verify that the Gold inputs exist")
    p.add_argument("--watch", type=int, default=0, metavar="SECONDS",
                   help="live scope only: re-publish when Gold live changes, every N seconds (0 = once)")
    args = p.parse_args()
    if args.watch and (args.scope != "live" or args.check_only):
        p.error("--watch needs --scope live and no --check-only")

    spark = create_spark("publish-dw")
    if args.watch:                 # waits for Gold live to appear instead of failing
        return watch(spark, args.watch, args.run_id)
    scopes = ["batch", "live"] if args.scope == "all" else [args.scope]
    missing = [f"{s}:{t}" for s in scopes for t in REQUIRED[s] if not is_delta(spark, table_path(GOLD, t))]
    if missing:
        print(f"[publish] missing Gold tables {missing}: run make gold-batch / make gold-live first")
        return 1
    if args.check_only:
        print(f"[publish] Gold inputs present for {scopes}")
        return 0

    ok = True
    with publish_lock():
        if "batch" in scopes:
            ok &= publish(spark, "batch", batch_frames(spark), BATCH, {})
        if "live" in scopes:
            ok &= publish_live(spark, args.run_id)
    spark.stop()
    print("[publish] DONE" if ok else "[publish] FAILED: counts differ between Gold and dw")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
