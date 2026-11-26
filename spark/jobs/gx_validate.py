"""Run the Great Expectations suites and publish the results (test T09).

    docker compose run --rm spark python jobs/gx_validate.py                 # all suites, latest run
    docker compose run --rm spark python jobs/gx_validate.py --suites silver_history_county
    docker compose run --rm spark python jobs/gx_validate.py --live-run-id swing2020 --fail-on-error

For each suite: bounded pandas batch -> expectations -> Checkpoint run, which
stores the validation result and rebuilds the HTML Data Docs. Results go to:
  reports/gx/gx/uncommitted/data_docs/local_site/index.html   (HTML, open in a browser)
  reports/gx/summary/<run>.json                                (machine-readable)
  PostgreSQL dw.gx_validations / dw.v_gx_latest                (dashboard, chunk 10)

A suite "passes" when its outcome equals what is expected: success for the
Silver suites; for the quarantine negative control, FAILURE *and* every
quarantined row caught by at least one expectation.

Author: Yassine FARAH
"""
import argparse
import datetime as dt
import json
import pathlib
import sys

# gx_suites first: it sets GE_USAGE_STATS=FALSE (no telemetry), TQDM_DISABLE and
# the warning filters BEFORE great_expectations is imported.
from lakehouse.gx_suites import ROW_ID, SUITE_NAMES, SUITES, quiet  # isort: skip

import great_expectations as gx
import psycopg2
from delta.tables import DeltaTable
from pyspark.sql import functions as F

from lakehouse.config import SETTINGS, SILVER, table_path
from lakehouse.session import create_spark

GX_ROOT = pathlib.Path("/reports/gx")
DOCS_HOST_PATH = "reports/gx/gx/uncommitted/data_docs/local_site/index.html"


def utc_stamp() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%S")


def latest_live_run(spark) -> str | None:
    """Most recent SIMULATION run in Silver, by the time its events reached Kafka.

    NULL run_id = NiFi smoke-test events (chunk 3), skipped. Not _silver_ts: one
    Silver micro-batch can MERGE several runs at once and give them the same value."""
    path = table_path(SILVER, "live_county_current")
    if not DeltaTable.isDeltaTable(spark, path):
        return None
    row = (spark.read.format("delta").load(path).filter(F.col("run_id").isNotNull())
                .groupBy("run_id").agg(F.max("kafka_ts").alias("ts"))
                .orderBy(F.desc("ts")).first())
    return row["run_id"] if row else None


def column_of(kwargs: dict):
    if kwargs.get("column"):
        return kwargs["column"]
    if kwargs.get("column_list"):
        return kwargs["column_list"]
    if kwargs.get("column_A"):
        return [kwargs["column_A"], kwargs["column_B"]]
    return None


def caught_rows(result) -> set[int]:
    """Row ids (ROW_ID) an expectation flagged as unexpected (COMPLETE result format)."""
    rows = set()
    for item in (result.result or {}).get("unexpected_index_list") or []:
        if isinstance(item, dict) and ROW_ID in item:
            rows.add(int(item[ROW_ID]))
    return rows


def coverage(pdf, validation) -> dict:
    """Negative control: which expectation caught which injected fault, and which rows escaped."""
    caught_by: dict[int, list[str]] = {}
    table_level_failure = False
    for r in validation.results:
        if r.success:
            continue
        rows = caught_rows(r)
        if not rows and r.expectation_config.expectation_type.startswith("expect_table"):
            table_level_failure = True
        name = f"{r.expectation_config.expectation_type}({column_of(r.expectation_config.kwargs)})"
        for row in rows:
            caught_by.setdefault(row, []).append(name)
    faults = pdf.set_index(ROW_ID)["injected_fault"].fillna("(no label)").to_dict()
    escaped = sorted(row for row in faults if row not in caught_by)
    per_fault: dict[str, set[str]] = {}
    for row, names in caught_by.items():
        per_fault.setdefault(faults.get(row, "?"), set()).update(names)
    per_fault = {fault: sorted(names) for fault, names in per_fault.items()}
    return {"rows": len(faults), "rows_caught": len(caught_by), "rows_escaped": escaped,
            "escaped_faults": [faults[r] for r in escaped], "caught_by_fault": per_fault,
            "all_rows_caught": not escaped and len(faults) > 0 and not table_level_failure}


def run_suite(context, datasource, spark, suite, live_run_id: str | None, sample_size: int) -> dict:
    pdf, meta = suite.load(spark, run_id=live_run_id, sample_size=sample_size)
    try:
        asset = datasource.get_asset(suite.name)
    except LookupError:
        asset = datasource.add_dataframe_asset(name=suite.name)
    batch_request = asset.build_batch_request(dataframe=pdf)

    # The suite is rebuilt from code at every run: gx_suites.py is the single source of truth.
    context.add_or_update_expectation_suite(expectation_suite_name=suite.name)
    validator = context.get_validator(batch_request=batch_request, expectation_suite_name=suite.name)
    validator.set_default_expectation_argument("result_format", "BASIC")   # fast while declaring
    suite.expectations(validator, meta)
    # keep the expectations that fail too: the negative control would be empty otherwise
    validator.save_expectation_suite(discard_failed_expectations=False)

    checkpoint = context.add_or_update_checkpoint(
        name=f"cp_{suite.name}", validator=validator,
        runtime_configuration={"result_format": suite.result_format})
    result = checkpoint.run(run_name=f"{suite.name}-{utc_stamp()}")
    validation = result.list_validation_results()[0]
    stats = validation.statistics

    failed = [{
        "expectation": r.expectation_config.expectation_type,
        "column": column_of(r.expectation_config.kwargs),
        "unexpected_count": (r.result or {}).get("unexpected_count"),
        "unexpected_percent": (r.result or {}).get("unexpected_percent"),
        "observed_value": (r.result or {}).get("observed_value"),
        "partial_unexpected_list": ((r.result or {}).get("partial_unexpected_list") or [])[:5],
    } for r in validation.results if not r.success]

    success = bool(validation.success)
    outcome_ok = success == suite.expect_success
    extra = {}
    if not suite.expect_success:                 # negative control: every row must be caught
        extra["coverage"] = cov = coverage(pdf, validation)
        outcome_ok = outcome_ok and cov["all_rows_caught"]

    print(f"[gx] {'PASS' if outcome_ok else 'FAIL'} {suite.name}: success={success} "
          f"(expected {suite.expect_success}), {stats['successful_expectations']}/"
          f"{stats['evaluated_expectations']} expectations, {len(pdf):,} rows", flush=True)
    for f in failed:
        print(f"       failed: {f['expectation']} {f['column']} unexpected={f['unexpected_count']} "
              f"e.g. {f['partial_unexpected_list'][:3]}", flush=True)
    if "coverage" in extra:
        cov = extra["coverage"]
        print(f"       coverage: {cov['rows_caught']}/{cov['rows']} quarantined rows caught by the contract",
              flush=True)
        for fault, names in sorted(cov["caught_by_fault"].items()):
            print(f"         {fault:<18} <- {', '.join(names)}", flush=True)
        if cov["rows_escaped"]:
            print(f"       ESCAPED (quarantined but pass the contract): {cov['escaped_faults']}", flush=True)

    return {
        "suite": suite.name, "dataset": suite.dataset, "description": suite.description,
        "live_run_id": live_run_id if suite.live else None,
        "rows_validated": int(len(pdf)), "success": success,
        "expected_success": suite.expect_success, "outcome_ok": outcome_ok,
        "evaluated": int(stats["evaluated_expectations"]),
        "successful": int(stats["successful_expectations"]),
        "success_percent": float(stats["success_percent"] or 0.0),
        "failed_expectations": failed, "meta": meta, **extra,
    }


def error_result(suite, live_run_id, exc: Exception) -> dict:
    return {"suite": suite.name, "dataset": suite.dataset, "description": suite.description,
            "live_run_id": live_run_id if suite.live else None, "outcome_ok": False,
            "success": False, "expected_success": suite.expect_success, "error": repr(exc),
            "rows_validated": 0, "evaluated": 0, "successful": 0, "success_percent": 0.0,
            "failed_expectations": [{"error": repr(exc)}]}


def save_to_postgres(run_id: str, results: list[dict]) -> None:
    conn = psycopg2.connect(host=SETTINGS.pg_host, port=SETTINGS.pg_port, dbname=SETTINGS.pg_db,
                            user=SETTINGS.pg_user, password=SETTINGS.pg_password)
    try:
        with conn, conn.cursor() as cur:          # one transaction: all suites or none
            for r in results:
                cur.execute(
                    """INSERT INTO dw.gx_validations (run_id, suite, dataset, live_run_id, rows_validated,
                           evaluated, successful, success_percent, success, expected_success, outcome_ok,
                           failed_expectations, data_docs_path)
                       VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s)
                       ON CONFLICT (run_id, suite) DO NOTHING""",
                    (run_id, r["suite"], r["dataset"], r["live_run_id"], r["rows_validated"], r["evaluated"],
                     r["successful"], r["success_percent"], r["success"], r["expected_success"],
                     r["outcome_ok"], json.dumps(r["failed_expectations"], default=str), DOCS_HOST_PATH))
    finally:
        conn.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--suites", nargs="*", default=None, choices=SUITE_NAMES, help="default: all")
    parser.add_argument("--live-run-id", default=None, help="default: most recent simulation run in Silver")
    parser.add_argument("--sample-size", type=int, default=5000)
    parser.add_argument("--fail-on-error", action="store_true",
                        help="exit 1 if a suite has an unexpected outcome (Airflow quality gate)")
    parser.add_argument("--no-postgres", action="store_true", help="do not write dw.gx_validations")
    args = parser.parse_args()
    if not args.no_postgres:
        SETTINGS.require("pg_password")   # fail now, not after 2 minutes of validation

    run_id = f"gx-{utc_stamp()}"
    spark = create_spark("gx-validate")
    spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
    try:
        live_run_id = args.live_run_id or latest_live_run(spark)

        GX_ROOT.mkdir(parents=True, exist_ok=True)
        context = quiet(gx.get_context(project_root_dir=str(GX_ROOT)))   # file context: suites + history
        datasource = context.sources.add_or_update_pandas(name="silver_bounded")

        results = []
        for suite in (s for s in SUITES if not args.suites or s.name in args.suites):
            if suite.live and not live_run_id:
                print(f"[gx] skip {suite.name}: no simulation run in Silver yet (chunk 5)", flush=True)
                continue
            try:
                results.append(run_suite(context, datasource, spark, suite, live_run_id, args.sample_size))
            except Exception as exc:  # noqa: BLE001 - one broken suite must not hide the others
                print(f"[gx] ERROR {suite.name}: {exc!r}", flush=True)
                results.append(error_result(suite, live_run_id, exc))
    finally:
        spark.stop()

    context.build_data_docs()
    summary = {"run_id": run_id, "author": "Yassine FARAH", "gx_version": gx.__version__,
               "live_run_id": live_run_id, "data_docs": DOCS_HOST_PATH,
               "all_outcomes_ok": bool(results) and all(r["outcome_ok"] for r in results),
               "suites": results}
    out = GX_ROOT / "summary"
    out.mkdir(parents=True, exist_ok=True)
    (out / f"{run_id}.json").write_text(json.dumps(summary, indent=2, default=str) + "\n", encoding="utf-8")
    if not args.no_postgres:
        save_to_postgres(run_id, results)

    print(f"\n[gx] run id    : {run_id}  (live run validated: {live_run_id})")
    print(f"[gx] Data Docs : {DOCS_HOST_PATH}")
    print(f"[gx] summary   : reports/gx/summary/{run_id}.json")
    print(f"[gx] {'ALL OUTCOMES AS EXPECTED' if summary['all_outcomes_ok'] else 'SOME OUTCOMES UNEXPECTED'}")
    return 1 if args.fail_on_error and not summary["all_outcomes_ok"] else 0


if __name__ == "__main__":
    sys.exit(main())
