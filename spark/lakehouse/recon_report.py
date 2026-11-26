"""Explain the Lambda reconciliation of one simulation run (test T11).

Two kinds of evidence, both written to reports/reconciliation/<run_id>.{json,md}:

1. Batch vs live comparison (gold/reconciliation_county and _state): status
   and reason of every gap.
2. The pipeline handled the faults the simulator injected ON PURPOSE: what the
   manifest says was sent, against what the lake actually observed:
     received in Bronze  = valid + duplicates + corrupted      (main topic)
     quarantined         = corrupted                          (Spark rules)
     distinct in Silver  = valid                              (dedup by event_id)
     duplicates removed  = received - quarantined - distinct
     dead letters        = malformed                          (NiFi, DLQ topic)
     late, detected      <= late injected (a delayed event is only "late" if a
                            newer update of its county overtook it)
"""
from __future__ import annotations

import datetime as dt
import json
import pathlib

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from lakehouse.config import BRONZE, SILVER, quarantine_path, table_path
from lakehouse.gold import is_delta

REPORT_DIR = pathlib.Path("/reports/reconciliation")
RUN_ID_IN_JSON = r'"run_id"\s*:\s*"([^"]+)"'   # works on truncated (malformed) bodies too


def _count_run(spark: SparkSession, path: str, run_id: str) -> int | None:
    if not is_delta(spark, path):
        return None
    df = spark.read.format("delta").load(path)
    return df.filter(F.regexp_extract("raw_json", RUN_ID_IN_JSON, 1) == run_id).count()


def fault_evidence(spark: SparkSession, run_id: str, manifest: dict | None) -> dict:
    received = _count_run(spark, table_path(BRONZE, "election_live"), run_id)
    dead_letters = _count_run(spark, table_path(BRONZE, "election_live_dlq"), run_id)

    q_path = quarantine_path("live_events")
    quarantined, by_fault, by_rule = None, {}, {}
    if is_delta(spark, q_path):
        q = (spark.read.format("delta").load(q_path)
                  .filter(F.regexp_extract("raw_json", RUN_ID_IN_JSON, 1) == run_id))
        quarantined = q.count()
        by_fault = {r["k"] or "(none)": r["n"] for r in
                    q.groupBy(F.col("injected_fault").alias("k")).agg(F.count("*").alias("n")).collect()}
        by_rule = {r["k"]: r["n"] for r in
                   q.select(F.explode("dq_failed_rules").alias("k")).groupBy("k")
                    .agg(F.count("*").alias("n")).collect()}

    events = (spark.read.format("delta").load(table_path(SILVER, "live_county_events"))
                   .filter(F.col("run_id") == run_id))
    distinct = events.count()
    # late = arrived (Kafka order) after an update of the same county with a higher seq
    w = (Window.partitionBy("county_fips").orderBy("kafka_ts", "kafka_partition", "kafka_offset")
               .rowsBetween(Window.unboundedPreceding, -1))
    late_detected = (events.withColumn("prev_max_seq", F.max("update_seq").over(w))
                           .filter(F.col("update_seq") < F.col("prev_max_seq")).count())

    duplicates = None
    if received is not None and quarantined is not None:
        duplicates = received - quarantined - distinct

    sent = (manifest or {}).get("events", {})
    rows = [
        ("valid events (distinct event_id)", sent.get("valid"), distinct, "Silver live_county_events"),
        ("duplicates", sent.get("duplicate"), duplicates, "received - quarantined - distinct"),
        ("corrupted -> quarantine", sent.get("corrupted"), quarantined, "silver/_quarantine/live_events"),
        ("malformed -> dead letter", sent.get("malformed"), dead_letters, "bronze/election_live_dlq"),
        ("late (delayed) events", sent.get("late"), late_detected, "seq lower than an earlier-received seq"),
        ("received in main topic", (manifest or {}).get("expected_in_main_topic"), received, "bronze/election_live"),
    ]
    return {
        "rows": [{"what": w_, "injected": i, "observed": o, "where": where} for w_, i, o, where in rows],
        "corruptions_injected": (manifest or {}).get("corruptions_by_kind", {}),
        "quarantine_by_injected_fault": by_fault,
        "quarantine_by_rule": by_rule,
        "manifest_found": manifest is not None,
    }


def _md_table(header: list[str], rows: list[list]) -> str:
    def cell(v):
        if v is None:
            return "–"
        return f"{v:,}" if isinstance(v, int) and not isinstance(v, bool) else str(v)
    lines = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    lines += ["| " + " | ".join(cell(v) for v in r) + " |" for r in rows]
    return "\n".join(lines)


def write_report(run_id: str, county: DataFrame, state: DataFrame, evidence: dict) -> dict:
    by_status = {r["status"]: r["n"] for r in county.groupBy("status").agg(F.count("*").alias("n")).collect()}
    by_reason = {r["reason"]: r["n"] for r in county.groupBy("reason").agg(F.count("*").alias("n")).collect()}
    totals = county.agg(F.sum("batch_total").alias("b"), F.sum("live_total").alias("l"),
                        F.sum("abs_diff").alias("d")).first()
    unexplained = by_reason.get("unexplained", 0)
    explained_only = set(by_reason) <= {"exact", "zero_vote_county_not_simulated"}
    verdict = ("RECONCILED: every county matches to the vote (zero-vote units excepted)" if explained_only
               else "GAPS EXPLAINED: see the reasons below" if unexplained == 0
               else f"UNEXPLAINED GAPS in {unexplained} counties: investigate")

    states = [r.asDict() for r in state.orderBy(F.desc("abs_diff"), "state_po").collect()]
    gaps = [r.asDict() for r in county.filter(F.col("status") != "MATCH")
                                      .orderBy(F.desc("abs_diff"), "county_fips").limit(25).collect()]
    summary = {
        "run_id": run_id, "generated_utc": dt.datetime.utcnow().isoformat(timespec="seconds") + "Z",
        "verdict": verdict, "counties_by_status": by_status, "counties_by_reason": by_reason,
        "batch_total": totals["b"], "live_total": totals["l"], "sum_abs_diff": totals["d"],
        "unexplained_counties": unexplained, "fully_reconciled": explained_only,
        "states": states, "largest_county_gaps": gaps, "fault_evidence": evidence,
    }

    md = [f"# Lambda reconciliation: run `{run_id}`", "",
          f"Generated {summary['generated_utc']}. Simulated data (replay of the real 2020 result).", "",
          f"**Verdict:** {verdict}", "",
          "## 1. Batch result vs live result rebuilt from events", "",
          f"- Counties compared: {sum(by_status.values()):,}",
          f"- Batch total (counties): {totals['b'] or 0:,}  |  live total: {totals['l'] or 0:,}  |  "
          f"sum of absolute county gaps: {totals['d'] or 0:,}", "",
          _md_table(["status", "counties"], [[k, v] for k, v in sorted(by_status.items())]), "",
          _md_table(["reason", "counties"], [[k, v] for k, v in sorted(by_reason.items(), key=lambda x: -x[1])]),
          "", "## 2. States", "",
          "The live stream is county level: `outside counties` are official votes that no live event "
          "carries (write-ins, overseas...). They explain the gap to the official state total, not an error.",
          "",
          _md_table(["state", "status", "batch (counties)", "live", "abs diff", "official total",
                     "outside counties", "batch winner", "live leader"],
                    [[s["state_po"], s["status"], s["batch_total"], s["live_total"], s["abs_diff"],
                      s["batch_official_total"], s["batch_votes_outside_counties"], s["batch_winner"],
                      s["live_leader"]] for s in states]), ""]
    if gaps:
        md += ["## 3. County gaps (largest first)", "",
               _md_table(["county", "state", "status", "reason", "batch", "live", "abs diff",
                          "live seq", "updates sent"],
                         [[g["county_fips"], g["state_po"], g["status"], g["reason"], g["batch_total"],
                           g["live_total"], g["abs_diff"], g["live_update_seq"], g["truth_n_updates"]]
                          for g in gaps]), ""]
    md += ["## 4. Injected faults: sent vs observed", "",
           _md_table(["what", "injected (manifest)", "observed (lake)", "where"],
                     [[r["what"], r["injected"], r["observed"], r["where"]] for r in evidence["rows"]]), "",
           "Quarantine by injected fault: " + json.dumps(evidence["quarantine_by_injected_fault"], sort_keys=True),
           "", "Quarantine by violated rule: " + json.dumps(evidence["quarantine_by_rule"], sort_keys=True), "",
           "Corrupted and malformed events are EXTRA events: the valid stream stays complete, "
           "which is why the final live state can equal the official result to the vote.", ""]
    if not evidence["manifest_found"]:
        md += ["_No simulator manifest found for this run: the 'injected' column is empty._", ""]

    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    (REPORT_DIR / f"{run_id}.json").write_text(json.dumps(summary, indent=2, default=str) + "\n", encoding="utf-8")
    (REPORT_DIR / f"{run_id}.md").write_text("\n".join(md), encoding="utf-8")
    return summary
