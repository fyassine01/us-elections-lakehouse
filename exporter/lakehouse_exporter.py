"""Prometheus exporter for the lakehouse's BUSINESS and DATA metrics (chunk 11).

Kafka, MinIO, Spark and Airflow have their own exporters. What none of them
knows is the state of the data itself: how old each dataset is, how many live
events were rejected or duplicated, whether the GX suites passed, whether the
Lambda reconciliation has unexplained gaps. Those facts are already written by
the pipeline into PostgreSQL (dw.pipeline_freshness, dw.dq_metrics, ...): this
exporter reads them at every Prometheus scrape and exposes them as metrics.

    GET http://lakehouse-exporter:9108/metrics      (Docker network only)

Security: read-only role (DASHBOARD_DB_*), read-only session, 5 s timeout,
no port published on the host. Standard Prometheus client, nothing else.
"""
from __future__ import annotations

import contextlib
import logging
import os
import time
from dataclasses import dataclass, field

import psycopg2
from prometheus_client import start_http_server
from prometheus_client.core import REGISTRY, GaugeMetricFamily

PORT = int(os.getenv("EXPORTER_PORT", "9108"))
LIVE_WINDOW_MINUTES = 15
log = logging.getLogger("lakehouse-exporter")

# --------------------------------------------------------------------- SQL (read-only)
SQL = {
    "freshness": """
        SELECT dataset, EXTRACT(EPOCH FROM last_success_ts), EXTRACT(EPOCH FROM last_event_ts), row_count
        FROM dw.pipeline_freshness""",
    "live_window": f"""
        SELECT COALESCE(SUM(rows_in), 0), COALESCE(SUM(rows_valid), 0),
               COALESCE(SUM(rows_quarantined), 0), COALESCE(SUM(duplicates_removed), 0), COUNT(*)
        FROM dw.dq_metrics
        WHERE dataset = 'live_events' AND run_ts >= now() - interval '{LIVE_WINDOW_MINUTES} minutes'""",
    "dq_totals": """
        SELECT dataset, SUM(rows_in), SUM(rows_valid), SUM(rows_quarantined), SUM(duplicates_removed)
        FROM dw.dq_metrics GROUP BY dataset""",
    "gx": """
        SELECT suite, outcome_ok, success_percent, EXTRACT(EPOCH FROM run_ts) FROM dw.v_gx_latest""",
    "current_run": """
        SELECT run_id, election_year, EXTRACT(EPOCH FROM published_at) FROM dw.v_current_run""",
    "live_now": """
        SELECT COUNT(*) FILTER (WHERE total_counted > 0), COALESCE(SUM(total_counted), 0)
        FROM dw.v_state_live_latest""",
    "reconciliation": """
        SELECT s.run_id, s.counties, s.counties_match, s.counties_unexplained, s.states_match, s.states
        FROM dw.v_reconciliation_summary s JOIN dw.v_current_run r ON r.run_id = s.run_id""",
    "model": """
        SELECT model_name, model_version, COUNT(*) FROM dw.fact_flip_score GROUP BY model_name, model_version""",
}


@dataclass
class Snapshot:
    """Everything read from PostgreSQL in one scrape (plain Python values: easy to test)."""
    up: bool = False
    duration: float = 0.0
    freshness: list = field(default_factory=list)       # (dataset, success_epoch, event_epoch, rows)
    live_window: tuple | None = None                     # (received, valid, quarantined, duplicates, batches)
    dq_totals: list = field(default_factory=list)       # (dataset, in, valid, quarantined, duplicates)
    gx: list = field(default_factory=list)              # (suite, outcome_ok, success_percent, run_epoch)
    current_run: tuple | None = None                     # (run_id, year, published_epoch)
    live_now: tuple | None = None                        # (states_with_data, votes_counted)
    reconciliation: tuple | None = None                  # (run_id, counties, match, unexplained, st_match, st)
    model: list = field(default_factory=list)           # (model_name, model_version, rows)


def _connect():
    return psycopg2.connect(
        host=os.getenv("DASHBOARD_DB_HOST", "postgres"), port=os.getenv("DASHBOARD_DB_PORT", "5432"),
        dbname=os.getenv("DASHBOARD_DB_NAME", "elections_dw"),
        user=os.environ["DASHBOARD_DB_USER"], password=os.environ["DASHBOARD_DB_PASSWORD"],
        connect_timeout=5, application_name="lakehouse-exporter",
        options="-c default_transaction_read_only=on -c statement_timeout=5000")


def fetch() -> Snapshot:
    """One connection per scrape (every 15 s): simple, and it never holds a stale session."""
    snap, started = Snapshot(), time.monotonic()
    try:
        with contextlib.closing(_connect()) as conn, conn.cursor() as cur:
            for name, sql in SQL.items():
                try:
                    cur.execute(sql)
                    rows = cur.fetchall()
                except psycopg2.Error as exc:          # e.g. a view not migrated yet: skip that block only
                    log.warning("query %s failed: %s", name, exc.pgerror or exc)
                    conn.rollback()
                    continue
                if name in ("live_window", "current_run", "live_now", "reconciliation"):
                    setattr(snap, name, tuple(rows[0]) if rows else None)
                else:
                    setattr(snap, name, [tuple(r) for r in rows])
        snap.up = True
    except psycopg2.Error as exc:
        log.warning("PostgreSQL unreachable: %s", exc)
    snap.duration = time.monotonic() - started
    return snap


def _f(value) -> float:
    return float("nan") if value is None else float(value)


def families(snap: Snapshot, now: float | None = None) -> list[GaugeMetricFamily]:
    """Pure function: Snapshot -> metric families. Unit-tested without a database."""
    now = time.time() if now is None else now
    out = []

    def gauge(name, doc, labels=()):
        g = GaugeMetricFamily(name, doc, labels=list(labels))
        out.append(g)
        return g

    gauge("lakehouse_warehouse_up", "1 if the exporter could query PostgreSQL").add_metric([], 1.0 if snap.up else 0.0)
    gauge("lakehouse_exporter_scrape_duration_seconds", "Time spent reading PostgreSQL").add_metric([], snap.duration)

    age = gauge("lakehouse_dataset_age_seconds", "Seconds since the dataset was last refreshed", ["dataset"])
    last = gauge("lakehouse_dataset_last_success_timestamp_seconds", "Last successful refresh (Unix time)",
                 ["dataset"])
    event = gauge("lakehouse_dataset_last_event_timestamp_seconds", "Event time of the newest record",
                  ["dataset"])
    rows = gauge("lakehouse_dataset_rows", "Rows in the dataset at its last refresh", ["dataset"])
    for dataset, success, ev, count in snap.freshness:
        last.add_metric([dataset], _f(success))
        age.add_metric([dataset], max(0.0, now - float(success)) if success is not None else float("nan"))
        if ev is not None:
            event.add_metric([dataset], float(ev))
        if count is not None:
            rows.add_metric([dataset], float(count))

    window = gauge("lakehouse_live_events_window",
                   f"Live events seen by silver-live in the last {LIVE_WINDOW_MINUTES} minutes, by outcome",
                   ["outcome"])
    batches = gauge("lakehouse_live_microbatches_window",
                    f"silver-live micro-batches in the last {LIVE_WINDOW_MINUTES} minutes")
    if snap.live_window:
        received, valid, quarantined, duplicates, n = snap.live_window
        for outcome, value in (("received", received), ("accepted", valid), ("quarantined", quarantined),
                               ("duplicate", duplicates)):
            window.add_metric([outcome], float(value))
        batches.add_metric([], float(n))

    totals = gauge("lakehouse_dq_rows", "Rows processed by a Silver job since the start, by outcome",
                   ["dataset", "outcome"])
    for dataset, rin, valid, quarantined, duplicates in snap.dq_totals:
        for outcome, value in (("received", rin), ("accepted", valid), ("quarantined", quarantined),
                               ("duplicate", duplicates)):
            totals.add_metric([dataset, outcome], _f(value))

    gx_ok = gauge("lakehouse_gx_outcome_ok", "1 if the latest run of the suite had its expected outcome", ["suite"])
    gx_pct = gauge("lakehouse_gx_success_percent", "Share of successful expectations (latest run)", ["suite"])
    gx_ts = gauge("lakehouse_gx_last_run_timestamp_seconds", "Time of the latest run of the suite", ["suite"])
    for suite, ok, pct, ts in snap.gx:
        gx_ok.add_metric([suite], 1.0 if ok else 0.0)
        gx_pct.add_metric([suite], _f(pct))
        gx_ts.add_metric([suite], _f(ts))

    run_info = gauge("lakehouse_current_run_info", "The simulation run the dashboard shows (value always 1)",
                     ["run_id", "election_year"])
    run_pub = gauge("lakehouse_current_run_published_timestamp_seconds", "When the current run was last published")
    if snap.current_run:
        run_id, year, published = snap.current_run
        run_info.add_metric([str(run_id), str(year)], 1.0)
        run_pub.add_metric([], _f(published))

    states = gauge("lakehouse_live_states_with_data", "States of the current run with at least one vote counted")
    votes = gauge("lakehouse_live_votes_counted", "Votes counted in the current run (latest snapshot per state)")
    if snap.live_now:
        states.add_metric([], _f(snap.live_now[0]))
        votes.add_metric([], _f(snap.live_now[1]))

    unexplained = gauge("lakehouse_reconciliation_unexplained_counties",
                        "Counties of the current run whose batch/live gap has no known reason", ["run_id"])
    match_ratio = gauge("lakehouse_reconciliation_counties_match_ratio",
                        "Share of the current run's counties where batch and live match exactly", ["run_id"])
    states_match = gauge("lakehouse_reconciliation_states_match_ratio",
                         "Share of the current run's states where batch and live match exactly", ["run_id"])
    if snap.reconciliation:
        run_id, counties, match, unexpl, st_match, st = snap.reconciliation
        unexplained.add_metric([str(run_id)], _f(unexpl))
        match_ratio.add_metric([str(run_id)], float(match) / counties if counties else float("nan"))
        states_match.add_metric([str(run_id)], float(st_match) / st if st else float("nan"))

    model = gauge("lakehouse_model_scores", "Historical flip scores published, by model version",
                  ["model_name", "model_version"])
    for name, version, count in snap.model:
        model.add_metric([str(name), str(version)], float(count))
    return out


class LakehouseCollector:
    def collect(self):
        yield from families(fetch())


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    REGISTRY.register(LakehouseCollector())
    start_http_server(PORT)
    log.info("serving /metrics on :%s", PORT)
    while True:
        time.sleep(3600)


if __name__ == "__main__":
    main()
