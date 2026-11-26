"""Acceptance checks of the PostgreSQL warehouse (test T15), as the READ-ONLY role.

    docker compose run --rm spark python jobs/inspect_dw.py [--require-live]

Connects with DASHBOARD_DB_USER (what Streamlit will use): every check is a
SELECT, and the last one proves that this role CANNOT write. No Spark needed.
"""
import argparse
import os
import sys

import psycopg2
from psycopg2 import errors

results: list[tuple[str, bool]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    results.append((name, bool(ok)))
    print(f"[{'PASS' if ok else 'FAIL'}] {name}  {detail}", flush=True)


def one(cur, sql: str, params=None):
    cur.execute(sql, params)
    return cur.fetchone()


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--require-live", action="store_true", help="fail if no simulation run is published")
    args = p.parse_args()

    conn = psycopg2.connect(host=os.getenv("POSTGRES_HOST", "postgres"), port=os.getenv("POSTGRES_PORT", "5432"),
                            dbname=os.getenv("POSTGRES_DB", "elections_dw"),
                            user=os.environ["DASHBOARD_DB_USER"], password=os.environ["DASHBOARD_DB_PASSWORD"])
    conn.autocommit = True
    cur = conn.cursor()

    states, years = one(cur, "SELECT (SELECT count(*) FROM dw.dim_state), (SELECT count(*) FROM dw.dim_election)")
    counties = one(cur, "SELECT count(*) FROM dw.dim_county")[0]
    check("T15a dimensions loaded", states == 51 and years == 6 and counties > 0,
          f"dim_state={states} dim_election={years} dim_county={counties:,}")

    cur.execute("SELECT election_year, count(*), sum(total_votes) FROM dw.fact_state_history "
                "GROUP BY 1 ORDER BY 1")
    per_year = cur.fetchall()
    check("T15b fact_state_history: 51 states per election", per_year and all(n == 51 for _, n, _ in per_year),
          ", ".join(f"{y}: {n} states / {v:,} votes" for y, n, v in per_year))

    cur.execute("SELECT election_year, count(*) FROM dw.fact_county_history GROUP BY 1 ORDER BY 1")
    county_years = cur.fetchall()
    check("T15c fact_county_history filled for every election", len(county_years) == len(per_year) > 0,
          ", ".join(f"{y}: {n:,}" for y, n in county_years))

    flips = one(cur, "SELECT count(*) FROM dw.fact_flip_score")[0]
    check("T15d ML scores published (chunk 8)", flips > 0, f"fact_flip_score={flips} rows")

    run = one(cur, "SELECT run_id, states, last_snapshot_ts FROM dw.v_current_run")
    if run:
        latest = one(cur, "SELECT count(*), count(pct_reporting), sum(total_counted) FROM dw.v_state_live_latest")
        recon = one(cur, "SELECT counties, counties_match, counties_unexplained FROM dw.v_reconciliation_summary "
                         "WHERE run_id = %s", (run[0],))
        preds = one(cur, "SELECT count(*) FROM dw.v_swing_latest")[0]
        check("T15e live run published (state x snapshot, reconciliation, predictions)",
              latest[0] == run[1] and recon is not None and recon[2] == 0,
              f"run={run[0]} states={latest[0]} with pct={latest[1]} votes={latest[2]:,} "
              f"reconciliation={recon} predictions={preds}")
    else:
        check("T15e live run published", not args.require_live,
              "no run published yet" + ("" if args.require_live else " (optional: make publish-dw scope=live)"))

    cur.execute("SELECT dataset, last_success_ts, row_count FROM dw.pipeline_freshness "
                "WHERE dataset LIKE 'dw.%' ORDER BY dataset")
    fresh = cur.fetchall()
    check("T15f freshness recorded for the published tables", len(fresh) >= 3,
          "; ".join(f"{d} {r:,} rows at {ts:%Y-%m-%d %H:%M}" for d, ts, r in fresh))

    try:
        cur.execute("INSERT INTO dw.dim_election (election_year) VALUES (2099)")
        denied = False
        cur.execute("DELETE FROM dw.dim_election WHERE election_year = 2099")
    except errors.InsufficientPrivilege:
        denied = True
    check("T15g the dashboard role is read-only (INSERT refused)", denied, os.environ["DASHBOARD_DB_USER"])
    conn.close()

    failed = [n for n, ok in results if not ok]
    print(f"\n{len(results) - len(failed)}/{len(results)} checks passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
