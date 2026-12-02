"""Data quality and freshness: rejections, duplicates, GX suites, Lambda reconciliation."""
import datetime as dt

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from lib import queries
from lib.indicators import fmt_age, fmt_int, quality_rates
from lib.ui import current_run, safe_query, show, tidy, waiting

st.title("Data quality and freshness")


def pct_text(value) -> str | None:
    return None if value is None else f"{value} %"


# ------------------------------------------------------------------ freshness
st.subheader("Freshness of each dataset")
fresh = safe_query(queries.FRESHNESS, "freshness could not be read")
if fresh is not None and fresh.empty:
    waiting("no job has recorded its freshness yet.")
elif fresh is not None:
    def when(ts) -> str:
        """'2026-11-26 12:37' or '—' (Streamlit would print a grey 'None' for an empty date)."""
        return "—" if ts is None or pd.isna(ts) else f"{pd.Timestamp(ts):%Y-%m-%d %H:%M}"

    table = fresh.assign(updated=[fmt_age(t) for t in fresh["last_success_ts"]],
                         last_success_ts=[when(t) for t in fresh["last_success_ts"]],
                         last_event_ts=[when(t) for t in fresh["last_event_ts"]])
    st.dataframe(
        table[["dataset", "updated", "last_success_ts", "last_event_ts", "row_count"]],
        hide_index=True, use_container_width=True,
        column_config={
            "dataset": "Dataset", "updated": "Last success", "last_success_ts": "Updated at (UTC)",
            "last_event_ts": st.column_config.TextColumn(
                "Latest event (UTC)",
                help="Only for live datasets: event time of the newest event. '—' for batch tables."),
            "row_count": st.column_config.NumberColumn("Rows", format="%d")},
    )

# ------------------------------------------------------------------ speed layer
st.subheader("Live events: rejections and duplicates")
run = current_run()
windows = ["Last 24 hours", "All time"]
if run is not None and pd.notna(run.get("first_snapshot_ts")):
    windows.insert(0, f"During run {run['run_id']}")
window = st.radio("Window", windows, horizontal=True)
now = dt.datetime.now(dt.timezone.utc)
if window.startswith("During run"):
    since = pd.Timestamp(run["first_snapshot_ts"]).to_pydatetime() - dt.timedelta(minutes=5)
elif window == "Last 24 hours":
    since = now - dt.timedelta(hours=24)
else:
    since = dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)

totals = safe_query(queries.DQ_LIVE_TOTALS, "the live quality metrics could not be read", since=since)
if totals is not None:
    t = totals.iloc[0]
    if int(t["micro_batches"]) == 0:
        waiting("no live micro-batch processed by silver-live in this window.")
    else:
        rates = quality_rates(int(t["rows_in"]), int(t["rows_quarantined"]), int(t["duplicates_removed"]))
        c = st.columns(5)
        c[0].metric("Events received", fmt_int(t["rows_in"]))
        c[1].metric("Accepted (new)", fmt_int(t["rows_valid"]))
        c[2].metric("Quarantined", fmt_int(t["rows_quarantined"]), pct_text(rates["rejected_pct"]),
                    delta_color="off")
        c[3].metric("Duplicates", fmt_int(t["duplicates_removed"]), pct_text(rates["duplicate_pct"]),
                    delta_color="off")
        c[4].metric("Micro-batches", fmt_int(t["micro_batches"]), fmt_age(t["last_batch_ts"]), delta_color="off")

        batches = safe_query(queries.DQ_LIVE_BATCHES, "micro-batch details could not be read", since=since)
        if batches is not None and not batches.empty:
            fig = go.Figure()
            fig.add_bar(x=batches["run_ts"], y=batches["rows_valid"], name="accepted")
            fig.add_bar(x=batches["run_ts"], y=batches["rows_quarantined"], name="rejected")
            fig.add_bar(x=batches["run_ts"], y=batches["duplicates_removed"], name="duplicates")
            fig.update_layout(barmode="stack", height=300, margin=dict(l=0, r=0, t=30, b=0),
                              legend=dict(orientation="h", y=1.12), yaxis_title="Events per micro-batch")
            show(fig)
        rules = safe_query(queries.DQ_RULE_FAILURES, "rule failures could not be read",
                           dataset="live_events", since=since)
        if rules is not None and not rules.empty:
            st.write("**Why events were rejected** (one event can break several rules):")
            fig = go.Figure(go.Bar(x=rules["failures"], y=rules["rule"], orientation="h",
                                   text=rules["failures"], textposition="outside"))
            fig.update_layout(height=60 + 32 * len(rules), margin=dict(l=0, r=30, t=10, b=0),
                              xaxis=dict(title="Rejected events", tickformat="d", dtick=1, rangemode="tozero"),
                              yaxis=dict(autorange="reversed"))
            show(fig)
st.caption("Rejected = failed a business rule in Silver (kept in silver/_quarantine/live_events). "
           "Duplicates = same event_id received again (NiFi or producer retries), removed in Silver. "
           "Malformed JSON never reaches Silver: NiFi routes it to the Kafka DLQ and Bronze "
           "(bronze/election_live_dlq, see make inspect-live).")

# ------------------------------------------------------------------ batch layer + GX
left, right = st.columns(2)
with left:
    st.subheader("Batch datasets (latest run)")
    batch = safe_query(queries.DQ_BATCH_LATEST, "batch quality metrics could not be read")
    if batch is not None and batch.empty:
        waiting("no batch quality metric yet (Silver batch jobs, chunk 5).")
    elif batch is not None:
        st.dataframe(tidy(batch, {"run_id": "Run", "run_ts": "Run time (UTC)"}), hide_index=True,
                     use_container_width=True)
with right:
    st.subheader("Great Expectations suites")
    gx = safe_query(queries.GX_LATEST, "Great Expectations results could not be read")
    if gx is not None and gx.empty:
        waiting("no Great Expectations run yet (make gx).")
    elif gx is not None:
        gx = gx.assign(result=["as expected" if ok else "PROBLEM" for ok in gx["outcome_ok"]])
        st.dataframe(tidy(gx[["suite", "result", "success_percent", "evaluated", "successful",
                              "expected_success", "run_ts"]],
                          {"success_percent": "Success %", "expected_success": "Should pass",
                           "run_ts": "Run time (UTC)"}),
                     hide_index=True, use_container_width=True)
        st.caption("quarantine_negative_control is EXPECTED to fail (it validates the rejected rows), "
                   "so 'as expected' there means the quarantine really holds bad data.")

# ------------------------------------------------------------------ Lambda reconciliation
st.subheader("Batch vs live reconciliation (Lambda architecture)")
if run is None:
    waiting("no simulation run published yet.")
else:
    summary = safe_query(queries.RECON_SUMMARY, "the reconciliation could not be read", run_id=run["run_id"])
    if summary is not None and summary.empty:
        waiting(f"no reconciliation published for run {run['run_id']} yet.")
    elif summary is not None:
        s = summary.iloc[0]
        c = st.columns(4)
        c[0].metric("Counties compared", fmt_int(s["counties"]))
        c[1].metric("Counties matching", fmt_int(s["counties_match"]))
        c[2].metric("Unexplained gaps", fmt_int(s["counties_unexplained"]),
                    help="A gap the simulator's truth file and fault manifest cannot explain: "
                         "a real pipeline problem. It should be 0.")
        c[3].metric("States matching", f"{int(s['states_match'])} / {int(s['states'])}")
        reasons = safe_query(queries.RECON_REASONS, "reconciliation reasons could not be read", run_id=run["run_id"])
        if reasons is not None:
            st.dataframe(tidy(reasons, {"grain": "Level", "abs_diff_votes": "Vote difference"}),
                         hide_index=True, use_container_width=True)
        with st.expander("Entities that do not match"):
            gaps = safe_query(queries.RECON_GAPS, "reconciliation gaps could not be read", run_id=run["run_id"])
            if gaps is not None:
                st.dataframe(tidy(gaps), hide_index=True, use_container_width=True)
