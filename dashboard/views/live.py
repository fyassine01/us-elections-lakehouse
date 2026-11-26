"""Election night: the live count of the current simulation run (guide section 14)."""
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from lib import queries
from lib.db import REFRESH_SECONDS
from lib.indicators import (DEM, PARTY_COLORS, REP, electoral_votes_leading, fmt_age, fmt_int,
                            fmt_pct_reporting, live_kpis, margin_label, state_table)
from lib.ui import current_run, safe_query, waiting

st.title("Election night: live count")

run = current_run()
if run is None:
    waiting("no simulation run has been published to PostgreSQL yet.",
            "Run a simulation (make simulate-swing), then publish it: make dag-live, "
            "or keep it published continuously with make up-live-serving.")
    st.stop()

RUN_ID, YEAR = run["run_id"], int(run["election_year"])


@st.fragment(run_every=REFRESH_SECONDS)
def live_panel() -> None:
    latest = safe_query(queries.LIVE_LATEST, "the live results could not be read", run_id=RUN_ID)
    if latest is None:
        return
    if latest.empty:
        waiting(f"run {RUN_ID} is registered but has no state result yet.")
        return
    prev = safe_query(queries.PREVIOUS_RESULT, "previous election not available", year=YEAR - 4)
    if prev is not None and not prev.empty:
        latest = latest.merge(prev, on="state_po", how="left")

    k = live_kpis(latest)
    st.caption(f"Run **{RUN_ID}** · election {YEAR} · latest snapshot {k.snapshot_ts:%Y-%m-%d %H:%M:%S} UTC · "
               f"this panel refreshes every {REFRESH_SECONDS} s")

    c = st.columns(6)
    c[0].metric("States with data", f"{k.states_with_data} / {k.states_in_run}")
    c[1].metric("Votes counted", fmt_int(k.votes_counted))
    c[2].metric("Reporting rate", fmt_pct_reporting(k.pct_reporting, k.pct_reporting is not None),
                help="Shown only when every state of the run has a reliable expected total "
                     "(every county reported a reliable estimate). Otherwise: not available.")
    c[3].metric("National margin (D − R)", margin_label(k.national_margin_pct),
                help="(Democrat − Republican) / votes counted, in points")
    c[4].metric("Last event received", fmt_age(k.last_event_ts),
                help=f"{k.last_event_ts} (event time, UTC)")
    ev = electoral_votes_leading(latest)
    c[5].metric("Electoral votes of states led", f"D {ev[DEM]} · R {ev[REP]}",
                help="Sum of the electoral votes of the states each party currently LEADS "
                     "(winner-take-all). A lead is not a called result.")

    left, right = st.columns([3, 2])
    with left:
        m = latest.assign(margin=latest["margin_pct"].where(latest["total_counted"] > 0),
                          margin_text=latest["margin_pct"].map(margin_label))
        fig = px.choropleth(
            m, locations="state_po", locationmode="USA-states", scope="usa",
            color="margin", color_continuous_scale="RdBu", range_color=(-30, 30),
            hover_name="state_name",
            hover_data={"margin_text": True, "total_counted": ":,", "margin": False, "state_po": False},
            labels={"margin": "D − R (pts)", "margin_text": "Margin", "total_counted": "Votes counted"},
        )
        fig.update_layout(margin=dict(l=0, r=0, t=0, b=0), height=420)
        st.plotly_chart(fig, use_container_width=True)
    with right:
        timeline = safe_query(queries.LIVE_NATIONAL_TIMELINE, "the national timeline could not be read",
                              run_id=RUN_ID)
        if timeline is not None and not timeline.empty:
            fig = go.Figure()
            fig.add_scatter(x=timeline["snapshot_ts"], y=timeline["dem_votes"], name="Democrat",
                            line=dict(color=PARTY_COLORS[DEM]))
            fig.add_scatter(x=timeline["snapshot_ts"], y=timeline["rep_votes"], name="Republican",
                            line=dict(color=PARTY_COLORS[REP]))
            fig.update_layout(title="Votes counted over the night (all states of the run)",
                              height=420, margin=dict(l=0, r=0, t=40, b=0), legend=dict(orientation="h"))
            st.plotly_chart(fig, use_container_width=True)

    st.subheader("Results by state")
    st.dataframe(
        state_table(latest), hide_index=True, use_container_width=True,
        column_config={
            "Votes counted": st.column_config.NumberColumn(format="%d"),
            "Democrat": st.column_config.NumberColumn(format="%d"),
            "Republican": st.column_config.NumberColumn(format="%d"),
            "Last event (UTC)": st.column_config.DatetimeColumn(format="HH:mm:ss"),
        },
    )
    st.caption("Vote counts are the latest cumulative value of each county, summed by state: "
               "successive updates are never added together.")

    st.subheader("One state over the night")
    options = latest.sort_values("state_name")
    state = st.selectbox("State", options["state_po"], format_func=dict(zip(options["state_po"],
                                                                             options["state_name"])).get)
    detail = safe_query(queries.LIVE_STATE_TIMELINE, "the state timeline could not be read",
                        run_id=RUN_ID, state_po=state)
    if detail is not None and not detail.empty:
        fig = go.Figure()
        fig.add_scatter(x=detail["snapshot_ts"], y=detail["margin_pct"], name="Margin D − R (pts)")
        fig.add_hline(y=0, line_dash="dot", line_color="grey")
        fig.update_layout(height=300, margin=dict(l=0, r=0, t=10, b=0))
        st.plotly_chart(fig, use_container_width=True)
        last = detail.iloc[-1]
        st.write(f"Reporting rate now: **{fmt_pct_reporting(last['pct_reporting'], last['expected_reliable'])}** · "
                 f"counties reporting {int(last['counties_reporting'])}/"
                 f"{int(last['counties_expected']) if pd.notna(last['counties_expected']) else '?'}")


live_panel()
