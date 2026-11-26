"""History 2000–2020: the batch layer (MEDSL county returns + Census ACS), from PostgreSQL."""
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from lib import queries
from lib.indicators import DEM, PARTY_COLORS, REP, fmt_int, margin_label
from lib.ui import safe_query, waiting

st.title("Presidential elections 2000–2020")
st.caption("Real results (MIT Election Lab, county level) aggregated by the batch layer. Not simulated.")

years = safe_query(queries.HISTORY_YEARS, "the historical results could not be read")
if years is None:
    st.stop()
if years.empty:
    waiting("the historical results have not been published to PostgreSQL yet.",
            "Run the Airflow DAG batch_pipeline (make dag-batch), or make publish-dw scope=batch.")
    st.stop()

national = safe_query(queries.HISTORY_NATIONAL, "national totals could not be read")
if national is not None and not national.empty:
    left, right = st.columns(2)
    with left:
        fig = go.Figure()
        fig.add_bar(x=national["election_year"], y=national["dem_ev"], name="Democrat",
                    marker_color=PARTY_COLORS[DEM])
        fig.add_bar(x=national["election_year"], y=national["rep_ev"], name="Republican",
                    marker_color=PARTY_COLORS[REP])
        fig.add_hline(y=270, line_dash="dot", annotation_text="270 to win")
        fig.update_layout(barmode="group", title="Electoral votes (approximation)", height=360,
                          margin=dict(l=0, r=0, t=40, b=0), legend=dict(orientation="h"))
        st.plotly_chart(fig, use_container_width=True)
    with right:
        popular = national.assign(margin=(national["dem_votes"] - national["rep_votes"])
                                  / national["total_votes"] * 100)
        fig = px.bar(popular, x="election_year", y="margin", labels={"margin": "Popular vote D − R (pts)",
                                                                     "election_year": "Election"})
        fig.update_layout(title="National popular vote margin", height=360, margin=dict(l=0, r=0, t=40, b=0))
        st.plotly_chart(fig, use_container_width=True)
    st.caption("Electoral votes use the 2012–2020 apportionment for every year and winner-take-all in every "
               "state (Maine and Nebraska actually split theirs), so the bars can differ from the official "
               "count by a few votes.")

year_options = [int(y) for y in years["election_year"]]      # plain ints: psycopg2 cannot bind numpy ints
year = st.select_slider("Election", options=year_options, value=max(year_options))
states = safe_query(queries.HISTORY_STATES, "state results could not be read", year=year)
if states is not None and not states.empty:
    states = states.assign(flipped=states["prev_winner_party"].notna()
                           & (states["prev_winner_party"] != states["winner_party"]),
                           margin_text=states["margin_pct"].map(margin_label))
    fig = px.choropleth(
        states, locations="state_po", locationmode="USA-states", scope="usa", color="winner_party",
        color_discrete_map={DEM: PARTY_COLORS[DEM], REP: PARTY_COLORS[REP]}, hover_name="state_name",
        hover_data={"margin_text": True, "total_votes": ":,", "winner_party": False, "state_po": False},
        labels={"winner_party": "Winner", "margin_text": "Margin", "total_votes": "Votes"},
    )
    fig.update_layout(margin=dict(l=0, r=0, t=0, b=0), height=420)
    st.plotly_chart(fig, use_container_width=True)
    flips = states[states["flipped"]]
    if year == min(year_options):
        st.caption("First election of the data set: no previous result to compare with.")
    elif flips.empty:
        st.write(f"No state changed party in {year} compared with {year - 4}.")
    else:
        st.write(f"**States that changed party in {year}:** " + ", ".join(
            f"{r.state_name} ({r.prev_winner_party.title()} → {r.winner_party.title()}, {r.margin_text})"
            for r in flips.itertuples()))

st.subheader("Counties of one state")
all_states = safe_query(queries.STATES, "the list of states could not be read")
if all_states is not None and not all_states.empty:
    names = dict(zip(all_states["state_po"], all_states["state_name"]))
    state = st.selectbox("State", list(names), index=list(names).index("PA") if "PA" in names else 0,
                         format_func=names.get)
    counties = safe_query(queries.COUNTY_HISTORY, "county results could not be read", state_po=state, year=year)
    if counties is not None and counties.empty:
        waiting(f"no county result for {names[state]} in {year}.")
    elif counties is not None:
        st.write(f"{len(counties)} counties · {fmt_int(counties['total_votes'].sum())} votes")
        with_census = counties.dropna(subset=["median_income"])
        if not with_census.empty:
            fig = px.scatter(
                with_census, x="median_income", y="margin_pct", size="total_votes", color="winner_party",
                color_discrete_map={DEM: PARTY_COLORS[DEM], REP: PARTY_COLORS[REP]}, hover_name="county_name",
                labels={"median_income": "Median household income (USD, ACS)", "margin_pct": "Margin D − R (pts)",
                        "winner_party": "Winner"},
            )
            fig.update_layout(height=420, margin=dict(l=0, r=0, t=10, b=0))
            st.plotly_chart(fig, use_container_width=True)
            st.caption(f"Demographics: ACS 5-year vintage {int(with_census['acs_year'].max())}, the same for every "
                       "election year (dim_county holds the latest vintage).")
        st.dataframe(counties, hide_index=True, use_container_width=True)
