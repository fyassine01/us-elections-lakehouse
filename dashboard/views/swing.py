"""Swing states: the model's flip probability next to what the live count shows (chunk 8)."""
import plotly.express as px
import streamlit as st

from lib import queries
from lib.indicators import SIGNAL_TEXT, margin_label, risk_band
from lib.ui import current_run, safe_query, show, tidy, waiting

st.title("Swing states and the flip model")
st.info(
    "**Experimental model, for demonstration.** The probability is the MLlib model's "
    "**pre-election** risk that a state changes party compared with the previous election "
    "(features from earlier elections only). It does not move during the night: the model has "
    "never seen partial counts. The *live signal* column says what the count shows now.",
    icon="🧪",
)

run = current_run()
if run is None:
    waiting("no simulation run has been published yet, so there is nothing to score.")
else:
    scores = safe_query(queries.SWING_LATEST, "the live predictions could not be read", run_id=run["run_id"])
    if scores is not None and scores.empty:
        waiting(f"run {run['run_id']} has no prediction yet.",
                "Train the model once (Airflow batch_pipeline, or make train), then score the run "
                "(refresh_serving, or make predict-live).")
    elif scores is not None:
        top = scores.iloc[0]
        c = st.columns(4)
        c[0].metric("States scored", len(scores))
        c[1].metric("Flip predicted", int(scores["predicted_flip"].fillna(0).sum()))
        c[2].metric("Other party leading now", int((scores["live_signal"] == "other party leading").sum()))
        c[3].metric("Model version", f"v{top['model_version']}",
                    help=f"{top['model_name']} · MLflow run {top['mlflow_run_id']} · "
                         f"decision threshold {float(top['threshold']):.2f}")

        view = scores.sort_values("flip_probability", ascending=False)
        st.dataframe(
            {
                "State": view["state_name"],
                "EV": view["electoral_votes"],
                "Flip probability": view["flip_probability"],
                "Risk": [risk_band(p, t) for p, t in zip(view["flip_probability"], view["threshold"])],
                "Previous winner": view["prev_winner_party"].fillna("—").str.title(),
                "Leading now": view["live_leader"].fillna("—").str.title(),
                "Live margin": view["live_margin_pct"].map(margin_label),
                "Counties reporting %": view["counties_reporting_pct"],
                "Live signal": view["live_signal"].map(SIGNAL_TEXT).fillna(view["live_signal"]),
            },
            hide_index=True, use_container_width=True,
            column_config={
                "Flip probability": st.column_config.ProgressColumn(min_value=0.0, max_value=1.0, format="%.2f"),
                "Counties reporting %": st.column_config.NumberColumn(format="%.0f %%"),
            },
        )
        fig = px.scatter(
            scores, x="flip_probability", y="live_margin_pct", size="electoral_votes", color="live_signal",
            text="state_po", range_x=(0, 1),
            labels={"flip_probability": "Pre-election flip probability", "live_margin_pct": "Live margin D − R (pts)",
                    "live_signal": "Live signal"},
        )
        fig.add_hline(y=0, line_dash="dot", line_color="grey")
        fig.update_traces(textposition="middle right")
        fig.update_layout(height=420, margin=dict(l=0, r=0, t=10, b=0))
        show(fig)
        st.caption(f"Scored at {top['scored_at']} UTC (latest snapshot scored: {scores['snapshot_ts'].max()}).")

st.subheader("How the model did on the held-out election")
history = safe_query(queries.FLIP_SCORES, "the model's historical scores could not be read")
if history is not None and history.empty:
    waiting("no historical score published yet.", "Run the Airflow DAG batch_pipeline (or make train, then "
                                                  "make publish-dw scope=batch).")
elif history is not None:
    test = history[history["split"] == "test"]
    if test.empty:
        waiting("the published scores have no test year.")
    else:
        year = int(test["election_year"].max())
        t = test[test["election_year"] == year]
        tp = int(((t["predicted_flip"] == 1) & (t["actual_flipped"] == 1)).sum())
        fp = int(((t["predicted_flip"] == 1) & (t["actual_flipped"] == 0)).sum())
        fn = int(((t["predicted_flip"] == 0) & (t["actual_flipped"] == 1)).sum())
        c = st.columns(4)
        c[0].metric(f"Real flips in {year}", int(t["actual_flipped"].sum()))
        c[1].metric("Caught", tp)
        c[2].metric("False alarms", fp)
        c[3].metric("Missed", fn)
        st.caption("Only a handful of states flip per election, so one state more or less changes every rate "
                   "a lot. Read these numbers as a demonstration of the pipeline, not as a forecast.")
        st.caption(f"The decision threshold (see the Model version tooltip above) is chosen on the validation "
                   f"years to maximise F1, never on {year}: flips are rare, so 0.5 would almost never predict one.")
        shown = t.sort_values("flip_probability", ascending=False).head(15)
        yes_no = {1: "Yes", 0: "No"}
        st.dataframe(
            tidy(shown[["state_name", "flip_probability", "predicted_flip", "actual_flipped"]].assign(
                predicted_flip=shown["predicted_flip"].map(yes_no),
                actual_flipped=shown["actual_flipped"].map(yes_no)),
                {"state_name": "State", "flip_probability": "Flip probability",
                 "predicted_flip": "Predicted flip", "actual_flipped": "Actually flipped"}),
            hide_index=True, use_container_width=True,
            column_config={"Flip probability": st.column_config.ProgressColumn(
                min_value=0.0, max_value=1.0, format="%.2f")})
