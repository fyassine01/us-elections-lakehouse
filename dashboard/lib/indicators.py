"""Business indicators of the dashboard, as pure functions (no Streamlit, no database).

Everything the guide asks the dashboard to show (section 14) is computed
here from DataFrames read from PostgreSQL, so it can be unit-tested:
tests/test_indicators.py.

Rules carried over from the Gold layer (chunk 7):
  * vote counts of a snapshot are already "latest cumulative value per county,
    summed": they are added across STATES, never across snapshots;
  * pct_reporting is shown only when the expected total is reliable,
    otherwise the text "not available" (never an invented percentage).
"""
from __future__ import annotations

import datetime as dt
import math
from dataclasses import dataclass

import pandas as pd

NOT_AVAILABLE = "not available"
DEM, REP, TIE = "DEMOCRAT", "REPUBLICAN", "TIE"
PARTY_COLORS = {DEM: "#2166ac", REP: "#b2182b", TIE: "#7f7f7f", "OTHER": "#7f7f7f", None: "#d9d9d9"}
SIGNAL_TEXT = {
    "previous winner leading": "Previous winner leading",
    "other party leading": "Other party leading (possible flip)",
    "not reporting": "Not reporting yet",
}


def _missing(value) -> bool:
    return value is None or (isinstance(value, float) and math.isnan(value)) or value is pd.NA or value is pd.NaT


def fmt_int(value) -> str:
    return "—" if _missing(value) else f"{int(value):,}"


def fmt_pct_reporting(pct, reliable) -> str:
    """The guide's rule: a reporting rate only when the expected total is reliable."""
    if _missing(pct) or not bool(reliable):
        return NOT_AVAILABLE
    return f"{float(pct):.1f} %"


def margin_label(margin_pct) -> str:
    """margin_pct = (dem - rep) / total * 100  ->  'D +3.2' / 'R +1.1' / 'Tie' / '—'."""
    if _missing(margin_pct):
        return "—"
    m = float(margin_pct)
    if abs(m) < 0.05:
        return "Tie"
    return f"{'D' if m > 0 else 'R'} +{abs(m):.1f}"


def fmt_age(ts, now: dt.datetime | None = None) -> str:
    """'42 s ago', '7 min ago', '3 h ago' for a timezone-aware timestamp."""
    if _missing(ts):
        return "never"
    ts = pd.Timestamp(ts)
    if ts.tzinfo is None:
        ts = ts.tz_localize("UTC")
    now = pd.Timestamp(now or dt.datetime.now(dt.timezone.utc))
    seconds = max(0, int((now - ts).total_seconds()))
    if seconds < 120:
        return f"{seconds} s ago"
    if seconds < 7200:
        return f"{seconds // 60} min ago"
    return f"{seconds // 3600} h ago"


@dataclass(frozen=True)
class LiveKpis:
    states_in_run: int
    states_with_data: int
    states_complete: int
    votes_counted: int
    dem_votes: int
    rep_votes: int
    other_votes: int
    national_margin_pct: float | None
    pct_reporting: float | None          # None = not available
    last_event_ts: pd.Timestamp | None
    snapshot_ts: pd.Timestamp | None


def live_kpis(latest: pd.DataFrame) -> LiveKpis:
    """KPIs of one run from its latest snapshot per state (query LIVE_LATEST)."""
    if latest.empty:
        return LiveKpis(0, 0, 0, 0, 0, 0, 0, None, None, None, None)
    counted = int(latest["total_counted"].sum())
    dem, rep = int(latest["dem_votes"].sum()), int(latest["rep_votes"].sum())
    reliable = latest["expected_reliable"].fillna(False).astype(bool)
    # A national rate only if EVERY state of the run has a reliable expected total.
    pct = None
    if bool(reliable.all()) and latest["expected_total"].notna().all():
        expected = float(latest["expected_total"].sum())
        pct = round(counted / expected * 100, 1) if expected > 0 else None
    last_event = latest["last_event_ts"].dropna()
    return LiveKpis(
        states_in_run=int(len(latest)),
        states_with_data=int((latest["total_counted"] > 0).sum()),
        states_complete=int(reliable.sum()),
        votes_counted=counted,
        dem_votes=dem,
        rep_votes=rep,
        other_votes=int(latest["other_votes"].sum()),
        national_margin_pct=round((dem - rep) / counted * 100, 2) if counted else None,
        pct_reporting=pct,
        last_event_ts=last_event.max() if not last_event.empty else None,
        snapshot_ts=latest["snapshot_ts"].max(),
    )


def electoral_votes_leading(latest: pd.DataFrame) -> dict[str, int]:
    """Electoral votes of the states each party LEADS (winner-take-all; not a projection)."""
    out = {DEM: 0, REP: 0, "no lead yet": 0}
    for leader, ev in zip(latest.get("leader", []), latest.get("electoral_votes", [])):
        key = leader if leader in (DEM, REP) else "no lead yet"
        out[key] += int(ev)
    return out


def state_table(latest: pd.DataFrame) -> pd.DataFrame:
    """The 'results by state' table, with display columns only."""
    if latest.empty:
        return pd.DataFrame()
    t = latest.sort_values(["electoral_votes", "state_po"], ascending=[False, True])
    return pd.DataFrame({
        "State": t["state_name"],
        "EV": t["electoral_votes"].astype(int),
        "Leader": t["leader"].fillna("—").str.title(),
        "Margin": t["margin_pct"].map(margin_label),
        "Votes counted": t["total_counted"].astype("int64"),
        "Democrat": t["dem_votes"].astype("int64"),
        "Republican": t["rep_votes"].astype("int64"),
        "Counties reporting": [f"{int(r)}/{int(e)}" if not _missing(e) else f"{int(r)}/?"
                               for r, e in zip(t["counties_reporting"], t["counties_expected"])],
        "Reporting rate": [fmt_pct_reporting(p, ok) for p, ok in zip(t["pct_reporting"], t["expected_reliable"])],
        "Previous winner": (t["prev_winner_party"].fillna("—").str.title()
                            if "prev_winner_party" in t else pd.Series("—", index=t.index)),
        "Last event (UTC)": t["last_event_ts"],
    }).reset_index(drop=True)


def risk_band(probability, threshold) -> str:
    """Words for a flip probability (the threshold comes from the model, chunk 8)."""
    if _missing(probability):
        return "no score"
    p, thr = float(probability), (0.5 if _missing(threshold) else float(threshold))
    if p >= thr:
        return "flip predicted"
    if p >= thr / 2:
        return "watch"
    return "low"


def quality_rates(rows_in: int, quarantined: int, duplicates: int) -> dict[str, float | None]:
    """Rejection and duplicate rates (in % of received events)."""
    if not rows_in:
        return {"rejected_pct": None, "duplicate_pct": None}
    return {"rejected_pct": round(quarantined / rows_in * 100, 2),
            "duplicate_pct": round(duplicates / rows_in * 100, 2)}
