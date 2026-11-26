"""US Elections Lakehouse: Streamlit dashboard (chunk 10, test T16).

    docker compose up -d dashboard        ->  http://localhost:8501

Reads the PostgreSQL warehouse only (schema dw), with the read-only role.
This file is the entry point: shared layout (banner, sidebar) and navigation.
"""
import streamlit as st

st.set_page_config(page_title="US Elections Lakehouse", page_icon="🗳️", layout="wide")

from lib.db import REFRESH_SECONDS  # noqa: E402  (after set_page_config)
from lib.ui import pick_run, simulated_banner  # noqa: E402

pages = [
    st.Page("views/live.py", title="Election night (live)", icon="📡", default=True),
    st.Page("views/swing.py", title="Swing states and model", icon="🎯"),
    st.Page("views/history.py", title="History 2000–2020", icon="📜"),
    st.Page("views/quality.py", title="Data quality and freshness", icon="🧪"),
]
navigation = st.navigation(pages)

simulated_banner()
st.session_state["run"] = pick_run()
st.sidebar.caption(
    f"Source: PostgreSQL `elections_dw` (read-only role). Data cached {REFRESH_SECONDS} s. "
    "Times are UTC."
)

navigation.run()
