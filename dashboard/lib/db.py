"""PostgreSQL access for the dashboard: read-only role, read-only sessions, cached queries.

The dashboard never reads Delta files: PostgreSQL is the serving layer (guide,
section 14). Failures never reach the page as a traceback: they become a
DataUnavailable with a short, actionable message (lib/ui.py shows it).
"""
from __future__ import annotations

import os

import pandas as pd
import sqlalchemy as sa
import streamlit as st

REFRESH_SECONDS = max(5, int(os.getenv("DASHBOARD_REFRESH_SECONDS", "15")))

# PostgreSQL error codes we explain to the user
_UNDEFINED_TABLE, _INSUFFICIENT_PRIVILEGE = "42P01", "42501"


class DataUnavailable(Exception):
    """Expected situation (database not up yet, table not published yet...): not a bug."""

    def __init__(self, message: str, hint: str = ""):
        super().__init__(message)
        self.message, self.hint = message, hint


def database_url() -> sa.engine.URL:
    return sa.engine.URL.create(
        "postgresql+psycopg2",
        username=os.getenv("DASHBOARD_DB_USER", ""),
        password=os.getenv("DASHBOARD_DB_PASSWORD", ""),
        host=os.getenv("DASHBOARD_DB_HOST", "postgres"),       # the Compose service name, not localhost
        port=int(os.getenv("DASHBOARD_DB_PORT", "5432")),
        database=os.getenv("DASHBOARD_DB_NAME", "elections_dw"),
    )


@st.cache_resource(show_spinner=False)
def engine() -> sa.Engine:
    return sa.create_engine(
        database_url(),
        pool_size=3, max_overflow=2, pool_pre_ping=True, pool_recycle=1800,
        connect_args={
            "connect_timeout": 5,
            "application_name": "streamlit-dashboard",
            # belt and braces: even a buggy query cannot write, nor run for long
            "options": "-c default_transaction_read_only=on -c statement_timeout=15000 -c TimeZone=UTC",
        },
    )


def explain(exc: Exception) -> DataUnavailable:
    """Turn a driver error into a message a user can act on (no SQL, no password)."""
    code = getattr(getattr(exc, "orig", None), "pgcode", None)
    if code == _UNDEFINED_TABLE:
        return DataUnavailable("A warehouse table or view does not exist yet.",
                               "Apply the migrations: make db-migrate (chunks 6 and 9).")
    if code == _INSUFFICIENT_PRIVILEGE:
        return DataUnavailable("The read-only role cannot read this object.",
                               "Check postgres/init/20-roles.sh and DASHBOARD_DB_USER in .env.")
    if isinstance(exc, sa.exc.OperationalError):
        return DataUnavailable("PostgreSQL is not reachable yet.",
                               "Start it with make up-core, then wait for (healthy). "
                               "Inside Docker the host is 'postgres', not 'localhost'.")
    return DataUnavailable("The warehouse query failed.", type(exc).__name__)


@st.cache_data(ttl=REFRESH_SECONDS, show_spinner=False, max_entries=200)
def query(sql: str, **params) -> pd.DataFrame:
    """Run one SELECT with bind parameters; cached for REFRESH_SECONDS (errors are not cached)."""
    try:
        with engine().connect() as conn:
            return pd.read_sql_query(sa.text(sql), conn, params=params)
    except sa.exc.SQLAlchemyError as exc:
        raise explain(exc) from None
