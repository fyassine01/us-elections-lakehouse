"""Run the Spark SQL files of spark/sql/ (the Gold layer is written in SQL).

    df = run_sql(spark, "gold/state_live", run_id="swing2020", snapshot_seconds=30)

Values are passed as Spark NAMED PARAMETER MARKERS (:run_id), never pasted
into the SQL text: a run id cannot inject SQL, and the same file is reused
for every run. Spark >= 3.4 binds them through spark.sql(text, args={...}).
"""
from __future__ import annotations

import pathlib
import re

from pyspark.sql import DataFrame, SparkSession

SQL_DIR = pathlib.Path(__file__).resolve().parent.parent / "sql"
_COMMENT = re.compile(r"--[^\n]*")
_MARKER = re.compile(r"(?<![:\w]):([A-Za-z_]\w*)")


def load_sql(name: str) -> str:
    """Text of spark/sql/<name>.sql, without the trailing semicolon."""
    path = SQL_DIR / f"{name}.sql"
    if not path.is_file():
        raise FileNotFoundError(f"SQL file not found: {path}")
    return path.read_text(encoding="utf-8").strip().rstrip(";").strip()


def markers(text: str) -> set[str]:
    """Named parameters used by a query (comments ignored)."""
    return set(_MARKER.findall(_COMMENT.sub("", text)))


def run_sql(spark: SparkSession, name: str, **params) -> DataFrame:
    text = load_sql(name)
    needed = markers(text)
    missing = needed - params.keys()
    if missing:
        raise ValueError(f"{name}.sql needs parameter(s) {sorted(missing)}")
    args = {k: v for k, v in params.items() if k in needed}
    return spark.sql(text, args=args) if args else spark.sql(text)


def list_queries(folder: str) -> list[str]:
    """Names of the .sql files of a sub-folder, e.g. list_queries('analytics')."""
    return sorted(p.stem for p in (SQL_DIR / folder).glob("*.sql"))
