"""Gold layer helpers: register the inputs as Spark SQL views, write Gold tables.

The Gold transformations themselves are SQL files (spark/sql/gold/*.sql). They
read TEMPORARY VIEWS with fixed names, so the same SQL runs on the real lake
(views over Delta tables on MinIO) and in the unit tests (views over a few
hand-made rows):

    silver_history_county     silver_history_noncounty   silver_census_county
    silver_live_events        silver_live_current        ref_state
    gold_<table>              sim_truth (simulator ground truth of one run)
"""
from __future__ import annotations

import csv
import json
import pathlib
import re

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse.config import GOLD, SILVER, table_path
from lakehouse.reference import STATE_FIPS, STATE_INFO

SILVER_VIEWS = {
    "silver_history_county": "history_county",
    "silver_history_noncounty": "history_noncounty",
    "silver_census_county": "census_county",
    "silver_live_events": "live_county_events",
    "silver_live_current": "live_county_current",
}

TRUTH_SCHEMA = ("state_po string, county_fips string, county_name string, truth_dem long, "
                "truth_rep long, truth_other long, truth_total long, n_updates int")

_RUN_ID = re.compile(r"^[A-Za-z0-9_.-]{1,80}$")


def check_run_id(run_id: str) -> str:
    """Run ids end up in a Delta replaceWhere predicate: accept a strict charset only."""
    if not run_id or not _RUN_ID.match(run_id):
        raise ValueError(f"Invalid run id {run_id!r} (allowed: letters, digits, _ . -)")
    return run_id


def is_delta(spark: SparkSession, path: str) -> bool:
    return DeltaTable.isDeltaTable(spark, path)


def register_silver(spark: SparkSession, views: list[str]) -> list[str]:
    """Create the requested silver_* views. Returns the views whose table is missing."""
    missing = []
    for view in views:
        path = table_path(SILVER, SILVER_VIEWS[view])
        if is_delta(spark, path):
            spark.read.format("delta").load(path).createOrReplaceTempView(view)
        else:
            missing.append(view)
    return missing


def register_gold(spark: SparkSession, tables: list[str]) -> list[str]:
    """Create gold_<table> views over the Gold Delta tables. Returns the missing ones."""
    missing = []
    for table in tables:
        path = table_path(GOLD, table)
        if is_delta(spark, path):
            spark.read.format("delta").load(path).createOrReplaceTempView(f"gold_{table}")
        else:
            missing.append(table)
    return missing


def register_reference(spark: SparkSession) -> None:
    rows = [(po, STATE_FIPS[po], name, region, ev) for po, (name, region, ev) in sorted(STATE_INFO.items())]
    (spark.createDataFrame(rows, "state_po string, state_fips string, state_name string, "
                                 "census_region string, electoral_votes int")
          .createOrReplaceTempView("ref_state"))


def simulator_dir(data_dir: str, run_id: str) -> pathlib.Path:
    return pathlib.Path(data_dir) / "export" / "simulator" / check_run_id(run_id)


def register_truth(spark: SparkSession, data_dir: str, run_id: str) -> dict | None:
    """sim_truth view from data/export/simulator/<run_id>/truth.csv (written by the
    producer, chunk 4) and the run manifest. Both are small: read on the driver.
    Without them the view is empty and reconciliation says 'no_truth_file'."""
    run_dir = simulator_dir(data_dir, run_id)
    rows = []
    truth = run_dir / "truth.csv"
    if truth.is_file():
        with truth.open(newline="", encoding="utf-8") as fh:
            for r in csv.DictReader(fh):
                rows.append((r["state_po"], r["fips"], r["name"], int(r["dem"]), int(r["rep"]),
                             int(r["oth"]), int(r["total"]), int(r["n_updates"])))
    spark.createDataFrame(rows, TRUTH_SCHEMA).createOrReplaceTempView("sim_truth")
    manifest = run_dir / "manifest.json"
    return json.loads(manifest.read_text(encoding="utf-8")) if manifest.is_file() else None


def write_gold(df: DataFrame, table: str, partition_by: list[str] | None = None) -> str:
    """Full recompute of a batch Gold table (overwrite; Delta keeps old versions)."""
    path = table_path(GOLD, table)
    writer = (df.withColumn("_gold_ts", F.current_timestamp())
                .write.format("delta").mode("overwrite").option("overwriteSchema", "true"))
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.save(path)
    return path


def replace_run(spark: SparkSession, df: DataFrame, table: str, run_id: str) -> str:
    """Replace ONLY the rows of one simulation run (idempotent re-computation).
    Other runs stay untouched; Delta checks that every written row matches."""
    path = table_path(GOLD, table)
    out = df.withColumn("_gold_ts", F.current_timestamp())
    if not is_delta(spark, path):
        out.write.format("delta").mode("overwrite").partitionBy("run_id").save(path)
    else:
        (out.write.format("delta").mode("overwrite")
            .option("replaceWhere", f"run_id = '{check_run_id(run_id)}'")
            .option("mergeSchema", "true")
            .save(path))
    return path


def read_run(spark: SparkSession, table: str, run_id: str) -> DataFrame:
    """Read back what was just written (a stable snapshot, even while Silver keeps changing)."""
    return spark.read.format("delta").load(table_path(GOLD, table)).filter(F.col("run_id") == run_id)


def latest_live_run(spark: SparkSession) -> str | None:
    """Most recently updated simulation run in Silver."""
    path = table_path(SILVER, "live_county_current")
    if not is_delta(spark, path):
        return None
    row = (spark.read.format("delta").load(path)
                .filter(F.col("run_id").isNotNull())
                .groupBy("run_id")
                .agg(F.max("_silver_ts").alias("ts"), F.max("kafka_ts").alias("kts"))
                .orderBy(F.desc("ts"), F.desc("kts")).first())
    return row["run_id"] if row else None


def table_version(spark: SparkSession, layer: str, table: str) -> int | None:
    """Current Delta version (used by the watch mode to skip unchanged inputs)."""
    path = table_path(layer, table)
    if not is_delta(spark, path):
        return None
    return int(DeltaTable.forPath(spark, path).history(1).first()["version"])
