"""Distributed data-quality rules (the quality barrier of the whole pipeline).

A rule is a name + a boolean Spark Column that is TRUE when the row is OK.
Rules are evaluated on every row, in parallel, by Spark (no pandas, no
collect): this scales to the full datasets. Great Expectations (chunk 6) only
produces readable reports on bounded data; it is not the barrier.

NULL handling: a rule that evaluates to NULL counts as FAILED. A rule that
must tolerate NULL says so explicitly (e.g. "pct IS NULL OR pct BETWEEN 0 AND 100").
"""
from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

FAILED_RULES = "dq_failed_rules"


def with_rule_results(df: DataFrame, rules: dict[str, Column]) -> DataFrame:
    """Add `dq_failed_rules`: the (possibly empty) array of rule names the row violates."""
    checks = [F.when(~F.coalesce(cond, F.lit(False)), F.lit(name)) for name, cond in rules.items()]
    return df.withColumn(FAILED_RULES, F.array_compact(F.array(*checks)))


def split_valid(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """(valid rows without the dq column, rejected rows with the dq column)."""
    valid = df.filter(F.size(FAILED_RULES) == 0).drop(FAILED_RULES)
    rejected = df.filter(F.size(FAILED_RULES) > 0)
    return valid, rejected


def rule_failure_counts(rejected: DataFrame) -> dict[str, int]:
    """{rule_name: number of rows violating it} in ONE distributed aggregation.
    A row breaking 2 rules counts once for each rule."""
    rows = (rejected.select(F.explode(FAILED_RULES).alias("rule"))
                    .groupBy("rule").count().collect())
    return {r["rule"]: int(r["count"]) for r in sorted(rows, key=lambda r: r["rule"])}


def add_quarantine_metadata(rejected: DataFrame, dataset: str, run_id: str) -> DataFrame:
    return (rejected
            .withColumn("_dq_dataset", F.lit(dataset))
            .withColumn("_dq_run_id", F.lit(run_id))
            .withColumn("_quarantined_ts", F.current_timestamp()))
