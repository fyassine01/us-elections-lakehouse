"""Great Expectations 0.18 suites of the project (declarative, one function per suite).

Each suite = how to load a BOUNDED pandas DataFrame from Silver + which
expectations to declare on it. The quality *barrier* stays the distributed
Spark rules of chunk 5 (100 % of the rows decide what enters Silver); these
suites produce the human-readable validation reports (Data Docs) on data small
enough to fit in pandas:
  - Silver tables that are already aggregated (county x year: ~19k rows)
  - the live current state of ONE simulation run (<= ~3.2k rows)
  - an EXPLICITLY LIMITED, reproducible random sample of live events
  - a negative control: the quarantine, validated against the SAME event
    contract as the valid events, which MUST fail on every quarantined row
"""
from __future__ import annotations

import os
import warnings
from dataclasses import dataclass, field

# Before importing GX: no anonymous telemetry, no tqdm progress bars ("\r" lines
# that swallow the job's own log lines and pollute the Airflow logs of chunk 9).
os.environ.setdefault("GE_USAGE_STATS", "FALSE")
os.environ.setdefault("TQDM_DISABLE", "1")
# GX 0.18 announces its 1.x API with many Future/Deprecation warnings: harmless here.
warnings.filterwarnings("ignore", category=DeprecationWarning)
warnings.filterwarnings("ignore", category=FutureWarning)
from typing import Callable

import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse.config import SILVER, quarantine_path, table_path
from lakehouse.reference import ELECTION_YEARS, STATE_CODES, STATE_FIPS
from lakehouse.schemas import LIVE_EVENT_SCHEMA

MAX_ROWS = 200_000  # hard cap before any toPandas(): never convert a massive DataFrame
ROW_ID = "_row"     # stable row number, lets the negative control say WHICH row each expectation caught


@dataclass
class Suite:
    name: str                 # expectation suite name
    dataset: str              # logical dataset validated
    description: str
    load: Callable[..., tuple[pd.DataFrame, dict]]
    expectations: Callable[..., None]
    expect_success: bool = True   # False only for the negative control
    live: bool = False            # needs a simulation run id
    result_format: dict = field(default_factory=lambda: {"result_format": "SUMMARY"})


# ----------------------------------------------------------------- helpers
def quiet(context):
    """Turn off GX progress bars for this context (config side of TQDM_DISABLE)."""
    from great_expectations.data_context.types.base import ProgressBarsConfig
    context.variables.progress_bars = ProgressBarsConfig(globally=False, profilers=False,
                                                         metric_calculations=False)
    return context


def to_bounded_pandas(df: DataFrame, cap: int = MAX_ROWS) -> pd.DataFrame:
    """The safety net: refuse to send more than `cap` rows to pandas."""
    n = df.count()
    if n > cap:
        raise ValueError(f"{n:,} rows is above the GX cap of {cap:,}: validate an aggregate or a sample")
    return df.toPandas()


def add_derived(pdf: pd.DataFrame, total: str, parts: tuple[str, ...]) -> pd.DataFrame:
    """Columns GX cannot express with a built-in expectation, computed in pandas
    (independently of the Spark rules, so GX is a second opinion, not a copy):
      sum_gap         total - sum(parts)              expected {0}
      fips_state      first 2 digits of county_fips
      state_fips      FIPS of state_po (reference)    expected == fips_state
    """
    pdf = pdf.copy()
    pdf["sum_gap"] = pdf[total] - sum(pdf[p] for p in parts)
    pdf["fips_state"] = pdf["county_fips"].astype("string").str[:2]
    pdf["state_fips"] = pdf["state_po"].map(STATE_FIPS).astype("string")
    pdf[ROW_ID] = range(len(pdf))
    return pdf


def is_synthetic(pdf: pd.DataFrame) -> bool:
    return bool(pdf["_source"].astype(str).str.contains("synthetic", case=False).any())


def expect_geography(v) -> None:
    v.expect_column_values_to_not_be_null("county_fips")
    v.expect_column_values_to_match_regex("county_fips", r"^\d{5}$")
    v.expect_column_values_to_be_in_set("state_po", list(STATE_CODES))
    # county FIPS starts with the FIPS of its own state (e.g. 04013 -> AZ)
    v.expect_column_pair_values_to_be_equal("fips_state", "state_fips", ignore_row_if="either_value_is_missing")


# ----------------------------------------------------------------- history
def load_history(spark: SparkSession, **_) -> tuple[pd.DataFrame, dict]:
    df = (spark.read.format("delta").load(table_path(SILVER, "history_county"))
               .select("election_year", "state_po", "county_fips", "dem_votes", "rep_votes",
                       "other_votes", "total_votes", "medsl_totalvotes", "margin_pct", "mode_used", "_source")
               .withColumn("control_gap_pct",
                           F.when(F.col("medsl_totalvotes") > 0,
                                  F.abs(F.col("medsl_totalvotes") - F.col("total_votes"))
                                  / F.col("medsl_totalvotes") * 100)))
    pdf = add_derived(to_bounded_pandas(df), "total_votes", ("dem_votes", "rep_votes", "other_votes"))
    return pdf, {"synthetic": is_synthetic(pdf), "years": sorted(int(y) for y in pdf["election_year"].unique())}


def expect_history(v, meta: dict) -> None:
    if not meta.get("synthetic"):
        # ~3,150 county units per election (counties + Alaska districts), chunk 2 profiling
        v.expect_table_row_count_to_be_between(min_value=len(meta["years"]) * 2900,
                                               max_value=len(meta["years"]) * 3300)
    v.expect_column_values_to_be_in_set("election_year", list(ELECTION_YEARS))
    expect_geography(v)
    v.expect_compound_columns_to_be_unique(["election_year", "county_fips"])
    for col in ("dem_votes", "rep_votes", "other_votes", "total_votes"):
        v.expect_column_values_to_not_be_null(col)
        v.expect_column_values_to_be_between(col, min_value=0)
    v.expect_column_values_to_be_in_set("sum_gap", [0])                      # total = dem + rep + other
    v.expect_column_values_to_be_between("margin_pct", min_value=-100, max_value=100)
    v.expect_column_values_to_be_in_set("mode_used", ["TOTAL", "SUM_OF_MODES"])
    # MEDSL's own totalvotes is a CONTROL total: allowed to differ, rarely by more than 1 %
    v.expect_column_values_to_be_between("control_gap_pct", min_value=0, max_value=1, mostly=0.98)


# ------------------------------------------------------------------ census
def load_census(spark: SparkSession, **_) -> tuple[pd.DataFrame, dict]:
    df = (spark.read.format("delta").load(table_path(SILVER, "census_county"))
               .select("vintage", "county_fips", "state_po", "population", "median_income",
                       "pop_25plus", "bachelor_plus", "bachelor_rate", "_source"))
    pdf = add_derived(to_bounded_pandas(df), "population", ())   # sum_gap unused here
    return pdf, {"synthetic": is_synthetic(pdf), "vintages": sorted(int(x) for x in pdf["vintage"].unique())}


def expect_census(v, meta: dict) -> None:
    if not meta.get("synthetic"):
        n = len(meta["vintages"])   # ~3,140 counties + DC per ACS vintage (chunk 2 profiling)
        v.expect_table_row_count_to_be_between(min_value=n * 3100, max_value=n * 3250)
    expect_geography(v)
    v.expect_compound_columns_to_be_unique(["vintage", "county_fips"])
    v.expect_column_values_to_be_between("population", min_value=1)
    v.expect_column_pair_values_A_to_be_greater_than_B("population", "pop_25plus", or_equal=True,
                                                       ignore_row_if="either_value_is_missing")
    v.expect_column_pair_values_A_to_be_greater_than_B("pop_25plus", "bachelor_plus", or_equal=True,
                                                       ignore_row_if="either_value_is_missing")
    v.expect_column_values_to_be_between("bachelor_rate", min_value=0, max_value=1)
    v.expect_column_values_to_not_be_null("median_income", mostly=0.99)
    v.expect_column_values_to_be_between("median_income", min_value=10_000, max_value=250_000, mostly=0.995)


# -------------------------------------------------- the live event contract
EVENT_COLUMNS = ["event_id", "run_id", "election_year", "update_seq", "event_ts_parsed", "state_po",
                 "county_fips", "votes_dem", "votes_rep", "votes_other", "total_votes_counted",
                 "expected_total_votes", "expected_reliable", "pct_reporting", "is_simulated"]
VOTES = ("votes_dem", "votes_rep", "votes_other")


def expect_event_contract(v) -> None:
    """What a valid live update is. Valid events MUST pass it, quarantined events MUST fail it."""
    v.expect_column_values_to_not_be_null("event_id")
    v.expect_column_values_to_not_be_null("event_ts_parsed")
    v.expect_column_values_to_be_in_set("election_year", list(ELECTION_YEARS))
    v.expect_column_values_to_be_between("update_seq", min_value=1)
    expect_geography(v)
    for col in VOTES:
        v.expect_column_values_to_be_between(col, min_value=0)
    v.expect_column_values_to_be_in_set("sum_gap", [0])                      # counted = dem + rep + other
    v.expect_column_values_to_be_between("pct_reporting", min_value=0, max_value=100)
    # The proposal's rule: no percentage unless the expected total is reliable.
    # "!= True" also covers a NULL flag, exactly like the Spark rule (coalesce -> False).
    v.expect_column_values_to_be_null("pct_reporting", row_condition="expected_reliable != True",
                                      condition_parser="pandas")
    # Counted votes never exceed a RELIABLE expected total.
    v.expect_column_pair_values_A_to_be_greater_than_B(
        "expected_total_votes", "total_votes_counted", or_equal=True,
        ignore_row_if="either_value_is_missing",
        row_condition="expected_reliable == True", condition_parser="pandas")


def _events_pdf(df: DataFrame) -> pd.DataFrame:
    return add_derived(to_bounded_pandas(df), "total_votes_counted", VOTES)


# -------------------------------------------------------------- live state
def load_live_current(spark: SparkSession, run_id: str, **_) -> tuple[pd.DataFrame, dict]:
    df = (spark.read.format("delta").load(table_path(SILVER, "live_county_current"))
               .filter(F.col("run_id") == run_id).select(*EVENT_COLUMNS))
    return _events_pdf(df), {"run_id": run_id}


def expect_live_current(v, meta: dict) -> None:
    v.expect_table_row_count_to_be_between(min_value=1)
    expect_event_contract(v)
    # exactly one current snapshot per county of the run (the MERGE key of chunk 5)
    v.expect_compound_columns_to_be_unique(["run_id", "election_year", "county_fips"])
    v.expect_column_values_to_be_in_set("is_simulated", [True])


# ---------------------------------------------------- live events (sample)
def load_live_sample(spark: SparkSession, run_id: str, sample_size: int = 5000, **_) -> tuple[pd.DataFrame, dict]:
    df = (spark.read.format("delta").load(table_path(SILVER, "live_county_events"))
               .filter(F.col("run_id") == run_id)
               .select(*EVENT_COLUMNS, "kafka_offset")
               .orderBy(F.rand(seed=42)).limit(sample_size))   # explicit, reproducible bound
    return _events_pdf(df), {"run_id": run_id, "sample_size": sample_size}


def expect_live_sample(v, meta: dict) -> None:
    v.expect_table_row_count_to_be_between(min_value=1)
    expect_event_contract(v)
    v.expect_column_values_to_be_unique("event_id")                         # deduplication proof
    v.expect_column_values_to_be_between("kafka_offset", min_value=0)


# ------------------------------------------------- negative control (must fail)
def load_quarantine(spark: SparkSession, run_id: str, **_) -> tuple[pd.DataFrame, dict]:
    """Quarantined live events of the run, re-parsed from raw_json so that EVERY
    contract column is available (the quarantine only keeps a few typed columns)."""
    df = (spark.read.format("delta").load(quarantine_path("live_events"))
               .filter(F.col("run_id") == run_id)
               .withColumn("e", F.from_json("raw_json", LIVE_EVENT_SCHEMA))
               .select("e.*")                         # includes injected_fault (simulator label)
               .withColumn("event_ts_parsed", F.to_timestamp("event_ts"))
               .withColumn("state_po", F.upper(F.trim("state_po")))
               .select("injected_fault", *EVENT_COLUMNS))
    return _events_pdf(df), {"run_id": run_id}


def expect_quarantine(v, meta: dict) -> None:
    """The SAME contract as valid events. Every quarantined row must break at least
    one expectation (gx_validate.py checks that coverage row by row)."""
    v.expect_table_row_count_to_be_between(min_value=1)
    expect_event_contract(v)


SUITES = [
    Suite("silver_history_county", "silver.history_county",
          "Historical results per county and election (batch layer)", load_history, expect_history),
    Suite("silver_census_county", "silver.census_county",
          "Socio-economic indicators per county and ACS vintage", load_census, expect_census),
    Suite("silver_live_current", "silver.live_county_current",
          "Latest valid snapshot per county for one simulation run", load_live_current, expect_live_current,
          live=True),
    Suite("silver_live_events_sample", "silver.live_county_events",
          "Reproducible random sample of distinct valid live events", load_live_sample, expect_live_sample,
          live=True),
    Suite("quarantine_negative_control", "silver._quarantine.live_events",
          "Negative control: quarantined events must FAIL the event contract, every row caught",
          load_quarantine, expect_quarantine, expect_success=False, live=True,
          # COMPLETE + row ids: tells which quarantined rows each expectation caught
          result_format={"result_format": "COMPLETE", "unexpected_index_column_names": [ROW_ID],
                         "partial_unexpected_count": 20}),
]
SUITE_NAMES = [s.name for s in SUITES]
