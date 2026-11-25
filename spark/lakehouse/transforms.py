"""Pure transformation functions of the Silver layer.

Every function takes and returns DataFrames, with no I/O, so it can be unit
tested on a few hand-made rows (spark/tests/test_rules.py). The jobs in
spark/jobs/ only read, call these functions, and write.
"""
from __future__ import annotations

from functools import reduce

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from lakehouse.reference import (CENSUS_SENTINELS, DEMOCRAT, DISTRICT_STATES, ELECTION_YEARS,
                                 FIPS_REMAP, OTHER, REPUBLICAN, STATE_CODES, STATE_FIPS)

# Built lazily inside functions: PySpark 3.5 requires an active SparkContext
# before F.lit / F.create_map can be called, so importing transforms before
# create_spark() must never touch the JVM.
def _state_fips_map() -> Column:
    return F.create_map(*[F.lit(x) for kv in STATE_FIPS.items() for x in kv])


def _fips_state_map() -> Column:
    return F.create_map(*[F.lit(x) for kv in STATE_FIPS.items() for x in reversed(kv)])


def _fips_remap_map() -> Column:
    return F.create_map(*[F.lit(x) for kv in FIPS_REMAP.items() for x in kv])


# ------------------------------------------------------------------ common helpers
def normalize_fips(col: Column) -> Column:
    """'1001' | '1001.0' | ' 01001 ' -> '01001'. Anything that is not 1-5 digits -> NULL."""
    s = F.regexp_replace(F.trim(col.cast("string")), r"\.0$", "")
    return F.when(s.rlike(r"^\d{1,5}$"), F.lpad(s, 5, "0"))


def remap_fips(col: Column) -> Column:
    """Historic county codes -> current code (see reference.FIPS_REMAP)."""
    return F.coalesce(_fips_remap_map()[col], col)


def party_group(col: Column) -> Column:
    return (F.when(col == DEMOCRAT, F.lit(DEMOCRAT))
             .when(col == REPUBLICAN, F.lit(REPUBLICAN))
             .otherwise(F.lit(OTHER)))


def margin_pct(dem: Column, rep: Column, total: Column) -> Column:
    """(dem - rep) / total * 100, NULL when total is 0."""
    return F.when(total > 0, F.round((dem - rep) / total * 100, 4))


# ============================================================== MEDSL history
def medsl_typed(bronze: DataFrame) -> DataFrame:
    """Typed view of the raw MEDSL rows (Bronze keeps everything as text)."""
    raw_fips = F.trim(F.col("county_fips"))
    return (bronze
            .withColumn("year_i", F.col("year").cast("int"))
            .withColumn("votes_l", F.col("candidatevotes").cast("double").cast("long"))
            .withColumn("medsl_total_l", F.col("totalvotes").cast("double").cast("long"))
            .withColumn("raw_fips", F.when(raw_fips.isin("", "NA"), None).otherwise(raw_fips))
            .withColumn("fips5_raw", normalize_fips(F.col("raw_fips")))
            .withColumn("fips5", remap_fips(F.col("fips5_raw")))
            .withColumn("state_po", F.upper(F.trim("state_po")))
            .withColumn("mode", F.upper(F.coalesce(F.trim("mode"), F.lit("TOTAL"))))
            .withColumn("party3", party_group(F.upper(F.trim("party")))))


def medsl_rules() -> dict[str, Column]:
    """Hard errors -> quarantine. (A missing or non-county FIPS is NOT an error:
    such rows are statewide/overseas/city units, kept apart for state totals.)"""
    return {
        "year_valid": F.col("year_i").isNotNull(),
        "office_president": F.col("office") == "US PRESIDENT",
        "state_valid": F.col("state_po").isin(*STATE_CODES),
        "votes_numeric": F.col("votes_l").isNotNull(),
        "votes_non_negative": F.col("votes_l").isNull() | (F.col("votes_l") >= 0),  # NULL: votes_numeric
        "fips_matches_state": F.col("fips5").isNull()
                              | (F.substring("fips5", 1, 2) == _state_fips_map()[F.col("state_po")]),
    }


def medsl_in_scope(df: DataFrame) -> DataFrame:
    """Rows outside the studied elections are not errors, just out of scope."""
    return df.filter(F.col("year_i").isin(*ELECTION_YEARS) | F.col("year_i").isNull())


def apply_mode_rule(df: DataFrame, unit_cols: list[str]) -> DataFrame:
    """Keep TOTAL rows when the unit has any; otherwise keep every mode (they are summed later).
    Never sum TOTAL and breakdown rows together (that would double count)."""
    w = Window.partitionBy(*unit_cols)
    return (df.withColumn("_unit_has_total", F.max((F.col("mode") == "TOTAL").cast("int")).over(w) == 1)
              .filter(~F.col("_unit_has_total") | (F.col("mode") == "TOTAL"))
              .withColumn("mode_used", F.when(F.col("_unit_has_total"), F.lit("TOTAL"))
                                        .otherwise(F.lit("SUM_OF_MODES")))
              .drop("_unit_has_total"))


def pivot_party_votes(df: DataFrame, group_cols: list[str]) -> DataFrame:
    """One row per unit with dem/rep/other votes and the recomputed total."""
    def votes_of(party: str) -> Column:
        return F.sum(F.when(F.col("party3") == party, F.col("votes_l")).otherwise(F.lit(0)))
    return (df.groupBy(*group_cols)
              .agg(votes_of(DEMOCRAT).alias("dem_votes"),
                   votes_of(REPUBLICAN).alias("rep_votes"),
                   votes_of(OTHER).alias("other_votes"),
                   F.max("medsl_total_l").alias("medsl_totalvotes"),
                   F.first("mode_used").alias("mode_used"),
                   F.countDistinct("mode").alias("n_modes"),
                   F.min("county_name").alias("county_name"))
              .withColumn("total_votes", F.col("dem_votes") + F.col("rep_votes") + F.col("other_votes"))
              .withColumn("margin_pct", margin_pct(F.col("dem_votes"), F.col("rep_votes"), F.col("total_votes"))))


def history_county(valid: DataFrame) -> DataFrame:
    """Silver history at county grain (FIPS = 5 digits), Alaska flagged as districts."""
    counties = valid.filter(F.col("fips5").isNotNull())
    keyed = (counties.drop("county_fips")
                     .withColumnRenamed("fips5", "county_fips")
                     .withColumnRenamed("year_i", "election_year"))
    unit = ["election_year", "state_po", "county_fips"]
    out = pivot_party_votes(apply_mode_rule(keyed, unit), unit)
    return (out
            .withColumn("unit_type", F.when(F.col("state_po").isin(*DISTRICT_STATES), F.lit("district"))
                                      .otherwise(F.lit("county")))
            .withColumn("is_county_equivalent", F.col("unit_type") == "county")
            .withColumn("county_name", F.initcap("county_name")))


def history_noncounty(valid: DataFrame) -> DataFrame:
    """Valid votes that belong to no county (statewide write-ins, overseas,
    city units such as Kansas City MO). Needed for exact STATE totals."""
    units = (valid.filter(F.col("fips5").isNull())
                  .withColumnRenamed("year_i", "election_year")
                  .withColumn("unit_name", F.coalesce(F.col("county_name"), F.lit("(no name)")))
                  .withColumn("raw_fips", F.coalesce(F.col("raw_fips"), F.lit("(none)"))))
    unit = ["election_year", "state_po", "unit_name", "raw_fips"]
    return pivot_party_votes(apply_mode_rule(units, unit), unit).drop("county_name")


# ================================================================ Census ACS
ACS_NUMERIC = {
    "B01003_001E": "population",
    "B19013_001E": "median_income",
    "B15003_001E": "pop_25plus",
    "B15003_022E": "edu_bachelor",
    "B15003_023E": "edu_master",
    "B15003_024E": "edu_professional",
    "B15003_025E": "edu_doctorate",
}


def census_typed(bronze: DataFrame) -> DataFrame:
    df = bronze
    for raw, name in ACS_NUMERIC.items():
        value = F.col(raw).cast("double")
        # Census annotation codes are flags, never values -> NULL
        df = df.withColumn(name, F.when(value.isin(*CENSUS_SENTINELS) | (value < 0), None).otherwise(value))
    fips_raw = F.concat(F.lpad(F.trim("state"), 2, "0"), F.lpad(F.trim("county"), 3, "0"))
    higher = reduce(lambda a, b: a + b, [F.col(c) for c in
                    ("edu_bachelor", "edu_master", "edu_professional", "edu_doctorate")])
    return (df
            .withColumn("vintage", F.col("vintage").cast("int"))
            .withColumn("county_fips_raw", fips_raw)
            .withColumn("county_fips", remap_fips(fips_raw))
            .withColumn("fips_remapped", F.col("county_fips") != F.col("county_fips_raw"))
            .withColumn("state_po", _fips_state_map()[F.lpad(F.trim("state"), 2, "0")])
            .withColumn("county_name", F.trim(F.split("NAME", ",").getItem(0)))
            .withColumn("population", F.col("population").cast("long"))
            .withColumn("pop_25plus", F.col("pop_25plus").cast("long"))
            .withColumn("bachelor_plus", higher.cast("long"))
            .withColumn("bachelor_rate",
                        F.when(F.col("pop_25plus") > 0, F.round(higher / F.col("pop_25plus"), 6))))


def census_rules() -> dict[str, Column]:
    return {
        "fips_format": F.col("county_fips").rlike(r"^\d{5}$"),
        "vintage_valid": F.col("vintage").isNotNull(),
        "population_present": F.col("population") > 0,
        "bachelor_rate_range": F.col("bachelor_rate").isNull() | F.col("bachelor_rate").between(0, 1),
    }


def census_in_scope(df: DataFrame) -> DataFrame:
    """50 states + DC only (Puerto Rico and island areas have no presidential vote)."""
    return df.filter(F.col("state_po").isNotNull())


def census_dedup_after_remap(df: DataFrame) -> DataFrame:
    """After remapping (e.g. Bedford city -> Bedford County), keep the ORIGINAL row of
    the target code: a median income cannot be summed, so the old unit is dropped."""
    w = Window.partitionBy("vintage", "county_fips").orderBy(F.col("fips_remapped").asc())
    return df.withColumn("_rk", F.row_number().over(w)).filter("_rk = 1").drop("_rk")


# ============================================================== live events
def live_rules() -> dict[str, Column]:
    """Business rules of a live update (tier 2; tier 1 = NiFi JSON schema)."""
    total = F.col("total_votes_counted")
    expected = F.col("expected_total_votes")
    pct = F.col("pct_reporting")
    reliable = F.coalesce(F.col("expected_reliable"), F.lit(False))
    return {
        "json_object": F.col("raw_json").rlike(r"(?s)^\s*\{.*\}\s*$"),
        "event_id_present": F.col("event_id").isNotNull() & (F.length("event_id") > 0),
        "event_ts_valid": F.col("event_ts_parsed").isNotNull(),
        "election_year_valid": F.col("election_year").isin(*ELECTION_YEARS),
        "update_seq_positive": F.col("update_seq") >= 1,
        "state_valid": F.col("state_po").isin(*STATE_CODES),
        "fips_format": F.col("county_fips").rlike(r"^\d{5}$"),
        "fips_matches_state": F.substring("county_fips", 1, 2) == _state_fips_map()[F.col("state_po")],
        "votes_non_negative": (F.col("votes_dem") >= 0) & (F.col("votes_rep") >= 0) & (F.col("votes_other") >= 0),
        "sum_consistent": total == F.col("votes_dem") + F.col("votes_rep") + F.col("votes_other"),
        # The proposal's rules on expected votes and pct_reporting, NULL-aware:
        "pct_range": pct.isNull() | pct.between(0, 100),
        "pct_requires_reliable_expected": pct.isNull() | (reliable & expected.isNotNull()),
        "within_expected": ~reliable | expected.isNull() | (total <= expected),
    }


def parse_live(bronze: DataFrame, schema) -> DataFrame:
    """raw_json -> typed columns (+ Kafka coordinates kept for lineage)."""
    parsed = bronze.withColumn("e", F.from_json("raw_json", schema))
    return (parsed.select("raw_json", "kafka_key", "kafka_topic", "kafka_partition", "kafka_offset",
                          "kafka_ts", "nifi_received_ts", "ingestion_ts", "e.*")
                  .withColumn("event_ts_parsed", F.to_timestamp("event_ts"))
                  .withColumn("state_po", F.upper(F.trim("state_po"))))


def dedup_events(valid: DataFrame) -> DataFrame:
    """One row per event_id: the first one received (lowest Kafka position)."""
    w = Window.partitionBy("event_id").orderBy("kafka_ts", "kafka_partition", "kafka_offset")
    return valid.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


LIVE_KEY = ["run_id", "election_year", "county_fips"]


def latest_per_county(events: DataFrame) -> DataFrame:
    """Latest CUMULATIVE snapshot per (run, election, county): highest update_seq wins
    (event time breaks ties). A late event with a lower seq never wins."""
    w = Window.partitionBy(*LIVE_KEY).orderBy(F.desc("update_seq"), F.desc("event_ts_parsed"))
    return events.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
