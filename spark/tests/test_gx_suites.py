"""Unit tests of the Great Expectations event contract (chunk 6), pandas only.

    docker compose run --rm --no-deps spark python -m unittest tests.test_gx_suites -v

No MinIO, no Spark job: an in-memory (ephemeral) GX context validates tiny
hand-made batches. Proves the contract (1) accepts a valid event and (2) catches
each of the 7 faults the simulator injects, with the expectation we claim.
"""
import copy
import unittest

# first: sets GE_USAGE_STATS / TQDM_DISABLE / warning filters before GX is imported
from lakehouse.gx_suites import (MAX_ROWS, VOTES, add_derived, expect_event_contract,  # isort: skip
                                 quiet, to_bounded_pandas)

import great_expectations as gx
import pandas as pd

VALID = {
    "event_id": "t-2020-04013-001", "run_id": "t", "election_year": 2020, "update_seq": 1,
    "event_ts_parsed": pd.Timestamp("2020-11-04T02:00:00Z"), "state_po": "AZ", "county_fips": "04013",
    "votes_dem": 600, "votes_rep": 300, "votes_other": 100, "total_votes_counted": 1000,
    "expected_total_votes": 2000, "expected_reliable": True, "pct_reporting": 50.0, "is_simulated": True,
}
UNRELIABLE = {**VALID, "event_id": "t-2020-04013-002", "update_seq": 2,
              "expected_total_votes": None, "expected_reliable": False, "pct_reporting": None}

# Same faults as producer/simulator.py corrupt(), and the expectation that must catch each one.
FAULTS = {
    "fips_short": ({"county_fips": "4013"}, "expect_column_values_to_match_regex"),
    "sum_mismatch": ({"total_votes_counted": 1042}, "expect_column_values_to_be_in_set"),
    "negative_votes": ({"votes_rep": -301}, "expect_column_values_to_be_between"),
    "pct_out_of_range": ({"pct_reporting": 137.5}, "expect_column_values_to_be_between"),
    "unknown_state": ({"state_po": "ZZ"}, "expect_column_values_to_be_in_set"),
    "missing_event_id": ({"event_id": None}, "expect_column_values_to_not_be_null"),
    "over_expected": ({"expected_total_votes": 999, "pct_reporting": 100.0},
                      "expect_column_pair_values_A_to_be_greater_than_B"),
    # not injected by the simulator, but part of the contract:
    "fips_other_state": ({"county_fips": "06037"}, "expect_column_pair_values_to_be_equal"),
    "pct_without_reliable_total": ({"expected_reliable": False, "expected_total_votes": None},
                                   "expect_column_values_to_be_null"),
}


def validate(rows: list[dict]):
    pdf = add_derived(pd.DataFrame(rows), "total_votes_counted", VOTES)
    context = quiet(gx.get_context(mode="ephemeral"))
    v = context.sources.add_pandas("t").read_dataframe(pdf, asset_name="events")
    expect_event_contract(v)
    return v.validate()


def failed_types(result) -> set[str]:
    # lower(): GX stores "expect_column_pair_values_A_to_be_greater_than_B" as "..._a_..._b"
    return {r.expectation_config.expectation_type.lower() for r in result.results if not r.success}


class TestEventContract(unittest.TestCase):
    def test_valid_events_pass(self):
        result = validate([VALID, UNRELIABLE])
        self.assertTrue(result.success, failed_types(result))
        self.assertGreaterEqual(result.statistics["evaluated_expectations"], 14)

    def test_each_fault_is_caught_by_its_expectation(self):
        for fault, (change, expectation) in FAULTS.items():
            with self.subTest(fault=fault):
                bad = {**copy.deepcopy(VALID), **change, "event_id": change.get("event_id", f"bad-{fault}")}
                result = validate([VALID, bad])
                self.assertFalse(result.success, f"{fault} was NOT caught")
                self.assertIn(expectation.lower(), failed_types(result))


class TestBound(unittest.TestCase):
    def test_cap_refuses_large_frames(self):
        class Fake:                         # quacks like a Spark DataFrame
            def count(self):
                return MAX_ROWS + 1

            def toPandas(self):
                raise AssertionError("must not be called")

        with self.assertRaisesRegex(ValueError, "above the GX cap"):
            to_bounded_pandas(Fake())


if __name__ == "__main__":
    unittest.main()
