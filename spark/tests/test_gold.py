"""Unit tests of the Gold SQL (chunk 7) on tiny hand-made views (no MinIO).

    docker compose run --rm --no-deps spark python -m unittest discover -s tests -v

The SQL files read views with fixed names (silver_history_county, ...): the
tests create those views over a few rows and run the very same SQL files.
"""
import datetime as dt
import unittest

from lakehouse.gold import TRUTH_SCHEMA, register_reference
from lakehouse.session import create_local_spark
from lakehouse.sql import run_sql

T0 = dt.datetime(2020, 11, 3, 20, 0, 0)
HISTORY = ("election_year int, state_po string, county_fips string, county_name string, "
           "dem_votes long, rep_votes long, other_votes long, total_votes long")
VOTES = "election_year int, state_po string, dem_votes long, rep_votes long, other_votes long, total_votes long"
EVENTS = ("run_id string, election_year int, update_seq int, event_ts_parsed timestamp, state_po string, "
          "county_fips string, votes_dem long, votes_rep long, votes_other long, total_votes_counted long, "
          "expected_total_votes long, expected_reliable boolean")
LIVE_FINAL = ("run_id string, election_year int, state_po string, county_fips string, county_name string, "
              "final_update_seq int, dem_votes long, rep_votes long, other_votes long, total_counted long")


class Base(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = create_local_spark()
        register_reference(cls.spark)

    def view(self, name, rows, schema):
        self.spark.createDataFrame(rows, schema).createOrReplaceTempView(name)


class TestStateHistory(Base):
    def test_noncounty_units_added_and_flip_detected(self):
        self.view("silver_history_county", [(2016, "AZ", 100, 80, 20, 200), (2020, "AZ", 90, 100, 10, 200)], VOTES)
        self.view("silver_history_noncounty", [(2020, "AZ", 1, 2, 2, 5)], VOTES)
        rows = {r["election_year"]: r for r in run_sql(self.spark, "gold/state_history").collect()}
        az = rows[2020]
        self.assertEqual(az["total_votes"], 205)                 # 200 in counties + 5 outside
        self.assertEqual(az["votes_outside_counties"], 5)
        self.assertEqual(az["winner_party"], "REPUBLICAN")
        self.assertEqual(az["prev_winner_party"], "DEMOCRAT")
        self.assertTrue(az["flipped"])
        self.assertIsNone(rows[2016]["flipped"])                 # no previous election in the data


class TestStateLive(Base):
    def test_latest_snapshot_per_county_then_sum_never_add_snapshots(self):
        s = dt.timedelta(seconds=1)
        self.view("silver_live_events", [
            ("r1", 2020, 1, T0,          "DE", "10001", 60, 40, 0, 100, 160, True),
            ("r1", 2020, 2, T0 + 40 * s, "DE", "10001", 90, 60, 0, 150, 160, True),
            ("r1", 2020, 1, T0 + 10 * s, "DE", "10003", 30, 20, 0, 50, 55, True),
            ("r2", 2020, 1, T0,          "DE", "10001", 999, 0, 0, 999, None, False),   # another run
        ], EVENTS)
        self.view("silver_history_county", [
            (2020, "DE", "10001", "A", 1, 1, 0, 2), (2020, "DE", "10003", "B", 1, 1, 0, 2),
            (2020, "DE", "10005", "C", 0, 0, 0, 0)], HISTORY)        # zero-vote unit: not expected
        rows = (run_sql(self.spark, "gold/state_live", run_id="r1", snapshot_seconds=30)
                .orderBy("snapshot_ts").collect())
        self.assertEqual([r["snapshot_ts"] for r in rows], [T0, T0 + 30 * s, T0 + 60 * s])
        self.assertEqual([r["total_counted"] for r in rows], [100, 150, 200])   # never 250 or 300
        self.assertEqual([r["counties_reporting"] for r in rows], [1, 2, 2])
        # pct only once EVERY expected county reported with a reliable estimate (160 + 55)
        self.assertEqual([r["pct_reporting"] for r in rows], [None, 69.77, 93.02])
        self.assertEqual([r["is_final_snapshot"] for r in rows], [False, False, True])
        self.assertEqual(rows[-1]["leader"], "DEMOCRAT")
        self.assertEqual(rows[-1]["electoral_votes"], 3)

    def test_last_event_with_milliseconds_is_in_the_final_snapshot(self):
        """Regression (run video-20261129T163117): a last event at hh:mm:30.469 used to fall
        AFTER the end of the grid (unix_timestamp truncates to the second), so the final
        snapshot of Nevada missed one county update. The final snapshot = every last update."""
        s = dt.timedelta(seconds=1)
        last = T0 + 30 * s + dt.timedelta(milliseconds=469)
        self.view("silver_live_events", [
            ("r1", 2020, 1, T0 + 5 * s, "NV", "32003", 50, 40, 0, 90, None, False),
            ("r1", 2020, 1, T0 + 8 * s, "NV", "32013", 3, 2, 0, 5, None, False),
            ("r1", 2020, 2, last,       "NV", "32013", 4, 3, 0, 7, None, False),   # the late-in-second update
        ], EVENTS)
        self.view("silver_history_county", [
            (2020, "NV", "32003", "Clark", 1, 1, 0, 2), (2020, "NV", "32013", "Humboldt", 1, 1, 0, 2)], HISTORY)
        rows = run_sql(self.spark, "gold/state_live", run_id="r1", snapshot_seconds=30).orderBy("snapshot_ts").collect()
        final = [r for r in rows if r["is_final_snapshot"]]
        self.assertEqual(len(final), 1)
        self.assertGreaterEqual(final[0]["snapshot_ts"], last)
        self.assertEqual(final[0]["total_counted"], 97)                 # 90 + 7, not 90 + 5


class TestReconciliation(Base):
    def test_status_and_reason_of_every_gap(self):
        self.view("silver_history_county", [
            (2020, "DE", "10001", "X", 60, 40, 0, 100),
            (2020, "DE", "10003", "Y", 30, 20, 0, 50),
            (2020, "DE", "10005", "Z", 0, 0, 0, 0),
            (2020, "DE", "10007", "W", 5, 5, 0, 10),
            (2020, "DE", "10011", "U", 10, 10, 0, 20),
            (2020, "DE", "10013", "Q", 10, 10, 0, 20),
            (2020, "AZ", "04013", "Maricopa", 1, 1, 0, 2),          # not in this run: out of scope
        ], HISTORY)
        self.view("gold_county_live_final", [
            ("r1", 2020, "DE", "10001", "X", 3, 60, 40, 0, 100),
            ("r1", 2020, "DE", "10003", "Y", 1, 20, 10, 0, 30),
            ("r1", 2020, "DE", "10009", "V", 1, 1, 1, 0, 2),
            ("r1", 2020, "DE", "10011", "U", 2, 10, 9, 1, 20),
            ("r1", 2020, "DE", "10013", "Q", 2, 10, 8, 0, 18),
        ], LIVE_FINAL)
        self.view("sim_truth", [
            ("DE", "10001", "X", 60, 40, 0, 100, 3), ("DE", "10003", "Y", 30, 20, 0, 50, 4),
            ("DE", "10007", "W", 5, 5, 0, 10, 2), ("DE", "10009", "V", 1, 1, 0, 2, 1),
            ("DE", "10011", "U", 10, 9, 1, 20, 2), ("DE", "10013", "Q", 10, 10, 0, 20, 2),
        ], TRUTH_SCHEMA)
        county = run_sql(self.spark, "gold/reconciliation_county", run_id="r1")
        got = {r["county_fips"]: (r["status"], r["reason"]) for r in county.collect()}
        self.assertEqual(got, {
            "10001": ("MATCH", "exact"),
            "10003": ("MISMATCH", "live_not_final"),
            "10005": ("MISSING_LIVE", "zero_vote_county_not_simulated"),
            "10007": ("MISSING_LIVE", "live_not_received_yet"),
            "10009": ("MISSING_BATCH", "not_in_batch_silver"),
            "10011": ("MISMATCH", "batch_vs_simulator_rule_difference"),
            "10013": ("MISMATCH", "unexplained"),
        })
        self.assertEqual({r["county_fips"]: r["abs_diff"] for r in county.collect()}["10003"], 20)

        county.createOrReplaceTempView("gold_reconciliation_county")
        self.view("gold_state_history", [(2020, "DE", 1000, 10, "DEMOCRAT")],
                  "election_year int, state_po string, total_votes long, votes_outside_counties long, "
                  "winner_party string")
        de = run_sql(self.spark, "gold/reconciliation_state", run_id="r1").first()
        self.assertEqual(de["status"], "MISMATCH")
        self.assertEqual(de["counties_compared"], 7)
        self.assertIn("unexplained", de["reason"].split(","))
        self.assertEqual(de["batch_votes_outside_counties"], 10)


if __name__ == "__main__":
    unittest.main()
