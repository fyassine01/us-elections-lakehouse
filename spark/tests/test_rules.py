"""Unit tests of the Silver rules on tiny hand-made datasets (no MinIO, no Kafka).

    docker compose run --rm --no-deps spark python -m unittest discover -s tests -v

Standard-library unittest: nothing to install in the image.
"""
import datetime as dt
import json
import unittest

from pyspark.sql import functions as F

from lakehouse import transforms as T
from lakehouse.quality import split_valid, with_rule_results
from lakehouse.schemas import LIVE_EVENT_SCHEMA
from lakehouse.session import create_local_spark

BRONZE_TEST_SCHEMA = ("raw_json string, kafka_key string, kafka_topic string, kafka_partition int, "
                      "kafka_offset long, kafka_ts timestamp, nifi_received_ts string, ingestion_ts timestamp")
MEDSL_COLS = ["year", "state", "state_po", "county_name", "county_fips", "office",
              "candidate", "party", "candidatevotes", "totalvotes", "version", "mode", "_source"]


def medsl_row(fips, party, votes, mode="TOTAL", state="AZ", year="2020", county="X", total="0"):
    return (year, "STATE", state, county, fips, "US PRESIDENT", "C", party, votes, total, "1", mode, "test")


class Base(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = create_local_spark()


class TestFips(Base):
    def test_normalize(self):
        df = self.spark.createDataFrame(
            [("1001",), ("1001.0",), (" 01001 ",), ("2938000",), (None,), ("NA",)], "f string")
        got = [r["n"] for r in df.select(T.normalize_fips(F.col("f")).alias("n")).collect()]
        self.assertEqual(got, ["01001", "01001", "01001", None, None, None])

    def test_remap(self):
        df = self.spark.createDataFrame([("46113",), ("51515",), ("04013",)], "f string")
        got = [r["n"] for r in df.select(T.remap_fips(F.col("f")).alias("n")).collect()]
        self.assertEqual(got, ["46102", "51019", "04013"])


class TestMedsl(Base):
    def silver(self, rows):
        bronze = self.spark.createDataFrame(rows, MEDSL_COLS)
        checked = with_rule_results(T.medsl_in_scope(T.medsl_typed(bronze)), T.medsl_rules())
        valid, rejected = split_valid(checked)
        return valid, rejected

    def test_mode_rule_total_wins_over_breakdown(self):
        rows = [medsl_row("4013", "DEMOCRAT", "100"), medsl_row("4013", "DEMOCRAT", "60", "ABSENTEE"),
                medsl_row("4013", "DEMOCRAT", "40", "ELECTION DAY")]
        valid, _ = self.silver(rows)
        out = T.history_county(valid).first()
        self.assertEqual(out["dem_votes"], 100)            # not 200
        self.assertEqual(out["mode_used"], "TOTAL")

    def test_mode_rule_sum_when_no_total(self):
        rows = [medsl_row("4015", "REPUBLICAN", "60", "ABSENTEE"),
                medsl_row("4015", "REPUBLICAN", "40", "ELECTION DAY"),
                medsl_row("4015", "GREEN", "5", "ABSENTEE")]
        valid, _ = self.silver(rows)
        out = T.history_county(valid).first()
        self.assertEqual((out["rep_votes"], out["other_votes"], out["total_votes"]), (100, 5, 105))
        self.assertEqual(out["mode_used"], "SUM_OF_MODES")

    def test_hard_errors_quarantined_noncounty_kept(self):
        rows = [medsl_row("4013", "DEMOCRAT", "-5"),                       # negative
                medsl_row("4013", "DEMOCRAT", "abc"),                      # not numeric
                medsl_row("6037", "DEMOCRAT", "10", state="AZ"),           # FIPS of CA in AZ
                medsl_row("2938000", "DEMOCRAT", "10", state="MO"),        # Kansas City: non-county
                medsl_row("NA", "DEMOCRAT", "7", state="MO")]              # statewide write-in
        valid, rejected = self.silver(rows)
        rules = sorted(r for row in rejected.collect() for r in row["dq_failed_rules"])
        self.assertEqual(rules, ["fips_matches_state", "votes_non_negative", "votes_numeric"])
        self.assertEqual(T.history_county(valid).count(), 0)
        units = T.history_noncounty(valid)
        self.assertEqual(units.agg(F.sum("total_votes")).first()[0], 17)

    def test_bedford_city_merged(self):
        rows = [medsl_row("51019", "DEMOCRAT", "100", state="VA", year="2008"),
                medsl_row("51515", "DEMOCRAT", "20", state="VA", year="2008")]
        valid, _ = self.silver(rows)
        out = T.history_county(valid).collect()
        self.assertEqual([(r["county_fips"], r["dem_votes"]) for r in out], [("51019", 120)])


class TestCensus(Base):
    def test_sentinels_scope_and_rate(self):
        cols = ["vintage", "NAME", "B01003_001E", "B19013_001E", "B15003_001E", "B15003_022E",
                "B15003_023E", "B15003_024E", "B15003_025E", "state", "county"]
        rows = [("2020", "Maricopa County, Arizona", "4000000", "-666666666", "1000", "200", "80", "15", "5", "04", "013"),
                ("2020", "San Juan Municipio, Puerto Rico", "300000", "20000", "100", "10", "1", "1", "1", "72", "127")]
        typed = T.census_typed(self.spark.createDataFrame(rows, cols))
        scoped = T.census_in_scope(typed).collect()
        self.assertEqual(len(scoped), 1)                                    # PR out of scope
        az = scoped[0]
        self.assertIsNone(az["median_income"])                              # sentinel -> NULL
        self.assertAlmostEqual(az["bachelor_rate"], 0.3)                     # 300 / 1000
        self.assertEqual((az["county_fips"], az["state_po"], az["county_name"]),
                         ("04013", "AZ", "Maricopa County"))


def live_event(**overrides):
    base = {"run_id": "t", "event_id": "t-2020-04013-001", "event_ts": "2026-11-10T12:00:00.000Z",
            "election_year": 2020, "update_seq": 1, "state_po": "AZ", "county_fips": "04013",
            "county_name": "Maricopa", "votes_dem": 100, "votes_rep": 90, "votes_other": 10,
            "total_votes_counted": 200, "expected_total_votes": 1000, "expected_reliable": True,
            "pct_reporting": 20.0, "source": "test", "is_simulated": True}
    base.update(overrides)
    return base


class TestLive(Base):
    def bronze(self, payloads):
        ts = dt.datetime(2026, 11, 10, 12, 0, 0)
        rows = [(p if isinstance(p, str) else json.dumps(p), "k", "t", 0, i,
                 ts + dt.timedelta(seconds=i), None, ts) for i, p in enumerate(payloads)]
        return self.spark.createDataFrame(rows, BRONZE_TEST_SCHEMA)

    def check(self, payloads):
        parsed = T.parse_live(self.bronze(payloads), LIVE_EVENT_SCHEMA)
        return split_valid(with_rule_results(parsed, T.live_rules()))

    def test_valid_and_not_available_pct(self):
        valid, rejected = self.check([
            live_event(),
            live_event(event_id="b", expected_total_votes=None, expected_reliable=False, pct_reporting=None)])
        self.assertEqual((valid.count(), rejected.count()), (2, 0))

    def test_each_corruption_is_caught_by_its_rule(self):
        cases = {
            "fips_format": live_event(event_id="1", county_fips="4013"),
            "sum_consistent": live_event(event_id="2", total_votes_counted=999),
            "votes_non_negative": live_event(event_id="3", votes_rep=-1, total_votes_counted=109),
            "pct_range": live_event(event_id="4", pct_reporting=130.0),
            "state_valid": live_event(event_id="5", state_po="ZZ"),
            "event_id_present": live_event(event_id=None),
            "within_expected": live_event(event_id="7", expected_total_votes=150, pct_reporting=100.0),
            "pct_requires_reliable_expected": live_event(event_id="8", expected_reliable=False),
        }
        _, rejected = self.check(list(cases.values()))
        failed = {r["county_fips"] + "|" + str(r["event_id"]): set(r["dq_failed_rules"]) for r in rejected.collect()}
        self.assertEqual(len(failed), len(cases))
        for rule, payload in cases.items():
            key = payload["county_fips"] + "|" + str(payload["event_id"])
            self.assertIn(rule, failed[key], f"{rule} not detected")

    def test_malformed_json_rejected(self):
        _, rejected = self.check(['{"event_id": "x", "votes_dem": 1,,'])
        self.assertIn("json_object", rejected.first()["dq_failed_rules"])

    def test_dedup_and_latest_snapshot_never_sums(self):
        e1 = live_event(event_id="s1", update_seq=1, votes_dem=100, votes_rep=90, votes_other=10, total_votes_counted=200)
        e2 = live_event(event_id="s2", update_seq=2, votes_dem=300, votes_rep=250, votes_other=50,
                        total_votes_counted=600, pct_reporting=60.0)
        # order of arrival: s2, duplicate of s2, then LATE s1
        valid, _ = self.check([e2, e2, e1])
        unique = T.dedup_events(valid)
        self.assertEqual(unique.count(), 2)                     # duplicate removed
        latest = T.latest_per_county(unique).collect()
        self.assertEqual(len(latest), 1)
        self.assertEqual(latest[0]["update_seq"], 2)              # late seq 1 does not win
        self.assertEqual(latest[0]["total_votes_counted"], 600)   # not 800 (no sum)


if __name__ == "__main__":
    unittest.main()
