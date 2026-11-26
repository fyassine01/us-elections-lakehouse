"""Unit tests of the lakehouse exporter (no database, no network).

    docker compose run --rm --no-deps lakehouse-exporter python -m unittest discover -s tests -v
"""
import math
import unittest

from prometheus_client import CollectorRegistry, generate_latest

from lakehouse_exporter import SQL, Snapshot, families

NOW = 1_800_000_000.0


def sample(fams, name, **labels):
    for fam in fams:
        for s in fam.samples:
            if s.name == name and all(s.labels.get(k) == v for k, v in labels.items()):
                return s.value
    raise KeyError(f"{name} {labels}")


FULL = Snapshot(
    up=True, duration=0.2,
    freshness=[("dw.fact_state_live", NOW - 90, NOW - 100, 4000), ("gold.state_live", NOW - 30, None, None)],
    live_window=(1000, 950, 20, 30, 12),
    dq_totals=[("live_events", 5000, 4800, 80, 120)],
    gx=[("silver_live_current", True, 100.0, NOW - 3600), ("quarantine_negative_control", False, 40.0, NOW)],
    current_run=("swing2020", 2020, NOW - 60),
    live_now=(7, 12_345_678),
    reconciliation=("swing2020", 400, 396, 0, 7, 7),
    model=[("state_flip_classifier", "3", 204)],
)


class TestFamilies(unittest.TestCase):
    def test_freshness_age_is_computed_at_scrape_time(self):
        fams = families(FULL, now=NOW)
        self.assertEqual(sample(fams, "lakehouse_dataset_age_seconds", dataset="dw.fact_state_live"), 90)
        self.assertEqual(sample(fams, "lakehouse_dataset_rows", dataset="dw.fact_state_live"), 4000)
        with self.assertRaises(KeyError):        # no event time for gold.state_live: no sample, not a fake 0
            sample(fams, "lakehouse_dataset_last_event_timestamp_seconds", dataset="gold.state_live")

    def test_quality_and_reconciliation(self):
        fams = families(FULL, now=NOW)
        self.assertEqual(sample(fams, "lakehouse_live_events_window", outcome="quarantined"), 20)
        self.assertEqual(sample(fams, "lakehouse_live_events_window", outcome="duplicate"), 30)
        self.assertEqual(sample(fams, "lakehouse_gx_outcome_ok", suite="quarantine_negative_control"), 0)
        self.assertEqual(sample(fams, "lakehouse_reconciliation_unexplained_counties", run_id="swing2020"), 0)
        self.assertAlmostEqual(sample(fams, "lakehouse_reconciliation_counties_match_ratio", run_id="swing2020"), 0.99)
        self.assertEqual(sample(fams, "lakehouse_current_run_info", run_id="swing2020", election_year="2020"), 1)

    def test_database_down_still_exposes_up_zero(self):
        fams = families(Snapshot(up=False), now=NOW)
        self.assertEqual(sample(fams, "lakehouse_warehouse_up"), 0)
        self.assertEqual([s for f in fams if f.name == "lakehouse_dataset_age_seconds" for s in f.samples], [])

    def test_output_is_valid_prometheus_text(self):
        class Fixed:
            def collect(self):
                return families(FULL, now=NOW)
        registry = CollectorRegistry()
        registry.register(Fixed())
        text = generate_latest(registry).decode()
        self.assertIn('lakehouse_dataset_age_seconds{dataset="dw.fact_state_live"} 90.0', text)
        self.assertFalse(any(math.isinf(s.value) for f in families(FULL, now=NOW) for s in f.samples))

    def test_sql_is_read_only(self):
        for name, sql in SQL.items():
            self.assertRegex(sql.strip(), r"^SELECT\b", name)
            self.assertNotRegex(sql.upper(), r"\b(INSERT|UPDATE|DELETE|DROP|ALTER|CREATE|TRUNCATE)\b", name)


if __name__ == "__main__":
    unittest.main()
