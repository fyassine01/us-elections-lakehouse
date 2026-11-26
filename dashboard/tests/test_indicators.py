"""Unit tests of the business indicators (no database, no browser).

    docker compose run --rm --no-deps dashboard python -m unittest discover -s tests -v
"""
import datetime as dt
import unittest

import pandas as pd

from lib.indicators import (DEM, NOT_AVAILABLE, REP, electoral_votes_leading, fmt_age, fmt_pct_reporting,
                            live_kpis, margin_label, quality_rates, risk_band, state_table)

T0 = pd.Timestamp("2026-11-25 20:00:00", tz="UTC")


def latest(rows):
    cols = ["state_po", "state_name", "electoral_votes", "snapshot_ts", "dem_votes", "rep_votes", "other_votes",
            "total_counted", "expected_total", "expected_reliable", "pct_reporting", "counties_reporting",
            "counties_expected", "margin_pct", "leader", "last_event_ts"]
    return pd.DataFrame(rows, columns=cols)


ROWS = [
    # state, name, EV, snapshot, dem, rep, other, total, expected, reliable, pct, rep_c, exp_c, margin, leader, last
    ["PA", "Pennsylvania", 20, T0, 600, 400, 0, 1000, None, False, None, 30, 67, 20.0, DEM, T0],
    ["GA", "Georgia", 16, T0, 300, 500, 0, 800, 1000, True, 80.0, 159, 159, -25.0, REP, T0 - pd.Timedelta("1min")],
    ["AZ", "Arizona", 11, T0, 0, 0, 0, 0, None, False, None, 0, 15, None, None, None],
]


class TestIndicators(unittest.TestCase):
    def test_reporting_rate_only_when_reliable(self):
        self.assertEqual(fmt_pct_reporting(80.0, True), "80.0 %")
        self.assertEqual(fmt_pct_reporting(80.0, False), NOT_AVAILABLE)      # never an invented percentage
        self.assertEqual(fmt_pct_reporting(None, True), NOT_AVAILABLE)
        self.assertEqual(fmt_pct_reporting(float("nan"), True), NOT_AVAILABLE)

    def test_margin_label(self):
        self.assertEqual(margin_label(3.24), "D +3.2")
        self.assertEqual(margin_label(-1.06), "R +1.1")
        self.assertEqual(margin_label(0.01), "Tie")
        self.assertEqual(margin_label(None), "—")

    def test_kpis_add_states_not_snapshots(self):
        k = live_kpis(latest(ROWS))
        self.assertEqual((k.states_in_run, k.states_with_data, k.states_complete), (3, 2, 1))
        self.assertEqual(k.votes_counted, 1800)
        self.assertEqual(k.national_margin_pct, round((900 - 900) / 1800 * 100, 2))
        self.assertIsNone(k.pct_reporting)           # PA and AZ are not reliable -> no national rate
        self.assertEqual(k.last_event_ts, T0)

    def test_national_rate_when_every_state_is_reliable(self):
        k = live_kpis(latest([ROWS[1]]))
        self.assertEqual(k.pct_reporting, 80.0)

    def test_empty_run_gives_zero_kpis(self):
        k = live_kpis(latest([]))
        self.assertEqual((k.states_with_data, k.votes_counted, k.pct_reporting), (0, 0, None))

    def test_electoral_votes_of_states_led(self):
        self.assertEqual(electoral_votes_leading(latest(ROWS)), {DEM: 20, REP: 16, "no lead yet": 11})

    def test_state_table_shows_not_available(self):
        t = state_table(latest(ROWS))
        self.assertEqual(list(t["State"]), ["Pennsylvania", "Georgia", "Arizona"])    # by electoral votes
        self.assertEqual(list(t["Reporting rate"]), [NOT_AVAILABLE, "80.0 %", NOT_AVAILABLE])
        self.assertEqual(t.loc[2, "Counties reporting"], "0/15")

    def test_risk_band_and_quality_rates(self):
        self.assertEqual(risk_band(0.7, 0.5), "flip predicted")
        self.assertEqual(risk_band(0.3, 0.5), "watch")
        self.assertEqual(risk_band(0.1, None), "low")
        self.assertEqual(quality_rates(1000, 12, 30), {"rejected_pct": 1.2, "duplicate_pct": 3.0})
        self.assertEqual(quality_rates(0, 0, 0), {"rejected_pct": None, "duplicate_pct": None})

    def test_age(self):
        now = dt.datetime(2026, 11, 25, 20, 10, tzinfo=dt.timezone.utc)
        self.assertEqual(fmt_age(T0 + pd.Timedelta("9min") + pd.Timedelta("30s"), now), "30 s ago")
        self.assertEqual(fmt_age(T0, now), "10 min ago")
        self.assertEqual(fmt_age(None, now), "never")


if __name__ == "__main__":
    unittest.main()
