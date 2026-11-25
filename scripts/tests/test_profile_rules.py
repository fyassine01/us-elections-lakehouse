"""Unit tests of the cleaning rules that chunk 5 will apply in Spark.

Run:  docker compose run --rm --no-deps spark \
          python -m pytest -q -p no:cacheprovider /scripts/tests
"""
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import generate_synthetic  # noqa: E402
import profile_sources as ps  # noqa: E402
from lakehouse.reference import ELECTION_YEARS, STATE_FIPS  # noqa: E402


def test_reference_copies_stay_equal():
    """profile_sources.py copies reference.py: they must never drift."""
    assert ps.STATE_FIPS == STATE_FIPS
    assert ps.PROJECT_YEARS == ELECTION_YEARS
    assert {po: f for po, (_, f) in generate_synthetic.STATES.items()} == STATE_FIPS


def test_normalize_fips_pads_and_flags():
    raw = pd.Series(["1001", "1001.0", " 01001 ", "6037", "2938000", None, "AK-01"])
    got = ps.normalize_fips(raw).tolist()
    assert got[:4] == ["01001", "01001", "01001", "06037"]
    assert got[4] == "2938000"            # 7-digit city code: left as-is (quarantine)
    assert pd.isna(got[5])
    assert got[6] == "AK-01"
    assert ps.is_fips5(ps.normalize_fips(raw)).tolist() == [True, True, True, True, False, False, False]


def _rows(*rows):
    df = pd.DataFrame(rows, columns=["year", "state_po", "fips5", "candidate", "party", "mode",
                                     "candidatevotes_n"])
    return df


def test_mode_rule_total_wins_over_breakdown():
    df = _rows(("2020", "GA", "13001", "A", "DEMOCRAT", "TOTAL", 100),
               ("2020", "GA", "13001", "A", "DEMOCRAT", "ABSENTEE", 40),
               ("2020", "GA", "13001", "A", "DEMOCRAT", "ELECTION DAY", 60))
    out = ps.collapse_modes(df)
    assert out["candidatevotes"].tolist() == [100]       # not 200


def test_mode_rule_sums_breakdown_without_total():
    df = _rows(("2020", "AR", "05001", "A", "DEMOCRAT", "ABSENTEE", 40),
               ("2020", "AR", "05001", "A", "DEMOCRAT", "ELECTION DAY", 60),
               ("2020", "AR", "05001", "B", "REPUBLICAN", "ELECTION DAY", 70))
    out = ps.collapse_modes(df).sort_values("candidate")
    assert out["candidatevotes"].tolist() == [100, 70]


def test_mode_rule_is_per_county_and_year():
    df = _rows(("2020", "GA", "13001", "A", "DEMOCRAT", "TOTAL", 100),
               ("2020", "GA", "13003", "A", "DEMOCRAT", "ABSENTEE", 5),
               ("2016", "GA", "13003", "A", "DEMOCRAT", "TOTAL", 9))
    out = ps.collapse_modes(df).set_index(["year", "fips5"])["candidatevotes"].to_dict()
    assert out == {("2020", "13001"): 100, ("2020", "13003"): 5, ("2016", "13003"): 9}


def test_party_group():
    got = ps.party_group(pd.Series(["DEMOCRAT", "REPUBLICAN", "GREEN", "LIBERTARIAN"])).tolist()
    assert got == ["DEMOCRAT", "REPUBLICAN", "OTHER", "OTHER"]


def test_census_annotation_codes_become_null():
    df = pd.DataFrame({"B19013_001E": ["52000", "-666666666", "-999999999", "0"]})
    got = ps.census_numeric(df, ["B19013_001E"])["B19013_001E"].tolist()
    assert got[0] == 52000 and got[3] == 0
    assert pd.isna(got[1]) and pd.isna(got[2])


def test_synthetic_is_deterministic_and_marked():
    a_csv, a_census = generate_synthetic.build(seed=7, counties_per_state=2)
    b_csv, b_census = generate_synthetic.build(seed=7, counties_per_state=2)
    assert a_csv == b_csv and a_census == b_census
    lines = a_csv.splitlines()
    assert lines[0].endswith(",_source")
    assert all(line.endswith(",synthetic") for line in lines[1:])
    assert all(row[-1] == "synthetic" for row in a_census[1:])
