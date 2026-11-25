"""Pure-Python checks of the reference data (no Spark needed).

Run:  docker compose run --rm --no-deps spark pytest -q tests
"""
from lakehouse.reference import ELECTION_YEARS, FIPS_TO_STATE, STATE_CODES, STATE_FIPS


def test_fifty_states_plus_dc():
    assert len(STATE_FIPS) == 51
    assert "DC" in STATE_FIPS


def test_fips_are_unique_two_digit_codes():
    assert len(set(STATE_FIPS.values())) == 51
    assert all(len(f) == 2 and f.isdigit() for f in STATE_FIPS.values())


def test_reverse_mapping_is_consistent():
    assert all(STATE_FIPS[FIPS_TO_STATE[f]] == f for f in FIPS_TO_STATE)
    assert STATE_CODES == tuple(sorted(STATE_CODES))


def test_election_years_every_four_years():
    assert list(ELECTION_YEARS) == list(range(2000, 2021, 4))
