"""Static reference data shared by quality rules, Gold jobs and tests.

Must stay consistent with the dw.dim_state seed in
postgres/init/10-elections-dw.sql (tests/test_reference.py checks it).
"""

# 50 states + DC, keyed by USPS code -> 2-digit state FIPS.
STATE_FIPS = {
    "AL": "01", "AK": "02", "AZ": "04", "AR": "05", "CA": "06", "CO": "08",
    "CT": "09", "DE": "10", "DC": "11", "FL": "12", "GA": "13", "HI": "15",
    "ID": "16", "IL": "17", "IN": "18", "IA": "19", "KS": "20", "KY": "21",
    "LA": "22", "ME": "23", "MD": "24", "MA": "25", "MI": "26", "MN": "27",
    "MS": "28", "MO": "29", "MT": "30", "NE": "31", "NV": "32", "NH": "33",
    "NJ": "34", "NM": "35", "NY": "36", "NC": "37", "ND": "38", "OH": "39",
    "OK": "40", "OR": "41", "PA": "42", "RI": "44", "SC": "45", "SD": "46",
    "TN": "47", "TX": "48", "UT": "49", "VT": "50", "VA": "51", "WA": "53",
    "WV": "54", "WI": "55", "WY": "56",
}
STATE_CODES = tuple(sorted(STATE_FIPS))
FIPS_TO_STATE = {v: k for k, v in STATE_FIPS.items()}

# Presidential elections covered by the MEDSL county file.
ELECTION_YEARS = (2000, 2004, 2008, 2012, 2016, 2020)

# Party labels used everywhere downstream of Silver.
DEMOCRAT, REPUBLICAN, OTHER = "DEMOCRAT", "REPUBLICAN", "OTHER"
PARTIES = (DEMOCRAT, REPUBLICAN, OTHER)
