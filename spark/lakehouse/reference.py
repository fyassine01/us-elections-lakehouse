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

# County FIPS that changed between 2000 and 2020. Both Silver tables (MEDSL and
# ACS) are harmonised to the CURRENT code so that every year joins:
#   46113 Shannon County, SD  -> 46102 Oglala Lakota County (renamed 2015)
#   51515 Bedford city, VA    -> 51019 Bedford County (merged 2013)
FIPS_REMAP = {"46113": "46102", "51515": "51019"}

# MEDSL reports Alaska by state house district (02001...02040), not by borough:
# these units are valid for state totals but are not Census counties.
DISTRICT_STATES = ("AK",)

# Census annotation values (never real estimates) -> NULL in Silver.
CENSUS_SENTINELS = (-999999999, -888888888, -777777777, -666666666, -555555555, -333333333, -222222222)

# State name, Census region and electoral votes (2012-2020 apportionment).
# Same values as dw.dim_state (postgres/init/10-elections-dw.sql): Gold uses them
# for the cube (region) and the live view (electoral votes of a 2020 replay).
STATE_INFO = {
    "AL": ("Alabama", "South", 9), "AK": ("Alaska", "West", 3), "AZ": ("Arizona", "West", 11),
    "AR": ("Arkansas", "South", 6), "CA": ("California", "West", 55), "CO": ("Colorado", "West", 9),
    "CT": ("Connecticut", "Northeast", 7), "DE": ("Delaware", "South", 3),
    "DC": ("District of Columbia", "South", 3), "FL": ("Florida", "South", 29),
    "GA": ("Georgia", "South", 16), "HI": ("Hawaii", "West", 4), "ID": ("Idaho", "West", 4),
    "IL": ("Illinois", "Midwest", 20), "IN": ("Indiana", "Midwest", 11), "IA": ("Iowa", "Midwest", 6),
    "KS": ("Kansas", "Midwest", 6), "KY": ("Kentucky", "South", 8), "LA": ("Louisiana", "South", 8),
    "ME": ("Maine", "Northeast", 4), "MD": ("Maryland", "South", 10),
    "MA": ("Massachusetts", "Northeast", 11), "MI": ("Michigan", "Midwest", 16),
    "MN": ("Minnesota", "Midwest", 10), "MS": ("Mississippi", "South", 6),
    "MO": ("Missouri", "Midwest", 10), "MT": ("Montana", "West", 3), "NE": ("Nebraska", "Midwest", 5),
    "NV": ("Nevada", "West", 6), "NH": ("New Hampshire", "Northeast", 4),
    "NJ": ("New Jersey", "Northeast", 14), "NM": ("New Mexico", "West", 5),
    "NY": ("New York", "Northeast", 29), "NC": ("North Carolina", "South", 15),
    "ND": ("North Dakota", "Midwest", 3), "OH": ("Ohio", "Midwest", 18), "OK": ("Oklahoma", "South", 7),
    "OR": ("Oregon", "West", 7), "PA": ("Pennsylvania", "Northeast", 20),
    "RI": ("Rhode Island", "Northeast", 4), "SC": ("South Carolina", "South", 9),
    "SD": ("South Dakota", "Midwest", 3), "TN": ("Tennessee", "South", 11), "TX": ("Texas", "South", 38),
    "UT": ("Utah", "West", 6), "VT": ("Vermont", "Northeast", 3), "VA": ("Virginia", "South", 13),
    "WA": ("Washington", "West", 12), "WV": ("West Virginia", "South", 5),
    "WI": ("Wisconsin", "Midwest", 10), "WY": ("Wyoming", "West", 3),
}
assert set(STATE_INFO) == set(STATE_FIPS) and sum(v[2] for v in STATE_INFO.values()) == 538

# ACS 5-year vintages pulled in chunk 2. Elections before 2012 use the 2012
# vintage (the earliest pulled): a documented approximation, used only for the
# demographic bands of the cube, never for vote counts.
ACS_VINTAGES = (2012, 2016, 2020)

