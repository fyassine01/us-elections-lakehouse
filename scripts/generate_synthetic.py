"""Synthetic fallback data, ONLY to test the pipeline when a real source is down.

Produces files with exactly the same layout as the real sources, plus a
"_source" column set to "synthetic" on every row, in a SEPARATE folder so
NiFi (chunk 3) can never pick them up together with the real files:
    data/synthetic/medsl/countypres_synthetic.csv
    data/synthetic/census/acs5_2020_county_synthetic.json

It also reproduces the real MEDSL traps on purpose, so the profiler and the
Silver rules (chunk 5) can be tested end to end:
  - county_fips written as a number (leading zero lost: 1001 for 01001)
  - 2020: some states split by vote mode, half of them with a TOTAL row too
  - a few rows without county FIPS (overseas / statewide write-ins)

Rules from the project guide (section 5.3):
  - every synthetic row is marked _source = synthetic;
  - the report must say so explicitly;
  - synthetic data is never presented as real results.

Usage:  python /scripts/generate_synthetic.py [--seed 42] [--counties-per-state 12]
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import random
import sys

import provenance

STATES = {  # state_po -> (state name, state FIPS)
    "AL": ("ALABAMA", "01"), "AK": ("ALASKA", "02"), "AZ": ("ARIZONA", "04"),
    "AR": ("ARKANSAS", "05"), "CA": ("CALIFORNIA", "06"), "CO": ("COLORADO", "08"),
    "CT": ("CONNECTICUT", "09"), "DE": ("DELAWARE", "10"), "DC": ("DISTRICT OF COLUMBIA", "11"),
    "FL": ("FLORIDA", "12"), "GA": ("GEORGIA", "13"), "HI": ("HAWAII", "15"),
    "ID": ("IDAHO", "16"), "IL": ("ILLINOIS", "17"), "IN": ("INDIANA", "18"),
    "IA": ("IOWA", "19"), "KS": ("KANSAS", "20"), "KY": ("KENTUCKY", "21"),
    "LA": ("LOUISIANA", "22"), "ME": ("MAINE", "23"), "MD": ("MARYLAND", "24"),
    "MA": ("MASSACHUSETTS", "25"), "MI": ("MICHIGAN", "26"), "MN": ("MINNESOTA", "27"),
    "MS": ("MISSISSIPPI", "28"), "MO": ("MISSOURI", "29"), "MT": ("MONTANA", "30"),
    "NE": ("NEBRASKA", "31"), "NV": ("NEVADA", "32"), "NH": ("NEW HAMPSHIRE", "33"),
    "NJ": ("NEW JERSEY", "34"), "NM": ("NEW MEXICO", "35"), "NY": ("NEW YORK", "36"),
    "NC": ("NORTH CAROLINA", "37"), "ND": ("NORTH DAKOTA", "38"), "OH": ("OHIO", "39"),
    "OK": ("OKLAHOMA", "40"), "OR": ("OREGON", "41"), "PA": ("PENNSYLVANIA", "42"),
    "RI": ("RHODE ISLAND", "44"), "SC": ("SOUTH CAROLINA", "45"), "SD": ("SOUTH DAKOTA", "46"),
    "TN": ("TENNESSEE", "47"), "TX": ("TEXAS", "48"), "UT": ("UTAH", "49"),
    "VT": ("VERMONT", "50"), "VA": ("VIRGINIA", "51"), "WA": ("WASHINGTON", "53"),
    "WV": ("WEST VIRGINIA", "54"), "WI": ("WISCONSIN", "55"), "WY": ("WYOMING", "56"),
}
YEARS = (2000, 2004, 2008, 2012, 2016, 2020)
CANDIDATES = {  # year -> (dem, rep, other)
    2000: ("AL GORE", "GEORGE W. BUSH", "RALPH NADER"),
    2004: ("JOHN KERRY", "GEORGE W. BUSH", "OTHER"),
    2008: ("BARACK OBAMA", "JOHN MCCAIN", "OTHER"),
    2012: ("BARACK OBAMA", "MITT ROMNEY", "OTHER"),
    2016: ("HILLARY CLINTON", "DONALD TRUMP", "OTHER"),
    2020: ("JOSEPH R BIDEN JR", "DONALD J TRUMP", "OTHER"),
}
# 2020 states reported by vote mode; the first half ALSO have a TOTAL row
# (the double-counting trap), the second half only have the breakdown.
MODE_STATES_WITH_TOTAL = ("GA", "NC")
MODE_STATES_NO_TOTAL = ("AR", "MD")
MODES = (("ELECTION DAY", 0.45), ("ABSENTEE", 0.35), ("EARLY VOTING", 0.20))
ACS_VARS = ["B01003_001E", "B19013_001E", "B15003_001E",
            "B15003_022E", "B15003_023E", "B15003_024E", "B15003_025E"]
HEADER = ["year", "state", "state_po", "county_name", "county_fips", "office",
          "candidate", "party", "candidatevotes", "totalvotes", "version", "mode", "_source"]


def split_by_mode(votes: int) -> list[tuple[str, int]]:
    parts = [(mode, int(votes * share)) for mode, share in MODES[:-1]]
    parts.append((MODES[-1][0], votes - sum(v for _, v in parts)))  # exact sum
    return parts


def build(seed: int, counties_per_state: int) -> tuple[str, list[list[str]]]:
    rng = random.Random(seed)
    counties = []  # (state_po, fips5, name, voters, lean)
    for po, (_, sfips) in STATES.items():
        state_lean = rng.uniform(-0.25, 0.25)           # >0 leans Democrat
        for i in range(counties_per_state):
            fips = f"{sfips}{2 * i + 1:03d}"            # odd numbers, like real county FIPS
            size = int(rng.lognormvariate(10.5, 1.1))   # a few thousand to ~1M voters
            lean = state_lean + rng.gauss(0, 0.15)
            counties.append((po, fips, f"SYNTH COUNTY {i + 1:02d}", max(size, 500), lean))

    out = io.StringIO()
    writer = csv.writer(out, lineterminator="\n")
    writer.writerow(HEADER)

    def row(year, po, name, fips, cand, party, votes, total, mode):
        writer.writerow([year, STATES[po][0], po, name, fips, "US PRESIDENT", cand, party,
                         votes, total, "synthetic", mode, "synthetic"])

    for year in YEARS:
        drift = rng.gauss(0, 0.04)                    # national swing of the year
        dem_name, rep_name, oth_name = CANDIDATES[year]
        for po, fips, name, size, lean in counties:
            turnout = int(size * rng.uniform(0.5, 0.7))
            other_share = rng.uniform(0.01, 0.05)
            dem_share = min(max(0.5 + lean + drift, 0.05), 0.95) * (1 - other_share)
            dem = int(turnout * dem_share)
            oth = int(turnout * other_share)
            rep = turnout - dem - oth
            by_mode = year == 2020 and po in MODE_STATES_WITH_TOTAL + MODE_STATES_NO_TOTAL
            for cand, party, votes in ((dem_name, "DEMOCRAT", dem),
                                       (rep_name, "REPUBLICAN", rep),
                                       (oth_name, "OTHER", oth)):
                county_fips = int(fips)               # leading zero lost, like MEDSL
                if not by_mode or po in MODE_STATES_WITH_TOTAL:
                    row(year, po, name, county_fips, cand, party, votes, turnout, "TOTAL")
                if by_mode:
                    for mode, part in split_by_mode(votes):
                        row(year, po, name, county_fips, cand, party, part, turnout, mode)
        # Statewide rows without FIPS (overseas ballots), like a few real ones.
        for po in ("CT", "ME"):
            row(year, po, "OVERSEAS", "NA", dem_name, "DEMOCRAT", rng.randint(50, 500), 0, "TOTAL")

    census = [["NAME", *ACS_VARS, "state", "county", "_source"]]
    for po, fips, name, size, lean in counties:
        pop = int(size * rng.uniform(1.3, 1.6))
        adults25 = int(pop * rng.uniform(0.6, 0.7))
        higher = int(adults25 * min(max(0.3 + lean * 0.5 + rng.gauss(0, 0.05), 0.05), 0.7))
        split = [int(higher * w) for w in (0.62, 0.27, 0.06)]
        split.append(higher - sum(split))
        income = int(rng.gauss(60000 + lean * 40000, 9000))
        census.append([f"{name.title()}, {STATES[po][0].title()}", str(pop), str(income),
                       str(adults25), *map(str, split), fips[:2], fips[2:], "synthetic"])
    # One Census annotation code, like the real API returns for tiny counties.
    census[1][2] = "-666666666"
    return out.getvalue(), census


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--seed", type=int, default=42, help="same seed = same files")
    parser.add_argument("--counties-per-state", type=int, default=12)
    args = parser.parse_args()

    medsl_csv, census_rows = build(args.seed, args.counties_per_state)
    medsl_path = provenance.SYNTHETIC_DIR / "medsl" / "countypres_synthetic.csv"
    census_path = provenance.SYNTHETIC_DIR / "census" / "acs5_2020_county_synthetic.json"
    provenance.atomic_write(medsl_path, medsl_csv.encode("utf-8"))
    provenance.atomic_write(census_path, json.dumps(census_rows).encode("utf-8"))

    for path, source in ((medsl_path, "SYNTHETIC MEDSL-like results"),
                         (census_path, "SYNTHETIC ACS-like indicators")):
        provenance.record(path, source=source, url="generated locally",
                          seed=args.seed, synthetic=True)
        print(f"{source}: {path}")
    print("REMINDER: these files are synthetic. Say so in the report and never present them as real.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
