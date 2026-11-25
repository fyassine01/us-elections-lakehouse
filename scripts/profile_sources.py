"""Profile the raw MEDSL and Census ACS files BEFORE writing any Spark job.

Every cleaning rule of the Silver layer (chunk 5) must come from a fact that
this report shows. Output:
    reports/profiling/profile_medsl.md     (human-readable, for the report)
    reports/profiling/profile_census.md
    reports/profiling/profile_summary.json (machine-readable, used by check_chunk2.sh)
With --source synthetic the same reports go to reports/profiling_synthetic/.

Run inside the Spark image (it already has pandas):
    bash scripts/lake.sh profile                       # real files in data/raw/
    bash scripts/lake.sh profile --source synthetic    # files in data/synthetic/
"""
from __future__ import annotations

import argparse
import glob
import json
import pathlib
import sys

import pandas as pd

import provenance

ROOT = provenance.PROJECT_ROOT

EXPECTED_MEDSL_COLUMNS = [
    "year", "state", "state_po", "county_name", "county_fips", "office",
    "candidate", "party", "candidatevotes", "totalvotes", "version", "mode",
]
# Same mapping as spark/lakehouse/reference.py (copied: this script must also
# run without the lakehouse package; scripts/tests checks both stay equal).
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
VALID_STATES = set(STATE_FIPS)
PROJECT_YEARS = (2000, 2004, 2008, 2012, 2016, 2020)   # = reference.ELECTION_YEARS
TOTAL_MODE = "TOTAL"
# Official national popular vote (FEC "Federal Elections" reports), for the
# sanity check of section 10. 2024 from the FEC 2024 report (approximate).
OFFICIAL_TOTALS = {2000: 105_405_100, 2004: 122_295_345, 2008: 131_313_820,
                   2012: 129_085_410, 2016: 136_669_276, 2020: 158_429_631,
                   2024: 155_238_302}
# Census annotation codes: negative "values" that are really flags.
CENSUS_SENTINELS = [-999999999, -888888888, -777777777, -666666666,
                    -555555555, -333333333, -222222222]


# ---------------------------------------------------------------- rules
# These functions ARE the Silver rules of chunk 5, applied with pandas here
# (unit-tested in scripts/tests/test_profile_rules.py).

def normalize_fips(raw: pd.Series) -> pd.Series:
    """'1001' / '1001.0' / ' 01001 ' -> '01001'. Values that are not 1-5
    digits (missing, 7-digit city codes, text) are returned unchanged so they
    can be counted and quarantined."""
    s = raw.astype("string").str.strip().str.replace(r"\.0$", "", regex=True)
    short_digits = s.str.fullmatch(r"\d{1,5}").fillna(False).astype(bool)
    return s.where(~short_digits, s.str.zfill(5))


def is_fips5(series: pd.Series) -> pd.Series:
    """Plain bool mask (no pandas NA) of values that are exactly 5 digits."""
    return series.astype("string").str.fullmatch(r"\d{5}").fillna(False).astype(bool)


def collapse_modes(df: pd.DataFrame) -> pd.DataFrame:
    """One row per (year, county, candidate, party).
    Mode rule: if the county has TOTAL rows for that year, keep ONLY them;
    otherwise sum every mode (ELECTION DAY + ABSENTEE + ...). TOTAL and
    breakdown rows are never added together."""
    key = ["year", "state_po", "fips5"]
    is_total = df["mode"].eq(TOTAL_MODE)
    has_total = is_total.groupby([df[k] for k in key]).transform("any")
    kept = df[~has_total | is_total]
    return (kept.groupby(key + ["candidate", "party"], dropna=False)["candidatevotes_n"]
                .sum(min_count=1).rename("candidatevotes").reset_index())


def party_group(party: pd.Series) -> pd.Series:
    return party.where(party.isin(["DEMOCRAT", "REPUBLICAN"]), "OTHER")


def census_numeric(df: pd.DataFrame, value_cols: list[str]) -> pd.DataFrame:
    """Strings -> numbers; annotation codes -> NA (what Silver does)."""
    nums = df[value_cols].apply(pd.to_numeric, errors="coerce")
    return nums.mask(nums.isin(CENSUS_SENTINELS) | (nums < 0))


# ---------------------------------------------------------------- helpers

def md_table(df: pd.DataFrame, max_rows: int = 40) -> str:
    """Small Markdown table writer (avoids the optional 'tabulate' dependency)."""
    if df.empty:
        return "_(none)_\n"
    df = df.head(max_rows)
    cols = [str(c) for c in df.columns]
    lines = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    for row in df.itertuples(index=False):
        lines.append("| " + " | ".join("" if pd.isna(v) else str(v) for v in row) + " |")
    return "\n".join(lines) + "\n"


def fmt_int(v) -> str:
    return f"{int(v):,}"


# ---------------------------------------------------------------- MEDSL

def profile_medsl(raw_dir: pathlib.Path, summary: dict) -> list[str]:
    files = sorted(glob.glob(str(raw_dir / "medsl" / "countypres_*.csv")))
    if not files:
        summary["medsl"] = None
        return ["# MEDSL profile\n",
                f"No file found in {raw_dir}/medsl/. Run `bash scripts/lake.sh data-medsl` first.\n"]
    path = pathlib.Path(files[0])
    df = pd.read_csv(path, dtype=str, keep_default_na=False, na_values=["", "NA"])
    md = [f"# MEDSL profile: `{path.name}`\n",
          f"Generated {provenance.utc_now()} from `{provenance.manifest_key(path)}`.\n"]

    # 1. Shape and schema
    raw_columns = list(df.columns)
    missing_cols = [c for c in EXPECTED_MEDSL_COLUMNS if c not in df.columns]
    extra_cols = [c for c in df.columns if c not in EXPECTED_MEDSL_COLUMNS]
    md += ["## 1. Shape and schema\n",
           f"- Rows: **{len(df):,}**, columns: **{len(df.columns)}**",
           f"- Column order in the file: `{', '.join(df.columns)}` "
           "(Bronze must select columns by NAME, never by position)",
           f"- Missing expected columns: {missing_cols or 'none'}",
           f"- Extra columns: {extra_cols or 'none'}\n"]
    if missing_cols:
        md.append("**STOP:** the schema differs from the one the Silver job expects.\n")
        summary["medsl"] = {"file": path.name, "rows": len(df), "missing_columns": missing_cols}
        return md

    df["year_n"] = pd.to_numeric(df["year"], errors="coerce").astype("Int64")
    df["candidatevotes_n"] = pd.to_numeric(df["candidatevotes"], errors="coerce")
    df["totalvotes_n"] = pd.to_numeric(df["totalvotes"], errors="coerce")
    df["fips5"] = normalize_fips(df["county_fips"])
    fips_ok = is_fips5(df["fips5"])

    # 2. Null counts
    nulls = df[EXPECTED_MEDSL_COLUMNS].isna().sum().rename("nulls").rename_axis("column").reset_index()
    md += ["## 2. Missing values per column\n", md_table(nulls[nulls["nulls"] > 0])]

    # 3. Coverage
    per_year = (df.groupby("year_n").agg(rows=("year", "size"),
                                         states=("state_po", "nunique"),
                                         counties=("fips5", "nunique"))
                  .rename_axis("year").reset_index())
    per_year["in_project_scope"] = per_year["year"].isin(PROJECT_YEARS)
    years = [int(y) for y in per_year["year"]]
    out_of_scope = [y for y in years if y not in PROJECT_YEARS]
    md += ["## 3. Coverage per election year\n", md_table(per_year),
           f"- Years outside the project scope {list(PROJECT_YEARS)}: {out_of_scope or 'none'} "
           "(kept in Bronze, filtered out in Silver)\n"]
    offices = df["office"].value_counts(dropna=False).rename_axis("office").reset_index(name="rows")
    md += ["### Offices\n", md_table(offices)]
    bad_states = sorted(set(df["state_po"].dropna()) - VALID_STATES)
    md.append(f"- `state_po` values outside the 50 states + DC: {bad_states or 'none'}\n")

    # 4. Vote modes: the main trap
    modes = (df.groupby(["year_n", "mode"], dropna=False).size()
               .rename("rows").rename_axis(["year", "mode"]).reset_index())
    mode_states = (df[df["mode"].ne(TOTAL_MODE)]
                   .groupby("year_n")["state_po"].unique()
                   .apply(lambda a: ", ".join(sorted(map(str, a))))
                   .rename_axis("year").reset_index(name="states_with_breakdown"))
    county_modes = df[fips_ok].groupby(["year_n", "state_po", "fips5"])["mode"]
    has_t = county_modes.agg(lambda m: m.eq(TOTAL_MODE).any())
    has_b = county_modes.agg(lambda m: m.ne(TOTAL_MODE).any())
    both = has_t & has_b
    breakdown_only = ~has_t & has_b
    both_by_year = both.groupby(level=0).sum().rename("total_and_breakdown")
    only_by_year = breakdown_only.groupby(level=0).sum().rename("breakdown_only")
    per_year_modes = (pd.concat([both_by_year, only_by_year], axis=1)
                        .rename_axis("year").reset_index())
    md += ["## 4. Vote modes\n",
           "Some states report a county's votes split by mode (ELECTION DAY, ABSENTEE, EARLY, ...). "
           "Summing every row blindly double counts wherever a TOTAL row also exists; keeping only "
           "TOTAL loses the counties that have no TOTAL row.\n",
           md_table(modes, max_rows=80),
           "### States reporting non-TOTAL modes\n", md_table(mode_states),
           "### Counties per year: TOTAL + breakdown vs breakdown only\n", md_table(per_year_modes),
           f"- Counties with BOTH a TOTAL row and breakdown rows: **{int(both.sum()):,}** "
           "(rule: keep TOTAL only)",
           f"- Counties with breakdown rows but NO TOTAL row: **{int(breakdown_only.sum()):,}** "
           "(rule: sum the modes)\n"]

    # 5. Parties
    parties = df["party"].value_counts(dropna=False).rename_axis("party").reset_index(name="rows")
    md += ["## 5. Parties\n", md_table(parties),
           "Silver keeps DEMOCRAT and REPUBLICAN and groups every other label as OTHER.\n"]

    # 6. FIPS anomalies
    fips_null = df[df["fips5"].isna()]
    fips_bad = df[df["fips5"].notna() & ~fips_ok]
    expected_prefix = df["state_po"].map(STATE_FIPS)
    fips_state_mismatch = df[fips_ok & expected_prefix.notna()
                             & (df["fips5"].str[:2] != expected_prefix)]
    examples_bad = (fips_bad.groupby(["state_po", "county_name", "county_fips"]).size()
                    .rename("rows").reset_index())
    examples_null = (fips_null.groupby(["year_n", "state_po", "county_name"], dropna=False).size()
                     .rename("rows").rename_axis(["year", "state_po", "county_name"]).reset_index())
    ak = (df[df["state_po"].eq("AK")].groupby("year_n")["fips5"].nunique()
            .rename("ak_units").rename_axis("year").reset_index())
    md += ["## 6. County FIPS anomalies\n",
           f"- Rows with missing FIPS: **{len(fips_null):,}**",
           f"- Rows whose FIPS is not 5 digits after zero-padding: **{len(fips_bad):,}**",
           f"- Rows whose FIPS prefix does not match `state_po`: **{len(fips_state_mismatch):,}**\n",
           "### Non-standard FIPS (e.g. cities reported apart from their county)\n",
           md_table(examples_bad),
           "### Missing FIPS (e.g. statewide write-ins, overseas ballots)\n",
           md_table(examples_null),
           "### Alaska reporting units per year\n",
           "Alaska is reported by election district, not by borough, so its units do not match "
           "Census counties. Alaska features are therefore computed at state level only.\n",
           md_table(ak)]

    # 7. Vote values
    neg = int((df["candidatevotes_n"] < 0).sum())
    nonnum = int(df["candidatevotes_n"].isna().sum())
    zero_total = int((df["totalvotes_n"] == 0).sum())
    md += ["## 7. Vote values\n",
           f"- Non-numeric or missing `candidatevotes`: **{nonnum:,}**",
           f"- Negative `candidatevotes`: **{neg:,}**",
           f"- Rows with `totalvotes = 0`: **{zero_total:,}**\n"]

    # 8. Duplicates
    dup_key = ["year", "state_po", "county_fips", "county_name", "candidate", "party", "mode"]
    dups = int(df.duplicated(subset=dup_key, keep=False).sum())
    exact_dups = int(df.duplicated(keep=False).sum())
    md += ["## 8. Duplicates\n",
           f"- Rows sharing the natural key {dup_key}: **{dups:,}**",
           f"- Rows that are exact copies of another row: **{exact_dups:,}**\n"]

    # 9. Consistency of totalvotes after collapsing modes
    clean = df[fips_ok].copy()
    collapsed = collapse_modes(clean)
    county_sum = (collapsed.groupby(["year", "state_po", "fips5"])["candidatevotes"].sum()
                  .rename("sum_candidates"))
    county_total = clean.groupby(["year", "state_po", "fips5"])["totalvotes_n"].max().rename("totalvotes")
    cmp = pd.concat([county_sum, county_total], axis=1).dropna()
    cmp["diff"] = cmp["totalvotes"] - cmp["sum_candidates"]
    off = cmp[cmp["diff"].abs() > 0].reset_index()
    md += ["## 9. `totalvotes` vs sum of candidate votes (per county, after the mode rule)\n",
           f"- Counties compared: {len(cmp):,}; counties with a difference: **{len(off):,}**",
           "- Rule chosen: Silver recomputes the total from candidate votes and keeps "
           "MEDSL's `totalvotes` only as a control column.\n",
           md_table(off.reindex(off["diff"].abs().sort_values(ascending=False).index).head(15))]

    # 10. National sanity check against official FEC totals
    collapsed["party3"] = party_group(collapsed["party"])
    national = (collapsed.pivot_table(index="year", columns="party3", values="candidatevotes",
                                      aggfunc="sum", fill_value=0)
                         .reindex(columns=["DEMOCRAT", "REPUBLICAN", "OTHER"], fill_value=0))
    national["TOTAL"] = national.sum(axis=1)
    national.index = national.index.astype(int)
    national["official"] = [OFFICIAL_TOTALS.get(y) for y in national.index]
    national["gap_pct"] = ((national["TOTAL"] - national["official"]) / national["official"] * 100).round(2)
    gaps = {int(y): (None if pd.isna(g) else float(g)) for y, g in national["gap_pct"].items()}
    shown = national.reset_index()
    for col in ("DEMOCRAT", "REPUBLICAN", "OTHER", "TOTAL", "official"):
        shown[col] = shown[col].map(lambda v: "" if pd.isna(v) else fmt_int(v))
    md += ["## 10. National totals vs official FEC totals (sanity check)\n",
           "Totals after the mode rule, counties with a valid 5-digit FIPS only. A gap of a few "
           "tenths of a percent comes from rows without a usable county FIPS (section 6).\n",
           md_table(shown)]

    # 11. The same anomalies restricted to the project scope (2000-2020):
    # what the Silver rules really have to handle.
    scope = df["year_n"].isin(PROJECT_YEARS)
    s = df[scope]
    off_scope = off[off["year"].astype(int).isin(PROJECT_YEARS)]
    in_scope = {
        "rows": int(scope.sum()),
        "duplicate_rows_natural_key": int(s.duplicated(subset=dup_key, keep=False).sum()),
        "exact_duplicate_rows": int(s.duplicated(keep=False).sum()),
        "blank_mode_rows": int(s["mode"].isna().sum()),
        "rows_missing_fips": int(s["fips5"].isna().sum()),
        "rows_nonstandard_fips": int((s["fips5"].notna() & ~is_fips5(s["fips5"])).sum()),
        "non_numeric_votes": int(s["candidatevotes_n"].isna().sum()),
        "counties_total_and_breakdown": int(both[both.index.get_level_values(0).isin(PROJECT_YEARS)].sum()),
        "counties_breakdown_only": int(breakdown_only[breakdown_only.index.get_level_values(0).isin(PROJECT_YEARS)].sum()),
        "counties_totalvotes_mismatch": len(off_scope),
    }
    blank_by_state = (df[df["mode"].isna()].groupby(["year_n", "state_po"]).size()
                      .rename("rows").rename_axis(["year", "state_po"]).reset_index())
    md += ["## 11. Project scope (2000-2020) vs out-of-scope years\n",
           "Silver keeps only the project years. The table shows which anomalies the Silver "
           "rules really face; anything that appears only outside the scope (2024) is "
           "documented but never reaches Silver.\n",
           md_table(pd.DataFrame(sorted(in_scope.items()), columns=["metric (2000-2020)", "value"])),
           "### Rows with an empty `mode` (all years)\n",
           "An empty mode acts as the county total when it is the only kind of row for the "
           "county, but some states mix it with TOTAL or breakdown rows (double counting): "
           "this is why the out-of-scope year shows a larger gap in section 10.\n",
           md_table(blank_by_state)]

    summary["medsl"] = {
        "file": path.name, "rows": len(df), "columns": raw_columns,
        "in_scope": in_scope,
        "years": years, "years_out_of_scope": out_of_scope,
        "states_per_year": {int(r.year): int(r.states) for r in per_year.itertuples()},
        "bad_state_po": bad_states,
        "rows_missing_fips": len(fips_null), "rows_nonstandard_fips": len(fips_bad),
        "rows_fips_state_mismatch": len(fips_state_mismatch),
        "counties_total_and_breakdown": int(both.sum()),
        "counties_breakdown_only": int(breakdown_only.sum()),
        "counties_totalvotes_mismatch": len(off), "duplicate_rows_natural_key": dups,
        "negative_votes": neg, "non_numeric_votes": nonnum,
        "national_gap_pct": gaps,
    }
    return md


# ---------------------------------------------------------------- Census

def profile_census(raw_dir: pathlib.Path, summary: dict) -> list[str]:
    files = sorted(glob.glob(str(raw_dir / "census" / "acs5_*_county*.json")))
    if not files:
        summary["census"] = None
        return ["# Census ACS profile\n",
                f"No file in {raw_dir}/census/. Run `bash scripts/lake.sh data-census` first.\n"]
    md = ["# Census ACS 5-year profile\n", f"Generated {provenance.utc_now()}.\n"]
    summary["census"] = {}
    for f in files:
        rows = json.loads(pathlib.Path(f).read_text(encoding="utf-8"))
        df = pd.DataFrame(rows[1:], columns=rows[0])
        name = pathlib.Path(f).name
        value_cols = [c for c in df.columns if c.startswith("B") and c.endswith("E")]
        raw_nums = df[value_cols].apply(pd.to_numeric, errors="coerce")
        sentinel = raw_nums.isin(CENSUS_SENTINELS).sum().rename("annotation_codes")
        negative = (raw_nums < 0).sum().rename("negative_values")
        nulls = raw_nums.isna().sum().rename("nulls")
        nums = census_numeric(df, value_cols)
        stats = pd.concat([nulls, sentinel, negative, nums.min().rename("min"),
                           nums.median().rename("median"), nums.max().rename("max")],
                          axis=1).rename_axis("variable").reset_index()
        df["fips5"] = df["state"].str.zfill(2) + df["county"].str.zfill(3)
        outside = sorted(set(df["state"]) - set(STATE_FIPS.values()))
        in_scope = df[df["state"].isin(STATE_FIPS.values())]
        ct = sorted(df.loc[df["state"].eq("09"), "fips5"])
        edu = nums[["B15003_022E", "B15003_023E", "B15003_024E", "B15003_025E"]].sum(axis=1, min_count=4)
        rate = (edu / nums["B15003_001E"]).where(nums["B15003_001E"] > 0)
        md += [f"## `{name}`\n",
               f"- Counties: **{len(df):,}** ({len(in_scope):,} in the 50 states + DC); "
               f"duplicate FIPS: {int(df['fips5'].duplicated().sum())}",
               f"- State codes outside the 50 states + DC (72 = Puerto Rico): {outside or 'none'}",
               f"- Connecticut units ({len(ct)}): {', '.join(ct)}",
               f"- Bachelor-or-higher rate: min {rate.min():.3f}, median {rate.median():.3f}, "
               f"max {rate.max():.3f}\n",
               "Negative numbers are Census annotation codes (for example -666666666 = "
               "estimate not available), never real values: Silver turns them into NULL. "
               "min/median/max below are computed AFTER that rule.\n",
               md_table(stats)]
        summary["census"][name] = {
            "rows": len(df), "rows_in_scope": len(in_scope),
            "duplicate_fips": int(df["fips5"].duplicated().sum()),
            "states_outside_scope": outside,
            "annotation_codes": int(sentinel.sum()), "connecticut_units": ct,
            "bachelor_rate_range": [float(rate.min()), float(rate.max())],
        }
    return md


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--source", choices=["real", "synthetic"], default="real")
    args = parser.parse_args()
    raw_dir = provenance.RAW_DIR if args.source == "real" else provenance.SYNTHETIC_DIR
    out = ROOT / "reports" / ("profiling" if args.source == "real" else "profiling_synthetic")
    out.mkdir(parents=True, exist_ok=True)

    summary: dict = {"generated_at_utc": provenance.utc_now(), "source": args.source}
    if args.source == "synthetic":
        banner = ["> **SYNTHETIC DATA** - generated by scripts/generate_synthetic.py, not real results.\n"]
    else:
        banner = []
    (out / "profile_medsl.md").write_text("\n".join(banner + profile_medsl(raw_dir, summary)),
                                          encoding="utf-8")
    (out / "profile_census.md").write_text("\n".join(banner + profile_census(raw_dir, summary)),
                                           encoding="utf-8")
    (out / "profile_summary.json").write_text(json.dumps(summary, indent=2, default=str) + "\n",
                                              encoding="utf-8")
    print(json.dumps(summary, indent=2, default=str))
    print(f"\nReports written to {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
