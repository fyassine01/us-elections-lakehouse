# Data dictionary — sources (raw layer)

**Project:** US Elections Lakehouse · **Author:** Yassine FARAH

Part 1 of the project data dictionary. It describes the sources **as received**. Chunks 5, 7 and 12 add the Bronze, Silver and Gold tables.

All sources are public and aggregated at county or state level. **No personal data** is processed.

> Exact counts (rows, anomalies, national gaps) come from `reports/profiling/profile_medsl.md` and `profile_census.md`. Quote them from there, never from this page.

---

## S1. MEDSL — County Presidential Election Returns 2000–2024

| Item | Value |
|---|---|
| Producer | MIT Election Data and Science Lab (MEDSL) |
| Identifier | Harvard Dataverse `doi:10.7910/DVN/VOQCHQ`, **version 20.0** (released 2026-02-25), pinned in `scripts/download_medsl.py` |
| File | `countypres_2000-2024.csv` (Dataverse file id 13573089, 10,222,208 bytes, MD5 `bd6661282936006b4ef4f5ee71418f3e`) |
| License | CC0 1.0 (public domain) |
| Access | Free, but behind a Dataverse **guestbook** form (name, e-mail). It's downloaded once by hand, then verified and registered by the script. |
| Format | CSV, comma-separated, UTF-8, one header row |
| Grain | election year × county × candidate × vote mode |
| Volume | **94,151 rows**, 12 columns (Dataverse metadata). That's about 94 thousand, not "hundreds of thousands". |
| Years | 2000, 2004, …, 2024. The project uses 2000–2020 (`ELECTION_YEARS`). Bronze keeps 2024 too; Silver filters it out. |
| Raw location | `data/raw/medsl/countypres_2000-2024.csv` → NiFi → `s3a://bronze/landing/medsl/` |
| Acquisition | `bash scripts/lake.sh data-medsl` (MD5 check against Dataverse, provenance manifest) |
| Update frequency | Static, but the dataset is re-released often (versions 18 → 20 in Jan–Feb 2026). Hence the pinned version. |

Column order in the file is `state, county_name, year, state_po, county_fips, office, candidate, party, candidatevotes, totalvotes, version, mode`. **Bronze must select columns by name.**

| Column | Type (raw) | Meaning | Known issues → Silver rule (chunk 5) |
|---|---|---|---|
| `year` | integer | Election year | 2024 present → Silver keeps `ELECTION_YEARS` only |
| `state` | text | State name in capitals | — |
| `state_po` | text(2) | USPS state code | Checked against the 50 states + DC |
| `county_name` | text | County name in capitals | Not a key: names repeat across states |
| `county_fips` | number | County FIPS **without the leading zero** (`1001` = Autauga, AL) | 52 rows missing. Values up to `2938000` (7-digit city codes such as Kansas City, MO). Rule: zero-pad 1–5 digits to 5. Anything else → quarantine. Alaska = election districts → state level only. |
| `office` | text | `US PRESIDENT` | Filter on it |
| `candidate` | text | Candidate name | Not a key (spelling changes between years) |
| `party` | text | `DEMOCRAT`, `REPUBLICAN`, `LIBERTARIAN`, `GREEN`, `OTHER`, … | Mapped to DEMOCRAT / REPUBLICAN / OTHER |
| `candidatevotes` | integer | Votes for the candidate in this mode | 37 rows missing. Missing, non-numeric or negative → quarantine. |
| `totalvotes` | integer | Total votes cast in the county | Can be 0. Control column only: Silver recomputes the total from candidate votes. |
| `version` | date as number | MEDSL release (`20260225`) | Kept for lineage |
| `mode` | text | `TOTAL`, or a breakdown (`ELECTION DAY`, `ABSENTEE`, `EARLY VOTING`, `PROVISIONAL`, …) | **Mode rule:** if a county has `TOTAL` rows for a year, use only them. Otherwise sum all modes. Never add `TOTAL` and breakdown rows together. |

**Natural key in Silver:** `(year, county_fips, party_group)`, after the mode rule and the party mapping.

**Measured on the pinned file** (`reports/profiling/profile_medsl.md`, 2026-11-25):

| Fact | 2000–2020 (project scope) | 2024 (Bronze only) |
|---|---|---|
| Rows | 72,617 | 21,534 |
| Duplicates on the natural key / exact duplicates | 0 / 0 | 1,522 / 166 |
| Rows with an empty `mode` | 0 | 2,795 (ID, NC, RI, TX, UT, WA, WI, WV, WY) |
| Counties with TOTAL + breakdown / breakdown only | 28 / 849 (all 2020) | 729 / 376 |
| `totalvotes` ≠ sum of candidates after the mode rule | **0** of all county-years | 197 (sum = exactly 2 × total: mixed row types) |
| Missing `candidatevotes` | 0 | 37 |
| Missing FIPS | 52 | 0 |
| Non-standard FIPS | 21 (Kansas City, MO = `2938000`, every year) | Kansas City as `36000`, which has the prefix of the wrong state |
| National total vs FEC | within 0.22 % every year | +4.32 % (the 2024 double counting) |

**Kansas City, MO** is reported as its own unit, apart from the counties it spans (Jackson, Clay, Platte, Cass). Its votes count in the Missouri **state** total but can't be allocated to a county, so they're quarantined at county grain (chunk 5).
**2024** has its own problems (empty modes, duplicates, double-counted counties). It stays in Bronze for lineage and is never used downstream.

---

## S2. US Census Bureau — American Community Survey, 5-year estimates

| Item | Value |
|---|---|
| Producer | US Census Bureau |
| Endpoint | `https://api.census.gov/data/{vintage}/acs/acs5` |
| Query | `get=NAME,<variables>&for=county:*&in=state:*` (all counties in one call) |
| Vintages used | 2012, 2016, 2020 (see "why" below) |
| License | Public domain (US federal government work) |
| Access | **API key required** (free, by e-mail at https://api.census.gov/data/key_signup.html). Without one, the API redirects to `missing_key.html`. |
| Format | JSON array of arrays. The first row is the header, and every value is a **string**. |
| Grain | vintage × county |
| Volume | About 3,200–3,250 rows per vintage, Puerto Rico included |
| Raw location | `data/raw/census/acs5_{vintage}_county.json` → `s3a://bronze/landing/census/` |
| Acquisition | NiFi `InvokeHTTP` (chunk 3). `bash scripts/lake.sh data-census` is used for profiling and as a fallback. |
| Key handling | `CENSUS_API_KEY` in `.env` only. Never printed, logged or written to the manifest (test C2-04). |

| Variable | Meaning | Silver rule |
|---|---|---|
| `NAME` | "County, State" label | Kept as a label only |
| `B01003_001E` | Total population | Cast to bigint |
| `B19013_001E` | Median household income, in dollars of the vintage | Cast to double. **Not comparable across vintages without inflation adjustment** (documented limit). |
| `B15003_001E` | Population aged 25 and over (education universe) | Denominator |
| `B15003_022E` | Bachelor's degree | Numerator |
| `B15003_023E` | Master's degree | Numerator |
| `B15003_024E` | Professional school degree | Numerator |
| `B15003_025E` | Doctorate degree | Numerator |
| `state`, `county` | 2-digit and 3-digit FIPS parts | `county_fips = state ‖ county` (5 digits) |

Derived in Silver: `bachelor_rate = (022E + 023E + 024E + 025E) / 001E`. It's NULL when the denominator is 0 or missing, or when any part is an annotation code.

**Census annotation codes:** negative values such as `-666666666`, `-999999999`, `-888888888` or `-222222222` are flags ("estimate not available", etc.), never real values. Silver turns them into NULL.

**Why vintages 2012 / 2016 / 2020**
- Table B15003 exists in the ACS 5-year from the 2012 vintage onwards.
- One vintage per election keeps ML features "known before the election" (no leakage).
- 2020 is the last vintage with the 8 historical **Connecticut counties** (`09001`–`09015`). From 2022 the Census uses 9 planning regions (`09110`–`09190`), which no longer join with MEDSL county FIPS.
- County boundaries change over time: Shannon County SD (`46113`) became Oglala Lakota (`46102`) in 2015, and Bedford city VA (`51515`) merged into Bedford County (`51019`) in 2013. The join rules for these cases are in chunk 5.

---

## S3. Simulated live results (described in chunk 4)

One JSON event per county update, produced by `producer/simulator.py`. It's a **simulation**, not an official live feed. The full schema is documented with the simulator.

---

## S0. Synthetic fallback (only if a real source is unavailable)

`bash scripts/lake.sh data-synthetic` writes MEDSL-like and ACS-like files to **`data/synthetic/`**, a separate folder that NiFi never reads. Every row carries `_source = synthetic`. The files deliberately reproduce the real problems (FIPS without the leading zero, 2020 vote modes with and without TOTAL, rows with no FIPS, one annotation code) so that the rules can be tested. If they're ever used, the report must say so.
