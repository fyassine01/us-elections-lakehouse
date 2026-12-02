# MEDSL profile: `countypres_2000-2024.csv`

Generated 2026-12-01T19:50:23+00:00 from `data/raw/medsl/countypres_2000-2024.csv`.

## 1. Shape and schema

- Rows: **94,151**, columns: **12**
- Column order in the file: `state, county_name, year, state_po, county_fips, office, candidate, party, candidatevotes, totalvotes, version, mode` (Bronze must select columns by NAME, never by position)
- Missing expected columns: none
- Extra columns: none

## 2. Missing values per column

| column | nulls |
|---|---|
| county_fips | 52 |
| party | 501 |
| candidatevotes | 37 |
| mode | 2795 |

## 3. Coverage per election year

| year | rows | states | counties | in_project_scope |
|---|---|---|---|---|
| 2000 | 12628 | 51 | 3154 | True |
| 2004 | 9474 | 51 | 3155 | True |
| 2008 | 9474 | 51 | 3155 | True |
| 2012 | 9474 | 51 | 3155 | True |
| 2016 | 9474 | 51 | 3155 | True |
| 2020 | 22093 | 51 | 3154 | True |
| 2024 | 21534 | 51 | 3154 | False |

- Years outside the project scope [2000, 2004, 2008, 2012, 2016, 2020]: [2024] (kept in Bronze, filtered out in Silver)

### Offices

| office | rows |
|---|---|
| US PRESIDENT | 94151 |

- `state_po` values outside the 50 states + DC: none

## 4. Vote modes

Some states report a county's votes split by mode (ELECTION DAY, ABSENTEE, EARLY, ...). Summing every row blindly double counts wherever a TOTAL row also exists; keeping only TOTAL loses the counties that have no TOTAL row.

| year | mode | rows |
|---|---|---|
| 2000 | TOTAL | 12628 |
| 2004 | TOTAL | 9474 |
| 2008 | TOTAL | 9474 |
| 2012 | TOTAL | 9474 |
| 2016 | TOTAL | 9474 |
| 2020 | 2ND ABSENTEE | 120 |
| 2020 | ABSENTEE | 1995 |
| 2020 | ABSENTEE BY MAIL | 1038 |
| 2020 | ADVANCED VOTING | 477 |
| 2020 | EARLY | 453 |
| 2020 | EARLY VOTE | 450 |
| 2020 | EARLY VOTING | 120 |
| 2020 | ELECTION DAY | 3737 |
| 2020 | FAILSAFE | 230 |
| 2020 | FAILSAFE PROVISIONAL | 230 |
| 2020 | IN-PERSON ABSENTEE | 230 |
| 2020 | MAIL | 145 |
| 2020 | ONE STOP | 500 |
| 2020 | PROV | 477 |
| 2020 | PROVISIONAL | 1832 |
| 2020 | TOTAL | 10059 |
| 2024 | ABSENTEE | 1518 |
| 2024 | EARLY | 132 |
| 2024 | EARLY VOTING | 2150 |
| 2024 | ELECTION DAY | 1872 |
| 2024 | FAILSAFE PROVISIONAL | 322 |
| 2024 | LATE EARLY VOTING | 18 |
| 2024 | MAIL-IN | 268 |
| 2024 | PROVISIONAL | 1094 |
| 2024 | TOTAL | 11329 |
| 2024 | VOTE CENTER | 36 |
| 2024 |  | 2795 |

### States reporting non-TOTAL modes

| year | states_with_breakdown |
|---|---|
| 2020 | AR, AZ, GA, IA, KY, MD, NC, OK, SC, UT, VA |
| 2024 | AR, AZ, IA, ID, LA, NC, NM, OK, PA, RI, SC, SD, TX, UT, WA, WI, WV, WY |

### Counties per year: TOTAL + breakdown vs breakdown only

| year | total_and_breakdown | breakdown_only |
|---|---|---|
| 2000 | 0 | 0 |
| 2004 | 0 | 0 |
| 2008 | 0 | 0 |
| 2012 | 0 | 0 |
| 2016 | 0 | 0 |
| 2020 | 28 | 849 |
| 2024 | 729 | 376 |

- Counties with BOTH a TOTAL row and breakdown rows: **757** (rule: keep TOTAL only)
- Counties with breakdown rows but NO TOTAL row: **1,225** (rule: sum the modes)

## 5. Parties

| party | rows |
|---|---|
| DEMOCRAT | 26092 |
| REPUBLICAN | 26092 |
| OTHER | 25392 |
| LIBERTARIAN | 10039 |
| GREEN | 6035 |
|  | 501 |

Silver keeps DEMOCRAT and REPUBLICAN and groups every other label as OTHER.

## 6. County FIPS anomalies

- Rows with missing FIPS: **52**
- Rows whose FIPS is not 5 digits after zero-padding: **21**
- Rows whose FIPS prefix does not match `state_po`: **4**

### Non-standard FIPS (e.g. cities reported apart from their county)

| state_po | county_name | county_fips | rows |
|---|---|---|---|
| MO | KANSAS CITY | 2938000 | 21 |

### Missing FIPS (e.g. statewide write-ins, overseas ballots)

| year | state_po | county_name | rows |
|---|---|---|---|
| 2000 | CT | STATEWIDE WRITEIN | 4 |
| 2000 | ME | MAINE UOCAVA | 4 |
| 2000 | RI | FEDERAL PRECINCT | 4 |
| 2004 | CT | STATEWIDE WRITEIN | 3 |
| 2004 | ME | MAINE UOCAVA | 3 |
| 2004 | RI | FEDERAL PRECINCT | 3 |
| 2008 | CT | STATEWIDE WRITEIN | 3 |
| 2008 | ME | MAINE UOCAVA | 3 |
| 2008 | RI | FEDERAL PRECINCT | 3 |
| 2012 | CT | STATEWIDE WRITEIN | 3 |
| 2012 | ME | MAINE UOCAVA | 3 |
| 2012 | RI | FEDERAL PRECINCT | 3 |
| 2016 | CT | STATEWIDE WRITEIN | 3 |
| 2016 | ME | MAINE UOCAVA | 3 |
| 2016 | RI | FEDERAL PRECINCT | 3 |
| 2020 | RI | FEDERAL PRECINCT | 4 |

### Alaska reporting units per year

Alaska is reported by election district, not by borough, so its units do not match Census counties. Alaska features are therefore computed at state level only.

| year | ak_units |
|---|---|
| 2000 | 41 |
| 2004 | 41 |
| 2008 | 41 |
| 2012 | 41 |
| 2016 | 41 |
| 2020 | 41 |
| 2024 | 41 |

## 7. Vote values

- Non-numeric or missing `candidatevotes`: **37**
- Negative `candidatevotes`: **0**
- Rows with `totalvotes = 0`: **50**

## 8. Duplicates

- Rows sharing the natural key ['year', 'state_po', 'county_fips', 'county_name', 'candidate', 'party', 'mode']: **1,522**
- Rows that are exact copies of another row: **166**

## 9. `totalvotes` vs sum of candidate votes (per county, after the mode rule)

- Counties compared: 22,076; counties with a difference: **197**
- Rule chosen: Silver recomputes the total from candidate votes and keeps MEDSL's `totalvotes` only as a control column.

| year | state_po | fips5 | sum_candidates | totalvotes | diff |
|---|---|---|---|---|---|
| 2024 | WI | 55079 | 928214.0 | 464107 | -464107.0 |
| 2024 | WI | 55025 | 731858.0 | 365929 | -365929.0 |
| 2024 | WI | 55133 | 551574.0 | 275787 | -275787.0 |
| 2024 | SC | 45045 | 526632.0 | 263316 | -263316.0 |
| 2024 | SC | 45019 | 429042.0 | 214521 | -214521.0 |
| 2024 | SC | 45051 | 411908.0 | 205954 | -205954.0 |
| 2024 | SC | 45079 | 364822.0 | 182411 | -182411.0 |
| 2024 | SC | 45083 | 311194.0 | 155597 | -155597.0 |
| 2024 | SC | 45091 | 300118.0 | 150059 | -150059.0 |
| 2024 | WI | 55009 | 298666.0 | 149333 | -149333.0 |
| 2024 | SC | 45063 | 293806.0 | 146903 | -146903.0 |
| 2024 | SC | 45015 | 225668.0 | 112834 | -112834.0 |
| 2024 | WI | 55087 | 223864.0 | 111932 | -111932.0 |
| 2024 | WI | 55101 | 215372.0 | 107686 | -107686.0 |
| 2024 | SC | 45013 | 208806.0 | 104403 | -104403.0 |

## 10. National totals vs official FEC totals (sanity check)

Totals after the mode rule, counties with a valid 5-digit FIPS only. A gap of a few tenths of a percent comes from rows without a usable county FIPS (section 6).

| year | DEMOCRAT | REPUBLICAN | OTHER | TOTAL | official | gap_pct |
|---|---|---|---|---|---|---|
| 2000 | 51,001,968 | 50,457,896 | 3,951,511 | 105,411,375 | 105,405,100 | 0.01 |
| 2004 | 58,794,438 | 61,895,920 | 1,488,768 | 122,179,126 | 122,295,345 | -0.1 |
| 2008 | 69,328,176 | 59,896,841 | 1,809,101 | 131,034,118 | 131,313,820 | -0.21 |
| 2012 | 65,645,010 | 60,635,967 | 2,626,832 | 128,907,809 | 129,085,410 | -0.14 |
| 2016 | 65,742,852 | 62,953,676 | 7,665,704 | 136,362,232 | 136,669,276 | -0.22 |
| 2020 | 81,155,712 | 74,192,521 | 2,991,458 | 158,339,691 | 158,429,631 | -0.06 |
| 2024 | 75,012,514 | 77,302,467 | 9,632,629 | 161,947,610 | 155,238,302 | 4.32 |

## 11. Project scope (2000-2020) vs out-of-scope years

Silver keeps only the project years. The table shows which anomalies the Silver rules really face; anything that appears only outside the scope (2024) is documented but never reaches Silver.

| metric (2000-2020) | value |
|---|---|
| blank_mode_rows | 0 |
| counties_breakdown_only | 849 |
| counties_total_and_breakdown | 28 |
| counties_totalvotes_mismatch | 0 |
| duplicate_rows_natural_key | 0 |
| exact_duplicate_rows | 0 |
| non_numeric_votes | 0 |
| rows | 72617 |
| rows_missing_fips | 52 |
| rows_nonstandard_fips | 21 |

### Rows with an empty `mode` (all years)

An empty mode acts as the county total when it is the only kind of row for the county, but some states mix it with TOTAL or breakdown rows (double counting): this is why the out-of-scope year shows a larger gap in section 10.

| year | state_po | rows |
|---|---|---|
| 2024 | ID | 176 |
| 2024 | NC | 1300 |
| 2024 | RI | 20 |
| 2024 | TX | 254 |
| 2024 | UT | 116 |
| 2024 | WA | 156 |
| 2024 | WI | 360 |
| 2024 | WV | 275 |
| 2024 | WY | 138 |
