# MEDSL 2024 precinct-level presidential returns (companion dataset)

Large companion dataset collected for the project: the 2024 US presidential results at the
finest grain published, the **precinct** (voting district). It is stored compressed because
the CSV (400 MB) exceeds GitHub's 100 MB file limit.

| | |
|---|---|
| File | `medsl_2024_precinct_president.zip` (13.5 MB) → `PRESIDENT_precinct_general.csv` (399.5 MB) + `README.md` + `2024-precincts-codebook.md` |
| Source | MIT Election Data + Science Lab, *2024 Precinct-Level Election Returns*, Harvard Dataverse ([MEDSL election returns](https://dataverse.harvard.edu/dataverse/medsl_election_returns)) |
| Licence | see the dataset page on Harvard Dataverse |
| SHA-256 of the zip | `914c7539d4bf263992a04d90c23aea534422679c1dc2741721ebad13f9767598` |

## Profile (computed on the full file)

| Measure | Value |
|---|---|
| Rows | **2,291,376** (24× the county file used by the pipeline) |
| Columns | 24 |
| Election | 2024 general, office `US PRESIDENT` only |
| States | 51 (50 states + DC) |
| Counties | 3,143 |
| Distinct precincts | **201,762** |
| Distinct candidates | 426 (including write-ins) |
| Voting modes | `TOTAL` 1,422,328 rows; `ELECTION DAY` 210,667; `ABSENTEE` 155,353; `EARLY VOTING` 146,345; `PROVISIONAL` 118,858; … |

Columns: `precinct, office, party_detailed, party_simplified, mode, votes, county_name, county_fips,
jurisdiction_name, jurisdiction_fips, candidate, district, dataverse, year, stage, state, special,
writein, state_po, state_fips, state_cen, state_ic, date, magnitude`.

## Status in the project

This file is **not read by the current pipeline**, which works on the county file
2000–2020 (`../../raw/medsl/`). Nothing reads `data/external/`. It is kept here for the next
step of the project: extending the lakehouse to the precinct grain and to 2024. The same
MEDSL warnings apply as for the county file: select the right `mode` rows (a `TOTAL` row and
split modes of the same precinct must not be added together), and treat zero-vote rows with
care (see the codebook inside the zip).

Read it without extracting:

```python
import zipfile, pandas as pd
z = zipfile.ZipFile("medsl_2024_precinct_president.zip")
df = pd.read_csv(z.open("PRESIDENT_precinct_general.csv"), dtype=str, nrows=5)
```
