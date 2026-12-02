# MEDSL 2024 precinct-level presidential returns (companion dataset)

Large companion dataset of the project: the 2024 US presidential results at the finest grain
published, the **precinct** (voting district). The original CSV (399.5 MB) exceeds GitHub's
100 MB file limit, so it is stored **uncompressed, partitioned by state**: one folder per
state, every file with the header, none over 45 MB.

```text
medsl_precinct_2024/
├── by_state/
│   ├── AK/part-00000.csv
│   ├── AL/part-00000.csv
│   ├── ...
│   ├── CA/part-00000.csv  part-00001.csv     (large states are split in two parts)
│   └── WY/part-00000.csv
├── _partitions.json            rows, size and files of every state + SHA-256 of the original CSV
├── MEDSL_README.md             MEDSL's own documentation (sources, warnings per state)
└── 2024-precincts-codebook.md  meaning of every column
```

| | |
|---|---|
| Source | MIT Election Data + Science Lab, *2024 Precinct-Level Election Returns*, Harvard Dataverse ([MEDSL election returns](https://dataverse.harvard.edu/dataverse/medsl_election_returns)) |
| Licence | see the dataset page on Harvard Dataverse |
| Original file | `PRESIDENT_precinct_general.csv`, 399,528,254 bytes, SHA-256 `a5bd58199717a37b9c02a39f4ecbc75142356e923ab953f970946b1c8e6c158c` |
| Partitioning | rows kept identical, only regrouped by `state_po` (2,291,376 rows in total, checked) |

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

## Read it

```python
# Spark (the whole country, 2.29 million rows)
df = (spark.read.option("header", True).option("recursiveFileLookup", True)
      .csv("data/external/medsl_precinct_2024/by_state"))

# pandas (one state)
import pandas as pd
ga = pd.read_csv("data/external/medsl_precinct_2024/by_state/GA/part-00000.csv", dtype=str)
```

## Status in the project

This dataset is **not read by the current pipeline**, which works on the county file
2000–2020 (`../../raw/medsl/`); nothing in the code reads `data/external/`. It is the input
of the next step of the project: extending the lakehouse to the precinct grain and to 2024.
The same MEDSL warnings apply as for the county file: select the right `mode` rows (a `TOTAL`
row and split modes of the same precinct must not be added together), and treat zero-vote
rows with care (see the codebook).
