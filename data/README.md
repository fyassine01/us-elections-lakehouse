# Data

All the data used by the project is here, so it runs without any download.

```text
data/
├── raw/                          source data of the BATCH layer (versioned byte for byte)
│   ├── _manifest.json            provenance: URL, date, size, SHA-256 / MD5, licence of each file
│   ├── medsl/countypres_2000-2024.csv
│   └── census/acs5_{2012,2016,2020}_county.json
├── sample/
│   └── election_night_2020/      one run of the SPEED layer (simulated election night)
│       ├── events.jsonl          every event sent to NiFi, in order, anomalies included
│       ├── truth.csv             expected final count per county (reconciliation target)
│       └── manifest.json         run parameters and counts of injected anomalies
└── external/
    └── medsl_precinct_2024/      large companion dataset: 2024 results per precinct
        ├── by_state/<state>/part-*.csv   400 MB uncompressed, 2,291,376 rows, 201,762 precincts
        └── README.md             provenance, SHA-256, full profile
```

The other folders (`processed/`, `export/`, `synthetic/`, `nifi_failed/`) are filled by the
pipeline at run time and are not versioned.

## 1. Source data (batch layer)

| File | Source | Size | Rows | Licence |
|---|---|---|---|---|
| `raw/medsl/countypres_2000-2024.csv` | MIT Election Data + Science Lab, *County Presidential Election Returns 2000–2024*, Harvard Dataverse, [doi:10.7910/DVN/VOQCHQ](https://doi.org/10.7910/DVN/VOQCHQ) v20.0 (MD5 checked against Dataverse) | 9.75 MB | 94,151 | CC0 1.0 |
| `raw/census/acs5_2012_county.json` | US Census Bureau, ACS 5-year API, vintage 2012 | 0.30 MB | 3,221 counties | Public domain |
| `raw/census/acs5_2016_county.json` | same, vintage 2016 | 0.30 MB | 3,220 counties | Public domain |
| `raw/census/acs5_2020_county.json` | same, vintage 2020 | 0.30 MB | 3,221 counties | Public domain |

The project uses the elections 2000–2020 (72,617 rows); 2024 is kept in the file as published.

**MEDSL** — one row per county, election, candidate and voting mode:

```csv
"state","county_name","year","state_po","county_fips","office","candidate","party","candidatevotes","totalvotes","version","mode"
"ALABAMA","AUTAUGA",2024,"AL","1001","US PRESIDENT","CHASE OLIVER","LIBERTARIAN",65,28281,"20260225","TOTAL"
```

**Census ACS** — a JSON array, first row = header (codes explained in `raw/_manifest.json`):

```json
["NAME", "B01003_001E", "B19013_001E", "B15003_001E", "B15003_022E", "B15003_023E", "B15003_024E", "B15003_025E", "state", "county"]
["Autauga County, Alabama", "55639", "57982", "37860", "6320", "3399", "504", "498", "01", "001"]
```

(total population, median household income, population 25+, bachelor's, master's,
professional and doctorate degrees, state and county FIPS)

## 2. Companion dataset: 2024 results per precinct

[`external/medsl_precinct_2024/`](external/medsl_precinct_2024/README.md) holds the MEDSL 2024
presidential returns at the finest published grain, the precinct: **399.5 MB, 2,291,376 rows,
201,762 precincts in 3,143 counties**, uncompressed and partitioned by state (one folder per state,
no file over 45 MB, to fit GitHub's 100 MB file limit). It was
collected and profiled for the next step of the project (precinct grain and 2024); the current
pipeline does not read it.

## 3. Simulated election night (speed layer)

`producer/` replays the real 2020 result county by county in 7 swing states (AZ, GA, MI,
NC, NV, PA, WI: 513 counties) as cumulative snapshots, and injects errors on purpose. The
run in `sample/election_night_2020/` is the one checked by the acceptance campaign
(see [`../results/`](../results/README.md)):

| Events | valid | late | duplicate | corrupted | malformed JSON |
|---|---|---|---|---|---|
| count | 2,210 | 41 | 76 | 14 | 9 |

One line of `events.jsonl` (`body` is what is POSTed to NiFi):

```json
{"send_at_s": 2.608, "kind": "valid", "body": "{\"run_id\": \"demo-20261127T112019\", \"event_id\": \"demo-20261127T112019-2020-13207-001\", \"event_ts\": \"2026-11-27T11:30:59.707Z\", \"election_year\": 2020, \"update_seq\": 1, \"state_po\": \"GA\", \"county_fips\": \"13207\", \"county_name\": \"Monroe\", \"votes_dem\": 1560, \"votes_rep\": 5146, \"votes_other\": 60, \"total_votes_counted\": 6766, \"expected_total_votes\": null, \"expected_reliable\": false, \"pct_reporting\": null, \"source\": \"simulator\", \"is_simulated\": true}"}
```

Every event carries `is_simulated = true`: this is a reproducible simulation, not an
official live feed.

## 4. Re-create or check the data

```bash
bash scripts/lake.sh data             # verify (MD5 / SHA-256) or download, then profile the sources
bash scripts/lake.sh data-census      # call the Census ACS API again
bash scripts/lake.sh data-synthetic   # offline fallback: synthetic files with the same schema
bash scripts/lake.sh simulate-swing   # generate and send a new election night
```

Since 2026, MEDSL asks for a guestbook form before any download: `scripts/download_medsl.py`
then explains how to fetch the file once in a browser, and checks its MD5 against Dataverse.

Detailed meaning of every column, from the source to the dashboard: [`../docs/data_dictionary.md`](../docs/data_dictionary.md).
