# Data

The two public datasets used by the batch layer are versioned here, byte for byte, so the
project runs without any download. Their provenance (URL, date, size, SHA-256, licence) is
recorded in [`raw/_manifest.json`](raw/_manifest.json).

| File | Source | Size | Rows | Licence |
|---|---|---|---|---|
| `raw/medsl/countypres_2000-2024.csv` | MIT Election Data + Science Lab, *County Presidential Election Returns 2000–2024*, Harvard Dataverse, [doi:10.7910/DVN/VOQCHQ](https://doi.org/10.7910/DVN/VOQCHQ) v20.0 (MD5 checked against Dataverse) | 9.75 MB | 94,151 | CC0 1.0 |
| `raw/census/acs5_2012_county.json` | US Census Bureau, ACS 5-year API, vintage 2012 | 0.30 MB | 3,221 counties | Public domain |
| `raw/census/acs5_2016_county.json` | same, vintage 2016 | 0.30 MB | 3,220 counties | Public domain |
| `raw/census/acs5_2020_county.json` | same, vintage 2020 | 0.30 MB | 3,221 counties | Public domain |

The live election-night stream is not stored: `producer/` generates it on demand (a
deterministic replay of 2020 in seven swing states, with duplicates, late and corrupted
events injected on purpose; every event carries `is_simulated = true`).

## Re-create or check the data

```bash
bash scripts/lake.sh data             # verify (MD5 / SHA-256) or download, then profile the sources
bash scripts/lake.sh data-census      # call the Census ACS API again
bash scripts/lake.sh data-synthetic   # offline fallback: synthetic files with the same schema
```

Since 2026, MEDSL asks for a guestbook form before any download: `scripts/download_medsl.py`
then explains how to fetch the file once in a browser, and checks its MD5 against Dataverse.

The other folders (`processed/`, `export/`, `synthetic/`, `nifi_failed/`) are filled by the
pipeline at run time and are not versioned.
