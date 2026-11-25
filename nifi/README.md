# NiFi flows

Three process groups, running in Apache NiFi 1.27.0 (`https://localhost:8443/nifi`) and provisioned reproducibly via `scripts/setup_nifi_flows.py`.
The full step-by-step specification is in `docs/chunks/CHUNK_03_nifi_ingestion.md`.

| Process group | Path | Output |
|---|---|---|
| `BATCH_FILES` | `/data/raw/{medsl,census}` → hash → MinIO | `s3://bronze/landing/<source>/ingest_date=YYYY-MM-DD/<file>` |
| `CENSUS_API` | Census ACS API (2012, 2016, 2020) → JSON check → MinIO | `s3://bronze/landing/census/ingest_date=YYYY-MM-DD/acs5_<year>_county.json` |
| `LIVE_TO_KAFKA` | ListenHTTP `:8088/ingest` → ValidateJson → Kafka | topic `election_results` (key = `county_fips`) or `election_results_dlq` |

`schemas/election_event.schema.json` is the structural contract of a live event (tier 1 of quality).

`flows/` holds the flow definitions exported from NiFi (`Download flow definition`). NiFi never exports sensitive values, so these files are safe to commit. To restore on a fresh machine, run `bash scripts/lake.sh nifi-setup` or upload each JSON via the NiFi UI and fill in the sensitive parameters.
