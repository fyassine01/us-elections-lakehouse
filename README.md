# US Elections Lakehouse

**Author:** Yassine FARAH

Big Data decision platform for US presidential results (county and state level):
**Lambda architecture + Medallion lakehouse (Bronze / Silver / Gold)** on Docker Compose.

- **Batch path:** MEDSL county results CSV (2000-2020) + US Census ACS API → NiFi → Spark batch → Delta Lake
- **Speed path:** Python simulator → HTTP → NiFi → Kafka → Spark Structured Streaming → Delta Lake
- **Serving:** Spark SQL Gold tables → PostgreSQL warehouse → Streamlit; Spark MLlib + MLflow; Airflow orchestration; Prometheus + Grafana

> The live stream is a **reproducible simulation**, not an official live results feed.
> Only public, aggregated (county/state) data is processed: no personal data.

## Quick start (chunk 1: foundation)

Run these in **Git Bash** (Windows), WSL, Linux or macOS. `make <target>` works too where `make` is installed.

```bash
bash scripts/lake.sh env      # create .env with random local secrets (never commit it)
bash scripts/lake.sh config   # T01 validate docker-compose.yml
bash scripts/lake.sh build    # build the Spark 3.5.1 + Delta 3.2.0 image (~10 min the first time)
bash scripts/lake.sh up       # PostgreSQL + MinIO + Kafka, buckets and topics
bash scripts/lake.sh check    # all chunk-1 acceptance tests
```

| Service | URL (localhost only) |
|---|---|
| MinIO console | http://localhost:9001 (root user from `.env`) |
| MinIO S3 API | http://localhost:9000 |
| PostgreSQL | localhost:15432, db `elections_dw` (containers: `postgres:5432`) |
| Kafka (from host) | localhost:29092 (containers: `kafka:9092`) |

Step-by-step guides: [docs/chunks/](docs/chunks/) · source data dictionary: [docs/data_dictionary.md](docs/data_dictionary.md)

## Data (chunk 2)

```bash
bash scripts/lake.sh data-medsl      # verifies + registers the MEDSL CSV (guestbook: download it once by hand)
bash scripts/lake.sh data-census     # needs CENSUS_API_KEY in .env (free key)
bash scripts/lake.sh profile         # reports/profiling/
bash scripts/lake.sh check2          # chunk-2 acceptance tests
```

## Ingestion (chunk 3: Apache NiFi 1.27.0)

```bash
bash scripts/lake.sh up-nifi         # start NiFi (https://localhost:8443/nifi)
bash scripts/lake.sh nifi-setup      # provision BATCH_FILES, CENSUS_API, LIVE_TO_KAFKA & export flows
bash scripts/lake.sh nifi-test       # T05: send test events -> Kafka + DLQ
bash scripts/lake.sh check3          # all chunk-3 acceptance tests (T03n, T05, T07)
```

## Streaming & Simulator (chunk 4)

```bash
docker compose build producer        # build stdlib-only simulator image
bash scripts/lake.sh up-stream       # start Kafka -> Bronze Delta streaming (Spark UI :4040)
bash scripts/lake.sh simulate-swing  # 7 swing states, 5 min replay
bash scripts/lake.sh inspect-live    # inspect bronze/election_live and DLQ
bash scripts/lake.sh check4          # chunk-4 acceptance test T06
```

## Silver Quality, Deduplication & Quarantine (chunk 5)

```bash
bash scripts/lake.sh test-rules      # 11 unit tests of Silver rules (no services needed)
bash scripts/lake.sh bronze-batch    # landing -> Bronze Delta (medsl_history, census_acs)
bash scripts/lake.sh silver-batch    # Bronze -> Silver batch (history_county, census_county)
bash scripts/lake.sh up-silver-live  # continuous Bronze -> Silver live MERGE (Spark UI :4041)
bash scripts/lake.sh check5          # chunk-5 acceptance test T08
```

## Great Expectations Validation Reports (chunk 6)

```bash
bash scripts/lake.sh db-migrate      # apply postgres/init/30-gx-validations.sql to the running DB
bash scripts/lake.sh gx              # 5 GX 0.18.21 suites -> HTML Data Docs + JSON + dw.gx_validations
bash scripts/lake.sh check6          # chunk-6 acceptance test T09
```

Open `reports/gx/gx/uncommitted/data_docs/local_site/index.html` in a browser
(Windows: `start reports/gx/gx/uncommitted/data_docs/local_site/index.html`).
The quarantine suite is a **negative control**: it must fail, and every quarantined
row must be caught by at least one expectation. Guide: `docs/chunks/CHUNK_06_great_expectations.md`.

## Gold Layer, Spark SQL Cube & Lambda Reconciliation (chunk 7)

```bash
bash scripts/lake.sh gold-batch      # Silver -> Gold batch (state_history, county_history, county_features, election_cube)
bash scripts/lake.sh gold-live       # Speed layer Gold (state_live, county_live_final) + Lambda reconciliation + report
bash scripts/lake.sh up-gold-live    # continuous 30 s Gold live rebuild service (Spark UI :4042)
bash scripts/lake.sh gold-sql        # run the 8 Spark SQL analytics / cube / Delta history queries
bash scripts/lake.sh inspect-gold    # acceptance checks T10a-e and T11a-e
bash scripts/lake.sh check7          # chunk-7 acceptance test (T10 + T11 end-to-end)
```

Reconciliation reports are written to `reports/reconciliation/<run_id>.md` (and `.json`).
Guide: `docs/chunks/CHUNK_07_gold_reconciliation.md`.

## Machine Learning with Spark MLlib & MLflow (chunk 8)

```bash
bash scripts/lake.sh up-mlflow       # build & start MLflow 2.14.1 server (http://localhost:5000)
bash scripts/lake.sh train           # build gold/ml_features, train RF vs GBT (time-ordered folds), register @current
bash scripts/lake.sh predict-live    # score latest simulation run -> gold/state_predictions
bash scripts/lake.sh inspect-ml      # acceptance checks T12a-e and T13a-d
bash scripts/lake.sh check8          # chunk-8 acceptance test (T12 + T13 end-to-end)
```

Model cards are written to `reports/ml/flip-<ts>.md` and logged as MLflow artifacts (`us-elections-flip`, model `state_flip_classifier@current`).
Guide: `docs/chunks/CHUNK_08_mllib_mlflow.md`.

## Airflow Orchestration & PostgreSQL Warehouse (chunk 9)

```bash
bash scripts/lake.sh env-update      # add Airflow & Spark runner secrets to .env
bash scripts/lake.sh db-migrate      # apply postgres/init/40-serving-runs.sql
bash scripts/lake.sh up-airflow      # start spark-runner + Airflow 2.9.3 (http://localhost:8080)
bash scripts/lake.sh dag-batch       # unpause & trigger batch_pipeline DAG (T14)
bash scripts/lake.sh dag-live        # unpause & trigger refresh_serving DAG
bash scripts/lake.sh publish-dw      # atomic Gold -> stage -> dw publishing
bash scripts/lake.sh maintain        # Delta OPTIMIZE + VACUUM (168 h retention)
bash scripts/lake.sh inspect-dw      # acceptance checks T15a-g as read-only dashboard_ro role
bash scripts/lake.sh check9          # chunk-9 acceptance test (T14 + T15 end-to-end)
```

Guide: `docs/chunks/CHUNK_09_airflow_serving.md`.

## Streamlit Decision Dashboard (chunk 10)

```bash
bash scripts/lake.sh env-update       # add DASHBOARD_REFRESH_SECONDS=15 to .env
bash scripts/lake.sh dashboard-test   # 15 unit tests (indicators, SQL safety, headless empty-DB waiting check)
bash scripts/lake.sh up-dashboard     # build & start Streamlit 1.39.0 (http://localhost:8501)
bash scripts/lake.sh dashboard-smoke  # T16 headless smoke check against real warehouse
bash scripts/lake.sh up-live-serving  # start silver-live + gold-live + publish-live for ~1 min live updates
bash scripts/lake.sh check10          # chunk-10 acceptance test T16 end-to-end
```

Guide: `docs/chunks/CHUNK_10_streamlit_dashboard.md`.

## Monitoring with Prometheus & Grafana (chunk 11)

```bash
bash scripts/lake.sh env-update         # add GRAFANA_ADMIN_USER / GRAFANA_ADMIN_PASSWORD to .env
python grafana/build_dashboard.py       # generate grafana/dashboards/lakehouse-overview.json (24 panels)
bash scripts/lake.sh prom-check         # promtool config + alert rule unit tests
bash scripts/lake.sh exporter-test      # 5 unit tests of lakehouse-exporter
bash scripts/lake.sh up-monitoring      # start Prometheus (:9090), Grafana (:3001), and exporters
bash scripts/lake.sh metrics            # inspect live lakehouse_* metrics
bash scripts/lake.sh check11            # chunk-11 acceptance test T17 end-to-end
```

Guide: `docs/chunks/CHUNK_11_prometheus_grafana.md`.
