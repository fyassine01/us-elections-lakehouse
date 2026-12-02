# US Elections Lakehouse

**Authors:** Yassine FARAH & Yassine AMARA · **Supervisor:** Pr. Lamia KARIM
ENSA Berrechid — Université Hassan 1er · 2026/2027 · fictitious client company: **VoxMetrics Analytics**

Big Data decision platform for US presidential results at county and state level:
**Lambda architecture + Medallion lakehouse (Bronze / Silver / Gold)**, fully local on
Docker Compose.

- **Batch layer:** MEDSL county returns 2000–2020 + US Census ACS API → NiFi → MinIO →
  Spark → Delta Lake (Bronze → Silver → Gold) → Spark SQL, Spark MLlib + MLflow
- **Speed layer:** election-night simulator → HTTP → NiFi → Kafka → Spark Structured
  Streaming → Delta Lake (Bronze → Silver → Gold live)
- **Reconciliation:** the live results of a run are compared with the batch truth, county
  by county, and every gap is explained
- **Serving:** PostgreSQL warehouse (star schema) → Streamlit dashboard; Airflow
  orchestration; Prometheus + Grafana monitoring; documented catalogue, lineage and GDPR

> The live stream is a **reproducible simulation** of 2020, not an official live feed.
> Model outputs are **experimental**, not forecasts. Only public aggregated data
> (county, state) is processed: no personal data (see `docs/gdpr_security.md`).

## Data and results at a glance

| | |
|---|---|
| **Data** ([`data/`](data/README.md)) | MEDSL county returns 2000–2020 (94,151 rows), Census ACS 2012/2016/2020 (~3,220 counties each), a simulated 2020 election night in 7 swing states (2,350 events with injected duplicates, late, corrupted and malformed ones), and a large companion dataset: the 2024 results per precinct (400 MB, 2.29 million rows, 201,762 precincts) |
| **Results** ([`results/`](results/README.md)) | 18/18 acceptance tests · 513/513 counties reconciled to the vote (31,065,426 = 31,065,426) · ROC-AUC 0.913 on 2020 · governance checks G1–G8 passed |
| **Report** | [`docs/Rapport_Technique_US_Elections_Lakehouse.pdf`](docs/Rapport_Technique_US_Elections_Lakehouse.pdf) (French, 20 pages) |

## Architecture

![Global architecture: Lambda + Medallion lakehouse](docs/architecture.png)

<details>
<summary>Text version of the data flow</summary>

```text
 BATCH   MEDSL CSV, Census API --> NiFi --> MinIO landing --> Spark batch --+
                                                                            |
 SPEED   Simulator --> NiFi --> Kafka --> Spark Structured Streaming ------+
                                                                            v
         Delta Lake on MinIO:  Bronze (raw) --> Silver (validated + quarantine) --> Gold
                                                                            |
         Gold --> Spark SQL, MLlib/MLflow, batch-vs-live reconciliation     |
         Gold --> PostgreSQL warehouse --> Streamlit dashboard <------------+
         Airflow orchestrates batch and scheduled jobs; Prometheus + Grafana monitor
```

</details>

## Requirements

- Docker Engine 24+ with Compose v2 (Windows: Docker Desktop + Git Bash or WSL2)
- 16 GB RAM recommended (12 GB minimum for Docker), 25 GB free disk
- `python3` / `python`, `curl` on the host (`make` optional — every target also runs via `bash scripts/lake.sh <target>`)

## Run it

Everything, from an empty machine (60–90 minutes the first time):

```bash
bash scripts/lake.sh run-all      # or: make run-all (list=1 shows the 13 steps; from=<step> resumes)
bash scripts/lake.sh acceptance   # or: make acceptance -> reports/acceptance/<time>/acceptance.md
```

Or step by step, part by part:

| Part | Commands (`make <t>` or `bash scripts/lake.sh <t>`) | Tests |
|---|---|---|
| 1 Foundation | `make env config build up check` | T01–T04 |
| 2 Data | `make data check2` | profiling |
| 3 NiFi | `make up-nifi nifi-setup check3` | T05, T07 |
| 4 Streaming | `make up-stream simulate-swing check4` | T06 |
| 5 Silver | `make bronze-batch silver-batch up-silver-live check5` | T08 |
| 6 Great Expectations | `make db-migrate gx check6` | T09 |
| 7 Gold + reconciliation | `make gold-batch`, `make gold-live run=swing2020`, `make check7` | T10, T11 |
| 8 MLlib + MLflow | `make up-mlflow train check8` | T12, T13 |
| 9 Airflow + warehouse | `make env-update db-migrate up-airflow dag-batch check9` | T14, T15 |
| 10 Dashboard | `make up-dashboard up-live-serving check10` | T16 |
| 11 Monitoring | `make up-monitoring check11` | T17 |
| 12 Governance | `make catalog governance check12` | T18 |

`bash scripts/lake.sh help` (or `make help`) lists every target.

## Screenshots

| Streamlit — election night (live) | Streamlit — swing states and flip model |
|---|---|
| ![Live count](docs/screenshots/st_live.png) | ![Swing states](docs/screenshots/st_swing.png) |
| **Streamlit — history 2000–2020** | **Streamlit — data quality and freshness** |
| ![History](docs/screenshots/st_history.png) | ![Quality](docs/screenshots/st_quality.png) |

| Grafana — platform overview | Airflow — `batch_pipeline` runs |
|---|---|
| ![Grafana](docs/screenshots/grafana.png) | ![Airflow grid](docs/screenshots/airflow_grid.png) |
| **NiFi — `LIVE_TO_KAFKA` flow** | **Great Expectations — Data Docs** |
| ![NiFi](docs/screenshots/nifi_live.png) | ![GX](docs/screenshots/gx_docs.png) |
| **MLflow — `state_flip_classifier` registry** | **MLflow — training runs** |
| ![MLflow model](docs/screenshots/mlflow_model.png) | ![MLflow runs](docs/screenshots/mlflow_runs.png) |
| **MinIO — Bronze bucket (Delta tables)** | **Spark — streaming queries** |
| ![MinIO](docs/screenshots/minio_bronze.png) | ![Spark](docs/screenshots/spark_bronze.png) |
| **Prometheus — alert rules** | **Prometheus — scrape targets** |
| ![Alerts](docs/screenshots/prom_alerts.png) | ![Targets](docs/screenshots/prom_targets.png) |

## Where to look (localhost only)

| Service | URL | Login |
|---|---|---|
| Streamlit dashboard | http://localhost:8501 | none (read-only data) |
| Grafana | http://localhost:3001 (`GRAFANA_HOST_PORT`, internal `:3000`) | `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD` |
| Airflow | http://localhost:8080 | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` |
| MLflow | http://localhost:5000 | none (localhost only) |
| NiFi | https://localhost:8443/nifi | `NIFI_USERNAME` / `NIFI_PASSWORD` |
| MinIO console | http://localhost:9001 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |
| Prometheus | http://localhost:9090 | none (localhost only) |
| Spark UI (streaming jobs) | http://localhost:4040, :4041, :4042 | none |
| PostgreSQL | localhost:15432 (`PG_HOST_PORT`, internal `:5432`), db `elections_dw`, schema `dw` | `DASHBOARD_DB_USER` (read-only) |
| Kafka (from the host) | localhost:29092 | none (localhost only) |

All credentials are random values generated in `.env` by `make env`. `.env` is never committed.

## Stop and reset

```bash
make stop                    # stop the containers of every profile, keep all data
make start                   # start again what "make stop" stopped
make down                    # remove containers of every profile, keep volumes (data)
make purge-run run=<id>      # delete one simulation run everywhere (dry=1 to preview, bronze=1 for raw data)
make reset-dangerous         # delete containers AND volumes: all lake, warehouse and Kafka data
```

## Repository

```text
us-elections-lakehouse/
├── README.md  docker-compose.yml  Makefile  .env.example
├── data/          the DATA: MEDSL + Census sources, a simulated election night, 2024 precincts (400 MB)  → data/README.md
├── results/       the RESULTS: 18/18 tests, reconciliation, quality, ML, governance  → results/README.md
├── docs/          technical report (PDF), architecture diagram, screenshots, catalogue, lineage, GDPR
├── presentation/  slides of the defence
│
├── spark/         Spark jobs (Bronze, Silver, Gold, ML), shared library, Spark SQL, tests
├── nifi/          the 3 NiFi flows and the live-event JSON contract
├── producer/      election-night simulator
├── airflow/       DAGs: batch_pipeline, refresh_serving, lakehouse_maintenance
├── dashboard/     Streamlit app (read-only role)
├── exporter/      Prometheus exporter of data and business metrics
│
├── kafka/  minio/  postgres/    bootstrap of topics, buckets/policies, databases/roles/warehouse
├── mlflow/  prometheus/  grafana/  statsd/   tracking server, scrape + alert rules, dashboard
├── scripts/       run_all (13 steps), acceptance (T01–T18), demo, data download, governance, purge
└── reports/       written at run time by the pipeline (not versioned; snapshot in results/)
```

## Documentation

| Document | Content |
|---|---|
| `docs/Rapport_Technique_US_Elections_Lakehouse.pdf` | technical report (French): problem, architecture and its justification, technical choices, ML results, governance and GDPR, limits |
| `docs/RUN_PROJECT.md` | how to run the whole project, step by step |
| `docs/data_catalog.md` | every dataset: owner, grain, source, frequency, quality, sensitivity, retention, real schema (`make catalog`) |
| `docs/lineage.md` | dataset and job lineage, Mermaid graph, impact analysis |
| `docs/data_dictionary.md` | meaning of every column, from the source to the dashboard |
| `docs/gdpr_security.md` | personal-data analysis, secrets, network, access rights, retention, deletion |

## Known limits

A simulation instead of a real feed; a single machine (Spark `local[*]`); Kafka, MLflow
and Prometheus without authentication (acceptable only because they listen on
localhost); a small ML dataset (51 states, a few elections); no Kafka consumer-lag
metric (Spark keeps its offsets in Delta checkpoints, not in a consumer group); a
documentary catalogue, not a metadata service.
