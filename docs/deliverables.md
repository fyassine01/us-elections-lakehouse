# Deliverables

**Team:** Yassine FARAH & Yassine AMARA · **Supervisor:** Pr. Lamia KARIM ·
ENSA Berrechid — Université Hassan 1er · 2026/2027

## 1. Git repository

| Required item | Where |
|---|---|
| README | [`README.md`](../README.md): architecture, how to run, screenshots, URLs, limits |
| docker-compose | [`docker-compose.yml`](../docker-compose.yml) (25 services, profiles) + [`.env.example`](../.env.example) (no real secret) |
| Dataset | [`data/`](../data/README.md): MEDSL 2000–2020 (CC0) and Census ACS 2012/2016/2020 (public domain) with their provenance manifest, plus a simulated election night (`data/sample/`) |
| Data generation scripts | `scripts/download_medsl.py`, `scripts/fetch_census.py`, `scripts/generate_synthetic.py`, and the election-night simulator in `producer/` |
| Dockerfiles | `spark/`, `airflow/`, `mlflow/`, `dashboard/`, `exporter/`, `producer/` |
| Code | `spark/` (jobs, library, SQL, tests), `nifi/`, `airflow/`, `producer/`, `dashboard/`, `exporter/` |
| SQL scripts | `postgres/init/`, `spark/sql/` |
| Start / stop | `README.md` ("Run it", "Stop and reset"), [`docs/RUN_PROJECT.md`](RUN_PROJECT.md), `scripts/run_all.sh` |

Never versioned (see `.gitignore`): `.env`, data derived at run time, `reports/`.

## 2. Technical report

[`Rapport_Technique_US_Elections_Lakehouse.pdf`](Rapport_Technique_US_Elections_Lakehouse.pdf)
(French, 19 pages): problem, architecture and its justification, technical choices, ML
results, governance and GDPR, limits.

## 3. Presentation

[`presentation/`](../presentation/README.md): slides of the 15-minute defence.

## 4. Evidence

A snapshot of the official campaign (18/18) is versioned in [`results/`](../results/README.md); the commands below regenerate it.

| What | How to reproduce |
|---|---|
| 18 acceptance tests T01–T18 | `make acceptance` → `reports/acceptance/<time>/acceptance.md` |
| Data quality (Great Expectations) | `make gx` → `reports/gx/` (Data Docs) |
| Batch vs live reconciliation | `make check7` → `reports/reconciliation/<run>.md` |
| Governance and security checks G1–G8 | `make governance` |
| Interface screenshots | [`docs/screenshots/`](screenshots/) |

## 5. Contributions

Yassine FARAH and Yassine AMARA built the project together from the start: design of the
Lambda + Medallion architecture, ingestion (NiFi, Kafka), processing and quality (Spark,
Delta Lake, Great Expectations), analytics and ML (Spark SQL, MLlib, MLflow), serving
(Airflow, PostgreSQL, Streamlit), monitoring (Prometheus, Grafana), governance, the
report and the presentation. Every commit of this repository is co-authored by both.
