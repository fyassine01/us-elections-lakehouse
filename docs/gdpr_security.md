# GDPR, security and data governance — US Elections Lakehouse

This document is the governance part of the project (guide section 16, test T18).
It goes with the data catalogue (`docs/data_catalog.md`, generated from
`docs/catalog.yml`) and the lineage (`docs/lineage.md`). Everything stated here
is checked by `make governance` where a check is possible; the rest is a
documented decision.

## 1. What data the project processes

| Data | Origin | Level | Personal data? |
|---|---|---|---|
| Presidential results 2000–2020 | MEDSL, Harvard Dataverse (public) | county × candidate × mode | No: vote counts, no voter |
| ACS 5-year estimates (population, income, education) | US Census Bureau API (public) | county | No: published statistical aggregates |
| Live events | the project's simulator, replaying MEDSL 2020 | county | No: generated, and labelled `is_simulated` |
| Model scores | the project's MLlib model | state | No |
| Technical metadata (quality, freshness, GX, Kafka offsets) | the pipeline | job run | No |
| Operator login in purge audit records, Airflow/NiFi/Grafana user names | the platform | user | **Yes, minimal** (see §4) |

No dataset contains a natural person's name, address, identifier, voter file or
individual vote. Candidate names appear in the MEDSL source: they are public
figures acting in a public role, published by the official returns. They stay in
Bronze and in the raw form of quarantined rows; the validated Silver tables keep
only the party totals (D / R / other) per county, so candidate names do not reach
Gold, the warehouse or the dashboard.

## 2. Aggregated is not automatically anonymous: the small-county analysis

The guide asks us not to call aggregated data "anonymous" without analysis. Our
analysis:

- **Risk.** In a very small county (the smallest have under 100 voters), a
  result where one party gets 100 % of the votes would reveal how every voter of
  that county voted (attribute disclosure). The same risk exists, in principle,
  for a candidate with 1 or 2 votes in a tiny county.
- **Why it is acceptable here.** These counts are official public records,
  published by the states and redistributed by MEDSL; the project adds no new
  disclosure. We never join them with any data about persons (no voter file, no
  individual survey). The ACS figures are already protected by the Census
  Bureau's disclosure avoidance (estimates with margins of error, no small cells).
- **What we do anyway (minimisation).** The dashboard shows county results
  exactly as officially published (party totals and shares), with no extra
  attribute about voters; the analytical cube groups counties into bands (size,
  income, education); the model works at state level.
- **Conclusion.** We describe the data as **public aggregated statistics with a
  low residual re-identification risk**, not as "anonymous data". If the project
  ever received data below the county level (precincts) or any person-level
  data, this analysis would have to be redone first (minimum cell size, suppression
  of cells under a threshold).

## 3. Legal basis and purpose (if GDPR applied)

The project processes public, non-personal statistics for an educational
purpose. The only personal data are the operators' account names (§4), processed
for the security and accountability of the platform (legitimate interest), kept
locally and never shared.

## 4. Personal data of the operators

| Where | What | Retention | How to delete |
|---|---|---|---|
| `reports/governance/purge-*.json` | operator login (`PURGE_OPERATOR`, default `$USER`) | project duration | delete the file |
| Airflow metadata DB | admin user name, task logs | project duration | `make reset-dangerous` or Airflow UI |
| NiFi, Grafana | single admin account name | project duration | change in `.env` and restart |

## 5. Secrets

- Every secret lives in `.env`, created by `make env` with random values
  (`scripts/generate_env.sh`), mode 600. `.env` is in `.gitignore`; only
  `.env.example` (placeholders like `change_me_*`) is versioned.
- No secret is written in code, compose file, notebooks, reports or the raw-data
  manifest (the Census API key is passed in the request and never stored).
- `make governance` checks: `.env` ignored, not tracked by Git, mode 600 (or NTFS
  user-profile ACL on Windows); no value of `.env` appears in any tracked file;
  no `change_me_*` value left in `.env`.
- Rotation: edit `.env`, then recreate the services (`docker compose up -d`).
  PostgreSQL passwords are set at the first start only: change them with
  `ALTER ROLE ... PASSWORD` as well.

## 6. Network exposure

- Every published port is bound to **127.0.0.1**: nothing is reachable from the
  local network. `make governance` checks the rendered compose file for every
  profile.
- Services talk to each other on the private Docker network only (the exporters,
  spark-runner, statsd-exporter publish no port).
- Honest limits of a local demonstration: Kafka uses PLAINTEXT without
  authentication, MLflow and Prometheus have no login. This is acceptable only
  because they listen on localhost; a shared or cloud deployment would need TLS
  and SASL for Kafka, an authenticating proxy for MLflow and Prometheus, and a
  secret manager instead of `.env`.

## 7. Access rights (least privilege)

| Identity | Used by | Rights |
|---|---|---|
| `POSTGRES_USER` (owner) | Spark jobs, `publish_dw`, `purge_run`, Airflow metadata | read/write schemas `dw` and `stage`, DDL |
| `DASHBOARD_DB_USER` (read-only) | Streamlit, lakehouse-exporter, `inspect_dw` | `SELECT` on schema `dw` only, read-only sessions |
| `MINIO_ROOT_USER` | `minio-init` only | MinIO administration (buckets, users, policies) |
| `S3_ACCESS_KEY` (policy `lakehouse-rw`) | Spark, MLflow | objects of buckets `bronze`, `silver`, `gold`, `mlflow` only; buckets are private (no anonymous access) |
| `NIFI_USERNAME` | NiFi UI (HTTPS 8443) | flow design |
| `AIRFLOW_ADMIN_USER` | Airflow UI | DAGs |
| `SPARK_RUNNER_TOKEN` | Airflow → spark-runner | run one job of an allow-list (`runner/`), never arbitrary code |
| `GRAFANA_ADMIN_USER` | Grafana UI | dashboards; sign-up and anonymous access disabled |

Data layers are protected by their write path: Bronze tables are
`delta.appendOnly=true` (no UPDATE/DELETE except the governed purge, §9);
consumers read Gold or the warehouse, never Bronze.

## 8. Retention by layer

| Layer / store | Retention | Mechanism |
|---|---|---|
| Raw files (`data/raw`, landing) | project duration, with SHA-256 provenance | `data/raw/_manifest.json` |
| Bronze Delta | project duration (history); simulation runs until `make purge-run` | append-only |
| Silver, Gold | recomputable; simulation runs until `make purge-run` | full recompute or per-run replace |
| Delta old versions (time travel) | 7 days | `make maintain` / weekly DAG: VACUUM 168 h |
| Kafka topics | 7 days | topic retention |
| PostgreSQL facts | project duration; live runs until purge | `ON DELETE CASCADE` from `dw.live_run` |
| Prometheus | 15 days | `--storage.tsdb.retention.time` |
| MLflow | every model version | registry (explicit deletion in the UI) |
| Reports (GX, reconciliation, acceptance, governance) | project duration | `reports/`, not versioned |

## 9. Deleting test data (procedure)

Simulation runs are test data. One command removes a run everywhere it went:

```bash
make purge-run run=swing2020 dry=1     # 1. see what would be deleted
make purge-run run=swing2020           # 2. Silver, Gold, warehouse, simulator files, reports
make purge-run run=swing2020 bronze=1  # 2b. ... and the raw Bronze messages
```

- The live services are stopped during the purge and restarted after.
- Bronze's append-only protection is lifted for the DELETE only and set back in a
  `finally` block.
- The purge writes an audit record `reports/governance/purge-<run>-<time>.json`
  (who, when, what, how many rows).
- Physical deletion: Delta files leave storage at the next VACUUM (after 7
  days); Kafka messages expire after 7 days. Before that, they are reachable only
  by time travel or by reading Kafka directly, with the owner credentials.
- To delete everything: `make reset-dangerous` (all volumes).

## 10. Provenance and traceability

- Every raw file: source URL, download time and SHA-256 in `data/raw/_manifest.json`;
  NiFi adds `sha256`, `source` and `ingest_date` to every landed object.
- Every Bronze row: `ingestion_ts`, `ingest_date`, `source`, Kafka coordinates.
- Every Silver row: `_silver_ts`; every rejected row is kept in `_quarantine` with
  the failed rules; every Gold row `_gold_ts`.
- Every model: MLflow run with parameters, metrics, the Delta version of
  `gold/ml_features`, and a model card.
- Every run: `run_id` from the simulator to `dw.live_run` (see `docs/lineage.md`).

## 11. Honest labels

- The live stream is a **simulation**: the dashboard shows a permanent banner and
  every live row carries `is_simulated`.
- Model outputs are **experimental** (`is_experimental`), not forecasts.
- The catalogue is a **documentary catalogue** in Git, regenerated by
  `make catalog`, not an automated metadata service.
