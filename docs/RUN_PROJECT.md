# How to run the US Elections Lakehouse

**Author:** Yassine FARAH

A local big-data platform for US presidential elections: a **Lambda** architecture
(batch history + live election night) on a **Medallion** lake (Bronze → Silver → Gold),
with Spark 3.5.1 + Delta Lake 3.2.0, MinIO, Kafka, NiFi, Airflow, Great Expectations,
Spark MLlib + MLflow, PostgreSQL, Streamlit, Prometheus and Grafana, all in Docker Compose.

```text
 MEDSL CSV ─┐                         BATCH LAYER (Airflow: batch_pipeline)
 Census API ┼─► NiFi ─► MinIO landing ─► Bronze ─► Silver ─► GX ─► Gold ─► MLlib/MLflow ─┐
            │                                                                           ├─► PostgreSQL ─► Streamlit
 Simulator ─┴─► NiFi ─► Kafka ─► Bronze live ─► Silver live ─► Gold live + predictions ─┘      Grafana
   (HTTP)        (DLQ)          SPEED LAYER (Structured Streaming, always on)
```

---

## 1. Requirements

| | Minimum | Notes |
|---|---|---|
| OS | Windows 10/11 (WSL2), Linux or macOS | Commands below run in **Git Bash** on Windows |
| Docker | Docker Desktop 4.x with Compose v2 | WSL2 backend on Windows |
| Memory for Docker | **9 GB** + swap | On a 16 GB PC, create `C:\Users\<you>\.wslconfig` (below), then restart Docker |
| Disk | ~35 GB free | Images, Delta tables, PostgreSQL |
| Host tools | `bash`, `python` 3, `curl`, `git` | Git for Windows provides bash and curl |

`C:\Users\<you>\.wslconfig` (Windows only; without it Docker gets 50 % of the RAM and
Spark jobs can be killed by the kernel when every service runs at once):

```ini
[wsl2]
memory=9GB
swap=8GB
```

Then: `wsl --shutdown` and start Docker Desktop again.

---

## 2. First run: build everything (once, 60–90 minutes)

```bash
cd us-elections-lakehouse
bash scripts/run_all.sh --list      # the 13 steps
bash scripts/run_all.sh             # everything, in order
```

| # | Step | What it does |
|---|---|---|
| 1 | `prereq` | Checks Docker, Compose, Python, curl and memory |
| 2 | `env` | Creates `.env` with random local secrets (never committed) |
| 3 | `build` | Builds the Spark, Airflow, MLflow, dashboard and exporter images |
| 4 | `core` | PostgreSQL, MinIO, Kafka + buckets, topics, warehouse schema; foundation tests |
| 5 | `data` | Downloads MEDSL (pinned version, MD5) and Census ACS (needs `CENSUS_API_KEY` in `.env`), profiling |
| 6 | `nifi` | Starts NiFi and provisions its 3 flows through the REST API |
| 7 | `stream` | Kafka → Bronze and Bronze → Silver streaming jobs |
| 8 | `orchestration` | MLflow, Spark job runner, Airflow |
| 9 | `batch` | Runs the `batch_pipeline` DAG: Bronze → Silver → GX → Gold → MLlib → PostgreSQL |
| 10 | `serving` | Streamlit dashboard, Prometheus, Grafana |
| 11 | `live` | Election-night simulation (7 swing states) + `refresh_serving` DAG |
| 12 | `governance` | Data catalogue, lineage, security/GDPR checks |
| 13 | `acceptance` | The 18 acceptance tests T01–T18 |

A step failed? Fix it, then resume: `bash scripts/run_all.sh --from <step>`. Every step is idempotent.

**Census key:** free at https://api.census.gov/data/key_signup.html, then put it in `.env`
as `CENSUS_API_KEY=...`. MEDSL needs a one-time browser download if Dataverse asks for its
guestbook (the script explains it).

---

## 3. The demo (≈ 45 minutes, ≈ 25 with --quick; platform already built)

```bash
bash scripts/demo.sh            # interactive: press Enter between steps
bash scripts/demo.sh --list     # the 10 steps
bash scripts/demo.sh --from 7   # resume at a step
bash scripts/demo.sh --auto     # rehearsal without pauses
DEMO_MINUTES=3 bash scripts/demo.sh            # shorter election night
bash scripts/demo.sh --with-batch              # also re-run the whole batch DAG live (+20–25 min)
```

| # | Step | What is shown | Proof on screen |
|---|---|---|---|
| 1 | `check` | Docker, images, data present | versions, memory |
| 2 | `platform` | Every service started and healthy | service table + URLs |
| 3 | `sources` | Real, pinned sources with provenance | manifest: size, SHA-256, source |
| 4 | `ingestion` | NiFi → Kafka, invalid JSON → dead-letter topic | NiFi UI + test events read back from Kafka |
| 5 | `batch` | Airflow batch DAG and the Gold layer in Spark SQL | last DAG runs, votes per state, flips |
| 6 | `quality` | Spark rules + Great Expectations, negative control | `dw.v_gx_latest`, HTML Data Docs |
| 7 | `live` | Election night in 7 swing states, corrupted events quarantined | Streamlit + Grafana live, warehouse checks T15 |
| 8 | `ml` | MLlib flip model without leakage, MLflow registry | MLflow UI, checks T12–T13 |
| 9 | `governance` | Catalogue, lineage, least privilege, GDPR | checks G1–G8 |
| 10 | `acceptance` | The 18 acceptance tests | `reports/acceptance/<time>/acceptance.md` |

### Web interfaces

| Service | URL | Login (values in `.env`) |
|---|---|---|
| Dashboard (Streamlit) | http://localhost:8501 | none |
| Airflow | http://localhost:8080 | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` |
| MLflow | http://localhost:5000 | none |
| Grafana | http://localhost:3001 | `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD` |
| Prometheus | http://localhost:9090 | none |
| NiFi | https://localhost:8443/nifi | `NIFI_USERNAME` / `NIFI_PASSWORD` (self-signed certificate) |
| MinIO console | http://localhost:9001 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |
| Spark UIs | http://localhost:4040 (Kafka → Bronze), :4041 (Silver live), :4042 (Gold live) | none |

All ports are bound to `127.0.0.1`: nothing is reachable from the network.

---

## 4. Everyday commands

```bash
bash scripts/lake.sh help        # every command (make <command> does the same)
bash scripts/lake.sh status      # containers and health
bash scripts/lake.sh stop        # stop everything, keep all data
bash scripts/lake.sh start       # restart what "stop" stopped
bash scripts/lake.sh logs airflow-scheduler
bash scripts/lake.sh psql        # SQL on the warehouse
bash scripts/lake.sh acceptance  # re-check the 18 tests (5–10 min)
bash scripts/lake.sh check9      # the acceptance test of one part (check1 … check12)
```

Evidence files: `reports/acceptance/` (T01–T18), `reports/gx/` (Great Expectations Data Docs),
`reports/profiling/`, `reports/dq/`, `docs/data_catalog.md`, `docs/lineage.md`.

---

## 5. Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `error waiting for container: unexpected EOF`, a Spark job dies, `Out of memory: Killed process (java)` | Docker has too little RAM: `.wslconfig` above (9 GB + swap), or stop what the demo step does not need |
| `.env: line N: … command not found` | A value with a space is unquoted in `.env`: write `KEY="10 seconds"` |
| `no such service` | Run commands from the project folder; use `bash scripts/lake.sh <command>` |
| Airflow task `SIGTERM` / zombie | The machine was overloaded; the operator re-attaches to the running Spark job on retry |
| Port 5432 already used | PostgreSQL is published on host port **15432** (`PG_HOST_PORT` in `.env`) |
| NiFi page "not secure" | Self-signed certificate, local only: accept it in the browser |
| Disk full on Windows | `docker builder prune -f`; compact Docker's disk with `diskpart` (`compact vdisk`) while Docker is stopped |
