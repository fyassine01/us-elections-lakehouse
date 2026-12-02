# Acceptance campaign 20261127T114722Z

- Simulation run checked: `demo-20261127T112019`
- Host: MINGW64_NT-10.0-26200 3.5.7-463ebcdc.x86_64, Docker 29.7.2
- Result: 18 / 18 passed

| Test | What | Result | Time | Evidence |
|---|---|---|---:|---|
| T01 | docker compose config valid | PASS | 1 s | [T01.log](T01.log) |
| T02 | PostgreSQL healthy | PASS | 3 s | [T02.log](T02.log) |
| T03 | Kafka healthy | PASS | 7 s | [T03.log](T03.log) |
| T04 | MinIO buckets bronze/silver/gold/mlflow | PASS | 5 s | [T04.log](T04.log) |
| T05 | NiFi -> Kafka (valid, invalid, malformed) | PASS | 43 s | [T05.log](T05.log) |
| T06 | Kafka -> Bronze Delta (stream) | PASS | 211 s | [T06.log](T06.log) |
| T07 | MEDSL file in Bronze (landing + Delta) | PASS | 8 s | [T07.log](T07.log) |
| T08 | Silver quality (valid, quarantine, dedup) | PASS | 129 s | [T08.log](T08.log) |
| T09 | Great Expectations JSON report | PASS | 4 s | [T09.log](T09.log) |
| T10 | Gold tables + Spark SQL | PASS | 98 s | [T10.log](T10.log) |
| T11 | Lambda reconciliation batch vs live | PASS | 147 s | [T11.log](T11.log) |
| T12 | Spark MLlib model | PASS | 108 s | [T12.log](T12.log) |
| T13 | MLflow run + registered model | PASS | 1 s | [T13.log](T13.log) |
| T14 | Airflow batch DAG succeeded | PASS | 14 s | [T14.log](T14.log) |
| T15 | PostgreSQL warehouse fed | PASS | 18 s | [T15.log](T15.log) |
| T16 | Streamlit indicators | PASS | 12 s | [T16.log](T16.log) |
| T17 | Grafana + Prometheus | PASS | 3 s | [T17.log](T17.log) |
| T18 | Governance: catalogue, lineage, security | PASS | 182 s | [T18.log](T18.log) |
