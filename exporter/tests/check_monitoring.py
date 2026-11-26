"""T17 acceptance checks: Prometheus targets, metrics, rules, and Grafana provisioning.

Runs INSIDE the lakehouse-exporter container (it is on the Docker network and has
Python), standard library only:

    docker compose --profile monitoring exec -T \
        -e GRAFANA_ADMIN_USER -e GRAFANA_ADMIN_PASSWORD \
        lakehouse-exporter python tests/check_monitoring.py [--require-airflow]

Every check says what it looked for. A metric that no exporter exposes is
reported as missing, never assumed (the guide's rule).
"""
from __future__ import annotations

import argparse
import base64
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request

PROM = os.getenv("PROMETHEUS_URL", "http://prometheus:9090")
GRAFANA = os.getenv("GRAFANA_URL", "http://grafana:3000")
REQUIRED_JOBS = ["prometheus", "lakehouse", "kafka", "minio", "airflow", "spark-streaming"]
results: list[tuple[str, bool]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    results.append((name, bool(ok)))
    print(f"[{'PASS' if ok else 'FAIL'}] {name}  {detail}", flush=True)


def get(url: str, auth: tuple[str, str] | None = None) -> dict:
    req = urllib.request.Request(url)
    if auth:
        token = base64.b64encode(f"{auth[0]}:{auth[1]}".encode()).decode()
        req.add_header("Authorization", f"Basic {token}")
    with urllib.request.urlopen(req, timeout=15) as r:
        return json.loads(r.read().decode())


def query(expr: str) -> list[dict]:
    body = get(f"{PROM}/api/v1/query?" + urllib.parse.urlencode({"query": expr}))
    return body["data"]["result"]


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--require-airflow", action="store_true", help="fail if no Airflow metric arrived yet")
    args = p.parse_args()

    # ---- Prometheus targets
    up = {}
    for r in query("up"):
        up.setdefault(r["metric"]["job"], []).append((r["metric"]["instance"], r["value"][1] == "1"))
    for job in REQUIRED_JOBS:
        targets = up.get(job, [])
        check(f"T17a target {job} up", bool(targets) and all(ok for _, ok in targets),
              ", ".join(f"{i}={'up' if ok else 'DOWN'}" for i, ok in targets) or "not configured")
    for job in ("spark-on-demand", "nifi", "cadvisor"):
        print(f"[info] optional target {job}: "
              + (", ".join(f"{i}={'up' if ok else 'down'}" for i, ok in up.get(job, [])) or "none"))

    # ---- metrics really collected
    wh = query("lakehouse_warehouse_up")
    check("T17b warehouse metrics", bool(wh) and wh[0]["value"][1] == "1", "lakehouse_warehouse_up")
    ages = query("lakehouse_dataset_age_seconds")
    check("T17b freshness metrics", len(ages) >= 3, f"{len(ages)} datasets with an age")
    kafka = query('kafka_topic_partition_current_offset{topic="election_results"}')
    check("T17c Kafka offsets", bool(kafka), f"{len(kafka)} partitions of election_results")
    spark = query('count({job="spark-streaming", __name__=~"metrics_.+"})')
    check("T17d Spark driver metrics", bool(spark) and float(spark[0]["value"][1]) > 0,
          f"{spark[0]['value'][1] if spark else 0} series from the streaming drivers")
    rates = query('{__name__=~"metrics_.+_driver_spark_streaming_.+_inputRate_total_Value"}')
    print(f"[info] streaming input-rate series: {[r['metric']['__name__'] for r in rates][:4] or 'none yet'}")
    airflow = query("airflow_scheduler_heartbeat_total")
    if args.require_airflow:
        check("T17e Airflow StatsD metrics", bool(airflow), "airflow_scheduler_heartbeat_total")
    else:
        print(f"[info] Airflow metrics: {'present' if airflow else 'none (Airflow not running?)'}")

    # ---- alert rules
    groups = {g["name"] for g in get(f"{PROM}/api/v1/rules")["data"]["groups"]}
    check("T17f alert rules loaded", {"availability", "data", "orchestration"} <= groups, str(sorted(groups)))

    # ---- Grafana: data source provisioned and healthy, dashboard provisioned
    user, password = os.getenv("GRAFANA_ADMIN_USER", "admin"), os.getenv("GRAFANA_ADMIN_PASSWORD", "")
    check("T17g Grafana healthy", get(f"{GRAFANA}/api/health").get("database") == "ok")
    try:
        ds = get(f"{GRAFANA}/api/datasources/uid/prometheus", (user, password))
        check("T17g Prometheus data source", ds.get("url") == "http://prometheus:9090", ds.get("url", ""))
        health = get(f"{GRAFANA}/api/datasources/uid/prometheus/health", (user, password))
        check("T17g data source reaches Prometheus", health.get("status") == "OK", health.get("message", ""))
        dash = get(f"{GRAFANA}/api/dashboards/uid/lakehouse-overview", (user, password))
        n = len([p for p in dash["dashboard"]["panels"] if p.get("type") != "row"])
        check("T17h dashboard provisioned", n >= 20, f"{n} panels")
    except urllib.error.HTTPError as exc:
        check("T17g Grafana API", False, f"HTTP {exc.code}: check GRAFANA_ADMIN_PASSWORD")

    failed = [n for n, ok in results if not ok]
    print("\nT17 monitoring: " + ("ALL CHECKS PASSED" if not failed else f"{len(failed)} FAILED: {failed}"))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
