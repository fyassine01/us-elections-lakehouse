"""Builds grafana/dashboards/lakehouse-overview.json (chunk 11).

    python3 grafana/build_dashboard.py            # standard library only

Writing ~1,800 lines of Grafana JSON by hand is error-prone; this script
describes the 24 panels in a few lines each and generates the file that
Grafana provisions. Edit the panels here, re-run, restart Grafana (or wait
60 s: the provider re-reads the folder). The generated JSON is committed too.
"""
import json
import pathlib
import sys

OUT = pathlib.Path(__file__).resolve().parent / "dashboards" / "lakehouse-overview.json"

DS = {"type": "prometheus", "uid": "prometheus"}
panels, pid = [], [0]


def nid():
    pid[0] += 1
    return pid[0]


def target(expr, legend="", instant=False, ref="A"):
    return {"datasource": DS, "expr": expr, "legendFormat": legend, "refId": ref, "range": not instant,
            "instant": instant}


def thresholds(*steps):
    """thresholds("green", 900, "red") = green below 900, red from 900."""
    out = [{"color": steps[0], "value": None}]
    it = iter(steps[1:])
    for value, color in zip(it, it):
        out.append({"color": color, "value": value})
    return {"mode": "absolute", "steps": out}


def row(title, y):
    panels.append({"type": "row", "title": title, "id": nid(), "collapsed": False,
                   "gridPos": {"h": 1, "w": 24, "x": 0, "y": y}, "panels": []})


def panel(kind, title, targets, x, y, w, h, unit="short", th=None, mappings=None, options=None,
          description="", extra_defaults=None):
    defaults = {"unit": unit, "thresholds": th or thresholds("green"), "mappings": mappings or []}
    if kind == "timeseries":
        defaults["custom"] = {"drawStyle": "line", "lineWidth": 2, "fillOpacity": 10, "showPoints": "never",
                              "spanNulls": True}
        defaults["color"] = {"mode": "palette-classic"}
    else:
        defaults["color"] = {"mode": "thresholds"}
    defaults.update(extra_defaults or {})
    p = {"type": kind, "title": title, "id": nid(), "datasource": DS, "description": description,
         "gridPos": {"h": h, "w": w, "x": x, "y": y}, "targets": targets,
         "fieldConfig": {"defaults": defaults, "overrides": []}, "options": options or {}}
    panels.append(p)
    return p


STAT = lambda text="auto", color="background": {  # noqa: E731
    "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
    "colorMode": color, "graphMode": "none", "justifyMode": "auto", "orientation": "auto",
    "textMode": text, "wideLayout": True, "showPercentChange": False}
UPDOWN = [{"type": "value", "options": {"0": {"text": "DOWN", "color": "red", "index": 0},
                                         "1": {"text": "UP", "color": "green", "index": 1}}}]
OKPROBLEM = [{"type": "value", "options": {"0": {"text": "PROBLEM", "color": "red", "index": 0},
                                            "1": {"text": "as expected", "color": "green", "index": 1}}}]
BARGAUGE = {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
            "orientation": "horizontal", "displayMode": "basic", "showUnfilled": True, "valueMode": "color",
            "namePlacement": "left", "sizing": "auto", "minVizHeight": 16, "maxVizHeight": 24}
TS = {"legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
      "tooltip": {"mode": "multi", "sort": "desc"}}

# ---------------------------------------------------------------- availability
row("Availability", 0)
panel("stat", "Targets scraped by Prometheus", [target("up", "{{job}} {{instance}}", instant=True)],
      0, 1, 24, 5, mappings=UPDOWN, th=thresholds("red", 1, "green"), options=STAT("value_and_name"),
      description="up=1: Prometheus reached the target. spark-on-demand and nifi are DOWN when those "
                  "services are stopped or not configured; that is expected.")
panel("stat", "Alerts firing", [target('count(ALERTS{alertstate="firing"}) or vector(0)', instant=True)],
      0, 6, 4, 5, th=thresholds("green", 1, "red"), options=STAT(),
      description="Number of Prometheus alerts firing now (8 rules in prometheus/rules/lakehouse.yml). 0 = all good.")
panel("table", "Firing alerts", [target('ALERTS{alertstate="firing"}', "{{alertname}}", instant=True)],
      4, 6, 20, 5, options={"showHeader": True},
      extra_defaults={"noValue": "No alert firing: all good"},
      description="Prometheus alert rules (prometheus/rules/lakehouse.yml). Empty = nothing firing.")

# ---------------------------------------------------------------- business + freshness
row("Live night and data freshness", 11)
panel("stat", "Current run", [target("lakehouse_current_run_info", "{{run_id}} ({{election_year}})", instant=True)],
      0, 12, 6, 4, options=STAT("name", "none"))
panel("stat", "States with data", [target("lakehouse_live_states_with_data", instant=True)], 6, 12, 4, 4,
      options=STAT(color="value"))
panel("stat", "Votes counted", [target("lakehouse_live_votes_counted", instant=True)], 10, 12, 5, 4,
      options=STAT(color="value"))
panel("stat", "Unexplained reconciliation gaps",
      [target("lakehouse_reconciliation_unexplained_counties", instant=True)], 15, 12, 5, 4,
      th=thresholds("green", 1, "red"), options=STAT())
panel("stat", "Warehouse reachable", [target("lakehouse_warehouse_up", instant=True)], 20, 12, 4, 4,
      mappings=UPDOWN, th=thresholds("red", 1, "green"), options=STAT())
panel("bargauge", "Age of each dataset", [target("lakehouse_dataset_age_seconds", "{{dataset}}", instant=True)],
      0, 16, 12, 10, unit="s", th=thresholds("green", 3600, "orange", 86400, "red"), options=BARGAUGE,
      description="Seconds since the last successful refresh (dw.pipeline_freshness). Batch tables are "
                  "refreshed by the batch DAG, so hours or days are normal for them.")
panel("timeseries", "Warehouse lag behind Silver live",
      # clamp at 0: when the warehouse was republished AFTER the last Silver change it is up to
      # date (lag 0), not "-2 days" behind
      [target('clamp_min(lakehouse_dataset_last_success_timestamp_seconds{dataset="silver.live_county_current"} '
              '- ignoring(dataset) lakehouse_dataset_last_success_timestamp_seconds{dataset="dw.fact_state_live"}, 0)',
              "lag")],
      12, 16, 12, 10, unit="s", th=thresholds("green", 900, "red"), options=TS,
      extra_defaults={"custom": {"drawStyle": "line", "lineWidth": 2, "fillOpacity": 10, "showPoints": "never",
                                 "spanNulls": True, "thresholdsStyle": {"mode": "line"}}},
      description="How far the dashboard (dw.fact_state_live) is behind Silver live. Alert above 15 min.")

# ---------------------------------------------------------------- streaming
row("Streaming (speed layer)", 26)
panel("timeseries", "Kafka messages per second",
      [target('sum by (topic) (rate(kafka_topic_partition_current_offset{topic=~"election_results.*"}[2m]))',
              "{{topic}}")], 0, 27, 12, 8, unit="short", options=TS,
      description="Rate of the topic end offsets (kafka-exporter): what NiFi publishes.")
panel("timeseries", "Spark streaming rows per second",
      [target('{__name__=~"metrics_.+_driver_spark_streaming_.+_inputRate_total_Value"}', "{{instance}} input"),
       target('{__name__=~"metrics_.+_driver_spark_streaming_.+_processingRate_total_Value"}',
              "{{instance}} processed", ref="B")],
      12, 27, 12, 8, unit="short", options=TS,
      description="Structured Streaming query metrics from the Spark driver (PrometheusServlet).")
panel("timeseries", "Live events in Silver (last 15 min window)",
      [target("lakehouse_live_events_window", "{{outcome}}")], 0, 35, 12, 8, options=TS,
      description="Sums of dw.dq_metrics over the last 15 minutes (silver-live micro-batches).")
panel("stat", "Quarantine rate (15 min)",
      [target('lakehouse_live_events_window{outcome="quarantined"} / ignoring(outcome) '
              'lakehouse_live_events_window{outcome="received"}', instant=True)],
      12, 35, 6, 4, unit="percentunit", th=thresholds("green", 0.02, "orange", 0.05, "red"), options=STAT(), extra_defaults={"noValue": "no live event in 15 min"}, description="Share of the live events of the last 15 minutes. Empty between simulations (0 events: no rate).")
panel("stat", "Duplicate rate (15 min)",
      [target('lakehouse_live_events_window{outcome="duplicate"} / ignoring(outcome) '
              'lakehouse_live_events_window{outcome="received"}', instant=True)],
      18, 35, 6, 4, unit="percentunit", th=thresholds("green", 0.05, "orange"), options=STAT(), extra_defaults={"noValue": "no live event in 15 min"}, description="Share of the live events of the last 15 minutes. Empty between simulations (0 events: no rate).")
panel("stat", "Messages in the DLQ topic (total)",
      [target('sum(kafka_topic_partition_current_offset{topic="election_results_dlq"})', instant=True)],
      12, 39, 12, 4, th=thresholds("green", 1, "orange"), options=STAT(),
      description="Malformed or unroutable messages sent by NiFi to the dead-letter topic since the start.")

# ---------------------------------------------------------------- quality
row("Data quality", 43)
panel("stat", "Great Expectations suites (latest run)",
      [target("lakehouse_gx_outcome_ok", "{{suite}}", instant=True)], 0, 44, 12, 6, mappings=OKPROBLEM,
      th=thresholds("red", 1, "green"), options=STAT("value_and_name"),
      description="'as expected' includes quarantine_negative_control FAILING, which is its purpose.")
panel("bargauge", "Rows rejected by each Silver job (since the start)",
      [target('lakehouse_dq_rows{outcome="quarantined"}', "{{dataset}}", instant=True)], 12, 44, 12, 6,
      th=thresholds("green", 1, "orange"), options=BARGAUGE)

# ---------------------------------------------------------------- airflow
row("Airflow", 50)
panel("bargauge", "Average DAG run duration",
      [target("airflow_dagrun_duration_seconds_sum / airflow_dagrun_duration_seconds_count",
              "{{dag_id}} ({{state}})", instant=True)], 0, 51, 12, 7, unit="s", options=BARGAUGE,
      description="StatsD timers sent by Airflow, since statsd-exporter started.")
panel("stat", "Failed task runs (24 h)",
      [target('sum by (dag_id) (increase(airflow_task_finished_total{state="failed"}[24h]))', "{{dag_id}}",
              instant=True)], 12, 51, 6, 7, th=thresholds("green", 1, "red"), options=STAT("value_and_name"))
panel("stat", "Spark pool: free slots", [target('airflow_pool_open_slots{pool="spark"}', instant=True)],
      18, 51, 3, 7, options=STAT(color="value"))
panel("stat", "DAG import errors", [target("airflow_dag_import_errors", instant=True)], 21, 51, 3, 7,
      th=thresholds("green", 1, "red"), options=STAT())

# ---------------------------------------------------------------- storage + system
row("Storage and containers", 58)
panel("bargauge", "MinIO bucket size", [target("minio_bucket_usage_total_bytes", "{{bucket}}", instant=True)],
      0, 59, 8, 8, unit="bytes", options=BARGAUGE,
      extra_defaults={"noValue": "Waiting for MinIO bucket metrics (job minio-buckets)"},
      description="minio_bucket_usage_total_bytes from /minio/v2/metrics/bucket, updated by MinIO's scanner.")
CADVISOR_OFF = "cAdvisor not started (optional): bash scripts/lake.sh up-monitoring-system"
# cAdvisor reads containers through containerd (Docker 29), which gives the image but
# not the Compose name: group by image, shortened ("docker.io/library/elections-spark:3.5.1" -> "elections-spark").
SHORT_IMAGE = ('label_replace({expr}, "image", "$1", "image", '
               '"(?:[^/]+\\\\.[^/]+/)?(?:library/)?(?:[^/]+/)?([^:/]+)(?::.*)?")')
panel("timeseries", "Container CPU by image (cores) — cAdvisor",
      [target("sum by (image) (" + SHORT_IMAGE.format(
          expr='rate(container_cpu_usage_seconds_total{image!="", id=~"/docker/.+"}[2m])') + ")", "{{image}}")],
      8, 59, 8, 8, options=TS, extra_defaults={"noValue": CADVISOR_OFF},
      description="Optional cAdvisor (make up-monitoring-system). elections-spark = every Spark job together.")
panel("timeseries", "Container memory by image — cAdvisor",
      [target("sum by (image) (" + SHORT_IMAGE.format(
          expr='container_memory_working_set_bytes{image!="", id=~"/docker/.+"}') + ")", "{{image}}")],
      16, 59, 8, 8, unit="bytes", options=TS, extra_defaults={"noValue": CADVISOR_OFF},
      description="Optional cAdvisor (make up-monitoring-system). elections-spark = every Spark job together.")

dashboard = {
    "uid": "lakehouse-overview",
    "title": "US Elections Lakehouse — overview",
    "description": "Availability, streaming, freshness, quality and orchestration (chunk 11, T17)",
    "tags": ["lakehouse", "T17"],
    "timezone": "utc",
    "editable": False,
    "graphTooltip": 1,
    "refresh": "30s",
    "time": {"from": "now-3h", "to": "now"},
    "schemaVersion": 39,
    "version": 1,
    "annotations": {"list": []},
    "templating": {"list": []},
    "links": [],
    "panels": panels,
}
out = pathlib.Path(sys.argv[1]) if len(sys.argv) > 1 else OUT
out.parent.mkdir(parents=True, exist_ok=True)
out.write_text(json.dumps(dashboard, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
print(f"wrote {out} ({sum(p['type'] != 'row' for p in panels)} panels)")
