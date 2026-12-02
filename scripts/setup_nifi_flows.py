"""Headless, reproducible setup for Chunk 3 Apache NiFi 1.27.0 flows.

Provisions via the NiFi REST API (standard library only, no UI clicking needed):
  1. Parameter Context `lakehouse` (with sensitive MinIO keys)
  2. Controller Service `minio-credentials` (AWSCredentialsProviderControllerService)
  3. Three Process Groups: BATCH_FILES, CENSUS_API, LIVE_TO_KAFKA
  4. Starts all three groups and triggers CENSUS_API once
  5. Exports sanitized flow definitions to nifi/flows/*.json (sensitive values
     are stripped by NiFi itself, and verified before saving)

Usage:
    python scripts/setup_nifi_flows.py              # create if missing, start, export
    python scripts/setup_nifi_flows.py --reset      # stop/delete existing groups & rebuild
    python scripts/setup_nifi_flows.py --export-only
"""
from __future__ import annotations

import argparse
import json
import os
import pathlib
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

PROJECT_ROOT = pathlib.Path(__file__).resolve().parent.parent
ENV_FILE = PROJECT_ROOT / ".env"
SCHEMA_FILE = PROJECT_ROOT / "nifi" / "schemas" / "election_event.schema.json"
FLOWS_DIR = PROJECT_ROOT / "nifi" / "flows"

RETRY_CONFIG = {
    "retryCount": 3,
    "backoffMechanism": "PENALIZE_FLOWFILE",
    "maxBackoffPeriod": "2 mins",
}


def load_env_file() -> dict[str, str]:
    env = dict(os.environ)
    if ENV_FILE.exists():
        for raw in ENV_FILE.read_text(encoding="utf-8").splitlines():
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            k = k.strip()
            v = v.strip().strip('"').strip("'")
            env.setdefault(k, v)
    return env


class NiFiClient:
    def __init__(self, base_url: str, username: str, password: str) -> None:
        self.base_url = base_url.rstrip("/")
        self.username = username
        self.password = password
        self.token: str | None = None
        # NiFi 1.27 uses a self-signed certificate on localhost:8443.
        self.ssl_ctx = ssl._create_unverified_context()
        self._processor_types: dict[str, dict] | None = None
        self._cs_types: dict[str, dict] | None = None

    def _request(
        self,
        method: str,
        path: str,
        payload: dict | None = None,
        form: dict | None = None,
        expect_json: bool = True,
    ):
        url = f"{self.base_url}{path}"
        headers: dict[str, str] = {}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        data = None
        if payload is not None:
            data = json.dumps(payload).encode("utf-8")
            headers["Content-Type"] = "application/json"
        elif form is not None:
            data = urllib.parse.urlencode(form).encode("utf-8")
            headers["Content-Type"] = "application/x-www-form-urlencoded"
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        for attempt in range(1, 5):
            try:
                with urllib.request.urlopen(req, context=self.ssl_ctx, timeout=60) as resp:
                    raw = resp.read().decode("utf-8")
                    return json.loads(raw) if expect_json and raw else raw
            except urllib.error.HTTPError as exc:
                body = exc.read().decode("utf-8", "replace")
                raise RuntimeError(f"NiFi API {method} {path} -> HTTP {exc.code}: {body}") from None
            except (urllib.error.URLError, ssl.SSLError, ConnectionError, TimeoutError):
                if attempt == 4:
                    raise
                time.sleep(2 * attempt)

    def wait_and_login(self, timeout_s: int = 240) -> None:
        deadline = time.time() + timeout_s
        last_err = ""
        while time.time() < deadline:
            try:
                token = self._request(
                    "POST",
                    "/access/token",
                    form={"username": self.username, "password": self.password},
                    expect_json=False,
                )
                self.token = token.strip()
                # Confirm API is fully initialized
                self._request("GET", "/flow/process-groups/root")
                return
            except Exception as exc:  # noqa: BLE001
                last_err = str(exc)
                time.sleep(3)
        raise RuntimeError(f"NiFi API not ready after {timeout_s}s: {last_err}")

    def get(self, path: str):
        return self._request("GET", path)

    def post(self, path: str, payload: dict):
        return self._request("POST", path, payload=payload)

    def put(self, path: str, payload: dict):
        return self._request("PUT", path, payload=payload)

    def delete(self, path: str):
        return self._request("DELETE", path)

    def processor_type(self, short_name: str) -> dict:
        if self._processor_types is None:
            types = self.get("/flow/processor-types")["processorTypes"]
            self._processor_types = {}
            for item in types:
                fqn = item["type"]
                name = fqn.rsplit(".", 1)[-1]
                # Keep standard / preferred bundle if duplicates exist
                if name not in self._processor_types:
                    self._processor_types[name] = item
        if short_name not in self._processor_types:
            raise RuntimeError(f"NiFi processor type not found: {short_name}")
        return self._processor_types[short_name]

    def controller_service_type(self, short_name: str) -> dict:
        if self._cs_types is None:
            types = self.get("/flow/controller-service-types")["controllerServiceTypes"]
            self._cs_types = {}
            for item in types:
                fqn = item["type"]
                name = fqn.rsplit(".", 1)[-1]
                if name not in self._cs_types:
                    self._cs_types[name] = item
        if short_name not in self._cs_types:
            raise RuntimeError(f"NiFi controller service type not found: {short_name}")
        return self._cs_types[short_name]


def resolve_properties(descriptors: dict, desired: dict[str, str | None], dynamic: dict[str, str] | None = None) -> dict[str, str | None]:
    """Map UI display names (or exact property keys) and allowable value labels
    to NiFi's internal property keys and values."""
    by_display = {d.get("displayName", k): k for k, d in descriptors.items()}
    by_display_lower = {d.get("displayName", k).lower(): k for k, d in descriptors.items()}
    by_key_lower = {k.lower(): k for k in descriptors}

    resolved: dict[str, str | None] = {}
    for prop_name, raw_val in desired.items():
        if prop_name in descriptors:
            key = prop_name
        elif prop_name in by_display:
            key = by_display[prop_name]
        elif prop_name.lower() in by_display_lower:
            key = by_display_lower[prop_name.lower()]
        elif prop_name.lower() in by_key_lower:
            key = by_key_lower[prop_name.lower()]
        else:
            available = sorted(f"{k} ({d.get('displayName')})" for k, d in descriptors.items())
            raise RuntimeError(f"Unknown NiFi property {prop_name!r}. Available: {available}")

        val = raw_val
        if val is not None:
            allowable = descriptors[key].get("allowableValues") or []
            if allowable:
                val_map = {}
                for av in allowable:
                    inner = av.get("allowableValue", {})
                    v = inner.get("value")
                    dn = inner.get("displayName")
                    if v is not None:
                        val_map[v] = v
                        val_map[v.lower()] = v
                    if dn is not None:
                        val_map[dn] = v
                        val_map[dn.lower()] = v
                if val in val_map:
                    val = val_map[val]
                elif val.lower() in val_map:
                    val = val_map[val.lower()]
        resolved[key] = val

    if dynamic:
        resolved.update(dynamic)
    return resolved


def ensure_prometheus_reporting_task(client: NiFiClient, port: str = "9092") -> str:
    """NiFi metrics for Prometheus (chunk 11): PrometheusReportingTask on nifi:9092.

    Idempotent: reuses the task if it exists, (re)applies the port and JVM metrics,
    and makes sure it is RUNNING. Port 9092 is only reachable on the Docker network.
    """
    wanted = "PrometheusReportingTask"
    tasks = client.get("/flow/reporting-tasks")["reportingTasks"]
    task = next((t for t in tasks if t["component"]["type"].endswith("." + wanted)), None)
    if task is None:
        types = client.get("/flow/reporting-task-types")["reportingTaskTypes"]
        ttype = next((t for t in types if t["type"].endswith("." + wanted)), None)
        if ttype is None:
            raise RuntimeError("NiFi has no PrometheusReportingTask (nifi-prometheus-nar missing)")
        task = client.post("/controller/reporting-tasks", {
            "revision": {"version": 0},
            "component": {"type": ttype["type"], "bundle": ttype["bundle"], "name": "Prometheus metrics (nifi:9092)"},
        })
        print(f"  created reporting task {wanted}")
    task_id = task["id"]

    current = client.get(f"/reporting-tasks/{task_id}")
    if current["component"]["state"] == "RUNNING":
        print(f"  reporting task {wanted} already RUNNING on port {port}")
        return task_id
    props = resolve_properties(current["component"]["descriptors"], {
        "Prometheus Metrics Endpoint Port": port,
        "Send JVM metrics": "true",
    })
    current = client.put(f"/reporting-tasks/{task_id}", {
        "revision": current["revision"],
        "component": {"id": task_id, "properties": props, "schedulingPeriod": "15 sec"},
    })
    client.put(f"/reporting-tasks/{task_id}/run-status", {"revision": current["revision"], "state": "RUNNING"})
    print(f"  reporting task {wanted} RUNNING: metrics on nifi:{port}/metrics")
    return task_id


def wait_update_request(client: NiFiClient, path: str, timeout_s: int = 60) -> None:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        resp = client.get(path)
        req = resp.get("request", {})
        if req.get("complete"):
            if req.get("failureReason"):
                raise RuntimeError(f"NiFi async request failed: {req['failureReason']}")
            client.delete(path)
            return
        time.sleep(1)
    raise RuntimeError(f"Timed out waiting for {path}")


def ensure_parameter_context(client: NiFiClient, env: dict[str, str]) -> str:
    params_spec = [
        ("raw_dir", "/data/raw", False, "Read-only mount of chunk-2 raw files"),
        ("s3_endpoint", env.get("S3_ENDPOINT", "http://minio:9000"), False, "MinIO S3 API"),
        ("s3_bucket_bronze", "bronze", False, "Bronze medallion bucket"),
        ("s3_access_key", env["S3_ACCESS_KEY"], True, "Least-privilege MinIO app access key"),
        ("s3_secret_key", env["S3_SECRET_KEY"], True, "Least-privilege MinIO app secret key"),
        ("kafka_bootstrap", env.get("KAFKA_BOOTSTRAP", "kafka:9092"), False, "Kafka broker"),
        ("kafka_topic", env.get("KAFKA_TOPIC", "election_results"), False, "Main live topic"),
        ("kafka_dlq_topic", env.get("KAFKA_DLQ_TOPIC", "election_results_dlq"), False, "Dead-letter topic"),
    ]
    parameters = [
        {"parameter": {"name": n, "value": v, "sensitive": sens, "description": desc}}
        for n, v, sens, desc in params_spec
    ]

    existing = client.get("/flow/parameter-contexts")["parameterContexts"]
    for ctx in existing:
        if ctx["component"]["name"] == "lakehouse":
            ctx_id = ctx["id"]
            rev = ctx["revision"]
            update = client.post(
                f"/parameter-contexts/{ctx_id}/update-requests",
                {
                    "revision": rev,
                    "id": ctx_id,
                    "component": {"id": ctx_id, "name": "lakehouse", "parameters": parameters},
                },
            )
            req_id = update["request"]["requestId"]
            wait_update_request(client, f"/parameter-contexts/{ctx_id}/update-requests/{req_id}")
            print(f"Updated parameter context 'lakehouse' ({ctx_id})")
            return ctx_id

    created = client.post(
        "/parameter-contexts",
        {
            "revision": {"version": 0},
            "component": {
                "name": "lakehouse",
                "description": "Shared parameters for US Elections Lakehouse ingestion flows",
                "parameters": parameters,
            },
        },
    )
    ctx_id = created["id"]
    print(f"Created parameter context 'lakehouse' ({ctx_id})")
    return ctx_id


def bind_parameter_context(client: NiFiClient, pg_id: str, ctx_id: str) -> None:
    pg = client.get(f"/process-groups/{pg_id}")
    current = (pg["component"].get("parameterContext") or {}).get("id")
    if current == ctx_id:
        return
    client.put(
        f"/process-groups/{pg_id}",
        {
            "revision": pg["revision"],
            "component": {
                "id": pg_id,
                "name": pg["component"]["name"],
                "parameterContext": {"id": ctx_id},
            },
        },
    )


def ensure_minio_credentials(client: NiFiClient, root_id: str) -> str:
    services = client.get(f"/flow/process-groups/{root_id}/controller-services")["controllerServices"]
    cs_entity = next((s for s in services if s["component"]["name"] == "minio-credentials"), None)

    if cs_entity is None:
        cs_type = client.controller_service_type("AWSCredentialsProviderControllerService")
        cs_entity = client.post(
            f"/process-groups/{root_id}/controller-services",
            {
                "revision": {"version": 0},
                "component": {
                    "name": "minio-credentials",
                    "type": cs_type["type"],
                    "bundle": cs_type["bundle"],
                },
            },
        )
        print(f"Created controller service 'minio-credentials' ({cs_entity['id']})")

    cs_id = cs_entity["id"]
    cs = client.get(f"/controller-services/{cs_id}")
    if cs["component"]["state"] != "ENABLED":
        descriptors = cs["component"]["descriptors"]
        props = resolve_properties(
            descriptors,
            {
                "Access Key ID": "#{s3_access_key}",
                "Secret Access Key": "#{s3_secret_key}",
            },
        )
        cs = client.put(
            f"/controller-services/{cs_id}",
            {
                "revision": cs["revision"],
                "component": {"id": cs_id, "properties": props},
            },
        )
        client.put(
            f"/controller-services/{cs_id}/run-status",
            {"revision": cs["revision"], "state": "ENABLED"},
        )
        for _ in range(30):
            cur = client.get(f"/controller-services/{cs_id}")
            if cur["component"]["state"] == "ENABLED":
                print(f"Enabled controller service 'minio-credentials' ({cs_id})")
                return cs_id
            time.sleep(1)
        raise RuntimeError("Timed out enabling controller service 'minio-credentials'")
    return cs_id


def stop_and_delete_pg(client: NiFiClient, pg_id: str, name: str) -> None:
    client.put(f"/flow/process-groups/{pg_id}", {"id": pg_id, "state": "STOPPED"})
    # Wait for processors to stop
    for _ in range(30):
        flow = client.get(f"/flow/process-groups/{pg_id}")["processGroupFlow"]["flow"]
        if all(p["status"]["runStatus"] != "Running" for p in flow["processors"]):
            break
        time.sleep(1)
    # Drop any queued flowfiles so deletion succeeds (only if connections exist)
    flow = client.get(f"/flow/process-groups/{pg_id}")["processGroupFlow"]["flow"]
    if flow["connections"]:
        drop = client.post(f"/process-groups/{pg_id}/empty-all-connections-requests", {})
        req_id = drop["dropRequest"]["id"]
        for _ in range(30):
            st = client.get(f"/process-groups/{pg_id}/empty-all-connections-requests/{req_id}")
            if st["dropRequest"].get("finished"):
                client.delete(f"/process-groups/{pg_id}/empty-all-connections-requests/{req_id}")
                break
            time.sleep(1)
    pg = client.get(f"/process-groups/{pg_id}")
    client.delete(f"/process-groups/{pg_id}?version={pg['revision']['version']}")
    print(f"Deleted existing process group '{name}'")


def create_pg(client: NiFiClient, root_id: str, name: str, pos: tuple[float, float], ctx_id: str) -> str:
    pg = client.post(
        f"/process-groups/{root_id}/process-groups",
        {
            "revision": {"version": 0},
            "component": {
                "name": name,
                "position": {"x": pos[0], "y": pos[1]},
                "parameterContext": {"id": ctx_id},
            },
        },
    )
    print(f"Created process group '{name}' ({pg['id']})")
    return pg["id"]


def add_processor(
    client: NiFiClient,
    pg_id: str,
    short_type: str,
    name: str,
    pos: tuple[float, float],
    properties: dict[str, str | None] | None = None,
    dynamic_properties: dict[str, str] | None = None,
    auto_terminate: list[str] | None = None,
    retry_relationships: list[str] | None = None,
    scheduling_period: str | None = None,
    concurrent_tasks: int | None = None,
) -> dict:
    ptype = client.processor_type(short_type)
    created = client.post(
        f"/process-groups/{pg_id}/processors",
        {
            "revision": {"version": 0},
            "component": {
                "type": ptype["type"],
                "bundle": ptype["bundle"],
                "name": name,
                "position": {"x": pos[0], "y": pos[1]},
            },
        },
    )
    proc_id = created["id"]
    descriptors = created["component"]["config"]["descriptors"]
    resolved = resolve_properties(descriptors, properties or {}, dynamic_properties)

    config: dict = {"properties": resolved}
    if auto_terminate is not None:
        config["autoTerminatedRelationships"] = auto_terminate
    if retry_relationships:
        config["retriedRelationships"] = retry_relationships
        config.update(RETRY_CONFIG)
    if scheduling_period is not None:
        config["schedulingStrategy"] = "TIMER_DRIVEN"
        config["schedulingPeriod"] = scheduling_period
    if concurrent_tasks is not None:
        config["concurrentlySchedulableTaskCount"] = concurrent_tasks

    updated = client.put(
        f"/processors/{proc_id}",
        {
            "revision": created["revision"],
            "component": {"id": proc_id, "name": name, "config": config},
        },
    )
    return updated


def connect(client: NiFiClient, pg_id: str, src: dict, dst: dict, relationships: list[str], bends: list[dict] | None = None) -> None:
    comp: dict = {
        "source": {"id": src["id"], "groupId": pg_id, "type": "PROCESSOR"},
        "destination": {"id": dst["id"], "groupId": pg_id, "type": "PROCESSOR"},
        "selectedRelationships": relationships,
        "backPressureObjectThreshold": 10000,
        "backPressureDataSizeThreshold": "1 GB",
    }
    if bends:
        comp["bends"] = bends
    client.post(f"/process-groups/{pg_id}/connections", {"revision": {"version": 0}, "component": comp})


def build_batch_files(client: NiFiClient, pg_id: str, cs_id: str) -> None:
    p_list = add_processor(
        client, pg_id, "ListFile", "List raw files", (0, 0),
        properties={
            "Input Directory": "#{raw_dir}",
            "Recurse Subdirectories": "true",
            "Path Filter": r"medsl|census",
            "File Filter": r"^(?!_)(?!.*synthetic).*\.(csv|json)$",
            "Listing Strategy": "Tracking Timestamps",
            "Minimum File Age": "30 sec",
        },
        scheduling_period="60 sec",
    )
    p_fetch = add_processor(
        client, pg_id, "FetchFile", "Fetch raw file", (420, 0),
        properties={
            "File to Fetch": "${absolute.path}/${filename}",
            "Completion Strategy": "None",
        },
    )
    p_hash = add_processor(
        client, pg_id, "CryptographicHashContent", "SHA-256", (840, 0),
        properties={
            "Hash Algorithm": "SHA-256",
            "Fail if the content is empty": "true",
        },
    )
    p_attr = add_processor(
        client, pg_id, "UpdateAttribute", "Set landing key", (1260, 0),
        dynamic_properties={
            "lake.source": "${absolute.path:substringAfter('/data/raw/'):substringBefore('/')}",
            "lake.ingest_ts": """${now():format("yyyy-MM-dd'T'HH:mm:ss'Z'", "GMT")}""",
            # UpdateAttribute evaluates all properties against incoming attributes,
            # so s3.key computes the source folder inline rather than reading ${lake.source}.
            "s3.key": "landing/${absolute.path:substringAfter('/data/raw/'):substringBefore('/')}/ingest_date=${now():format('yyyy-MM-dd', 'GMT')}/${filename}",
        },
    )
    p_s3 = add_processor(
        client, pg_id, "PutS3Object", "Put to bronze landing", (1680, 0),
        properties={
            "Object Key": "${s3.key}",
            "Bucket": "#{s3_bucket_bronze}",
            "Region": "US East (N. Virginia)",
            "AWS Credentials Provider Service": cs_id,
            "Endpoint Override URL": "#{s3_endpoint}",
            "Use Path Style Access": "true",
            "Communications Timeout": "60 secs",
        },
        dynamic_properties={
            "sha256": "${content_SHA-256}",
            "source": "${lake.source}",
            "ingest_ts": "${lake.ingest_ts}",
            "ingested_by": "nifi/BATCH_FILES",
        },
        auto_terminate=["success"],
        retry_relationships=["failure"],
    )
    p_log = add_processor(
        client, pg_id, "LogAttribute", "Log batch failure", (1050, 320),
        properties={"Log Level": "warn"},
    )
    p_fail = add_processor(
        client, pg_id, "PutFile", "Save failed batch file", (1520, 320),
        properties={
            "Directory": "/data/failed/${lake.source:replaceEmpty('unknown')}",
            "Conflict Resolution Strategy": "replace",
            "Create Missing Directories": "true",
        },
        auto_terminate=["success"],
    )

    connect(client, pg_id, p_list, p_fetch, ["success"])
    connect(client, pg_id, p_fetch, p_hash, ["success"])
    connect(client, pg_id, p_fetch, p_log, ["not.found", "permission.denied", "failure"])
    connect(client, pg_id, p_hash, p_attr, ["success"])
    connect(client, pg_id, p_hash, p_log, ["failure"])
    connect(client, pg_id, p_attr, p_s3, ["success"])
    connect(client, pg_id, p_s3, p_log, ["failure"])
    connect(client, pg_id, p_log, p_fail, ["success"])
    connect(client, pg_id, p_fail, p_fail, ["failure"], bends=[{"x": 1920, "y": 350}, {"x": 1920, "y": 430}])


def build_census_api(client: NiFiClient, pg_id: str, cs_id: str) -> dict:
    # Census API key is resolved from the container env var at runtime so it is
    # NEVER stored in the exported flow definition, and stripped before writing
    # the S3 api_url provenance metadata.
    acs_url = (
        "https://api.census.gov/data/${acs.year}/acs/acs5"
        "?get=NAME,B01003_001E,B19013_001E,B15003_001E,"
        "B15003_022E,B15003_023E,B15003_024E,B15003_025E"
        "&for=county:*&in=state:*"
        "${CENSUS_API_KEY:isEmpty():ifElse('', ${CENSUS_API_KEY:prepend('&key=')})}"
    )

    p_gen = add_processor(
        client, pg_id, "GenerateFlowFile", "Census vintages", (0, 0),
        properties={
            "Custom Text": "2012\n2016\n2020",
            "Data Format": "Text",
            "Batch Size": "1",
        },
        scheduling_period="1 day",
    )
    p_split = add_processor(
        client, pg_id, "SplitText", "Split vintages", (420, 0),
        properties={
            "Line Split Count": "1",
            "Remove Trailing Newlines": "true",
        },
        auto_terminate=["original", "failure"],
    )
    p_extract = add_processor(
        client, pg_id, "ExtractText", "Extract vintage year", (840, 0),
        dynamic_properties={"acs.year": r"^\s*(\d{4})\s*$"},
    )
    p_http = add_processor(
        client, pg_id, "InvokeHTTP", "Call ACS 5-year", (1260, 0),
        properties={
            "HTTP Method": "GET",
            "HTTP URL": acs_url,
            "Socket Read Timeout": "60 secs",
        },
        auto_terminate=["Original"],
        retry_relationships=["Retry"],
    )
    p_route = add_processor(
        client, pg_id, "RouteOnContent", "Is it a JSON table?", (1680, 0),
        properties={
            "Match Requirement": "content must match exactly",
            "Content Buffer Size": "5 MB",
        },
        dynamic_properties={"census_json": r"(?s)^\s*\[\s*\[.*\]\s*\]\s*$"},
    )
    p_hash = add_processor(
        client, pg_id, "CryptographicHashContent", "SHA-256", (2100, 0),
        properties={
            "Hash Algorithm": "SHA-256",
            "Fail if the content is empty": "true",
        },
    )
    p_attr = add_processor(
        client, pg_id, "UpdateAttribute", "Set census key", (2520, 0),
        dynamic_properties={
            "filename": "acs5_${acs.year}_county.json",
            "lake.source": "census",
            "lake.ingest_ts": """${now():format("yyyy-MM-dd'T'HH:mm:ss'Z'", "GMT")}""",
            "s3.key": "landing/census/ingest_date=${now():format('yyyy-MM-dd', 'GMT')}/acs5_${acs.year}_county.json",
            "mime.type": "application/json",
        },
    )
    p_s3 = add_processor(
        client, pg_id, "PutS3Object", "Put census to bronze", (2940, 0),
        properties={
            "Object Key": "${s3.key}",
            "Bucket": "#{s3_bucket_bronze}",
            "Region": "US East (N. Virginia)",
            "AWS Credentials Provider Service": cs_id,
            "Endpoint Override URL": "#{s3_endpoint}",
            "Use Path Style Access": "true",
            "Communications Timeout": "60 secs",
        },
        dynamic_properties={
            "sha256": "${content_SHA-256}",
            "source": "${lake.source}",
            "ingest_ts": "${lake.ingest_ts}",
            "ingested_by": "nifi/CENSUS_API",
            "census_vintage": "${acs.year}",
            "api_url": "${invokehttp.request.url:replaceAll('&key=[^&]*', '')}",
        },
        auto_terminate=["success"],
        retry_relationships=["failure"],
    )
    p_log = add_processor(
        client, pg_id, "LogAttribute", "Log census failure", (1800, 340),
        properties={"Log Level": "warn"},
    )
    p_fail = add_processor(
        client, pg_id, "PutFile", "Save failed census file", (2260, 340),
        properties={
            "Directory": "/data/failed/census",
            "Conflict Resolution Strategy": "replace",
            "Create Missing Directories": "true",
        },
        auto_terminate=["success"],
    )

    connect(client, pg_id, p_gen, p_split, ["success"])
    connect(client, pg_id, p_split, p_extract, ["splits"])
    connect(client, pg_id, p_extract, p_http, ["matched"])
    connect(client, pg_id, p_extract, p_log, ["unmatched"])
    connect(client, pg_id, p_http, p_route, ["Response"])
    connect(client, pg_id, p_http, p_log, ["Retry", "No Retry", "Failure"])
    connect(client, pg_id, p_route, p_hash, ["census_json"])
    connect(client, pg_id, p_route, p_log, ["unmatched"])
    connect(client, pg_id, p_hash, p_attr, ["success"])
    connect(client, pg_id, p_hash, p_log, ["failure"])
    connect(client, pg_id, p_attr, p_s3, ["success"])
    connect(client, pg_id, p_s3, p_log, ["failure"])
    connect(client, pg_id, p_log, p_fail, ["success"])
    connect(client, pg_id, p_fail, p_fail, ["failure"], bends=[{"x": 2660, "y": 370}, {"x": 2660, "y": 450}])
    return p_gen


def build_live_to_kafka(client: NiFiClient, pg_id: str) -> None:
    schema_text = SCHEMA_FILE.read_text(encoding="utf-8")

    p_listen = add_processor(
        client, pg_id, "ListenHTTP", "Receive events", (0, 0),
        properties={
            "Base Path": "ingest",
            "Listening Port": "8088",
            "Return Code": "200",
            "HTTP Headers to receive as Attributes (Regex)": r"Content-Type|X-Event-Source",
        },
    )
    p_stamp = add_processor(
        client, pg_id, "UpdateAttribute", "Stamp reception", (420, 0),
        dynamic_properties={
            "nifi.received_ts": """${now():format("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'", "GMT")}""",
        },
    )
    p_val = add_processor(
        client, pg_id, "ValidateJson", "Tier-1 structure check", (840, 0),
        properties={
            "JSON Schema Version": "Draft 2020-12",
            "JSON Schema": schema_text,
        },
    )
    p_eval = add_processor(
        client, pg_id, "EvaluateJsonPath", "Extract Kafka key", (1260, 0),
        properties={
            "Destination": "flowfile-attribute",
            "Return Type": "auto-detect",
            "Path Not Found Behavior": "ignore",
            "Null Value Representation": "empty string",
        },
        dynamic_properties={"kafka.key": "$.county_fips"},
    )
    p_pub = add_processor(
        client, pg_id, "PublishKafka_2_6", "Publish election_results", (1680, 0),
        properties={
            "Kafka Brokers": "#{kafka_bootstrap}",
            "Topic Name": "#{kafka_topic}",
            "Use Transactions": "false",
            "Delivery Guarantee": "Guarantee Replicated Delivery",
            "Kafka Key": "${kafka.key}",
            "Key Attribute Encoding": "UTF-8 Encoded",
            "Attributes to Send as Headers (Regex)": r"nifi\.received_ts",
        },
        auto_terminate=["success"],
        retry_relationships=["failure"],
        concurrent_tasks=1,
    )
    p_dlq_attr = add_processor(
        client, pg_id, "UpdateAttribute", "Set DLQ reason", (1050, 320),
        dynamic_properties={
            "dlq.reason": "${json.validation.errors:isEmpty():ifElse('parse_or_publish_failure', ${json.validation.errors})}",
            "dlq.ts": """${now():format("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'", "GMT")}""",
        },
    )
    p_dlq_pub = add_processor(
        client, pg_id, "PublishKafka_2_6", "Publish DLQ", (1470, 320),
        properties={
            "Kafka Brokers": "#{kafka_bootstrap}",
            "Topic Name": "#{kafka_dlq_topic}",
            "Use Transactions": "false",
            "Delivery Guarantee": "Guarantee Replicated Delivery",
            "Attributes to Send as Headers (Regex)": r"dlq\..*|nifi\.received_ts",
        },
        auto_terminate=["success"],
        retry_relationships=["failure"],
        concurrent_tasks=1,
    )
    p_fail = add_processor(
        client, pg_id, "PutFile", "Save failed live event", (1890, 320),
        properties={
            "Directory": "/data/failed/live",
            "Conflict Resolution Strategy": "replace",
            "Create Missing Directories": "true",
        },
        auto_terminate=["success"],
    )

    connect(client, pg_id, p_listen, p_stamp, ["success"])
    connect(client, pg_id, p_stamp, p_val, ["success"])
    connect(client, pg_id, p_val, p_eval, ["valid"])
    connect(client, pg_id, p_val, p_dlq_attr, ["invalid", "failure"])
    connect(client, pg_id, p_eval, p_pub, ["matched", "unmatched"])
    connect(client, pg_id, p_eval, p_dlq_attr, ["failure"])
    connect(client, pg_id, p_pub, p_dlq_attr, ["failure"])
    connect(client, pg_id, p_dlq_attr, p_dlq_pub, ["success"])
    connect(client, pg_id, p_dlq_pub, p_fail, ["failure"])
    connect(client, pg_id, p_fail, p_fail, ["failure"], bends=[{"x": 2290, "y": 350}, {"x": 2290, "y": 430}])


def assert_all_valid(client: NiFiClient, pg_id: str, pg_name: str) -> None:
    flow = client.get(f"/flow/process-groups/{pg_id}")["processGroupFlow"]["flow"]
    invalid = []
    for p in flow["processors"]:
        comp = p["component"]
        if comp.get("validationStatus") != "VALID":
            invalid.append((comp["name"], comp.get("validationErrors")))
    if invalid:
        raise RuntimeError(f"Invalid processors in {pg_name}: {json.dumps(invalid, indent=2)}")


def export_flows(client: NiFiClient, root_id: str, secrets_to_guard: list[str]) -> None:
    FLOWS_DIR.mkdir(parents=True, exist_ok=True)
    groups = client.get(f"/process-groups/{root_id}/process-groups")["processGroups"]
    for pg in groups:
        name = pg["component"]["name"]
        if name not in ("BATCH_FILES", "CENSUS_API", "LIVE_TO_KAFKA"):
            continue
        raw = client._request(
            "GET",
            f"/process-groups/{pg['id']}/download?includeReferencedServices=true",
            expect_json=False,
        )
        # Pretty-print and verify zero secret leakage before writing to Git.
        formatted = json.dumps(json.loads(raw), indent=2) + "\n"
        for secret in secrets_to_guard:
            if secret and secret in formatted:
                raise RuntimeError(f"Refusing to export {name}.json: secret value detected in output!")
        out_path = FLOWS_DIR / f"{name}.json"
        out_path.write_text(formatted, encoding="utf-8")
        print(f"Exported {out_path.relative_to(PROJECT_ROOT)} ({len(formatted):,} bytes, secret-free)")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--reset", action="store_true", help="delete and recreate the selected process groups")
    parser.add_argument("--groups", nargs="+", default=["BATCH_FILES", "CENSUS_API", "LIVE_TO_KAFKA"],
                        choices=["BATCH_FILES", "CENSUS_API", "LIVE_TO_KAFKA"],
                        help="process groups to manage (default: all three)")
    parser.add_argument("--export-only", action="store_true", help="only export existing flows to nifi/flows/")
    parser.add_argument("--metrics-only", action="store_true",
                        help="only create/start the Prometheus reporting task (nifi:9092, chunk 11)")
    parser.add_argument("--nifi-url", default="https://localhost:8443/nifi-api")
    args = parser.parse_args()

    env = load_env_file()
    for required in ("NIFI_USERNAME", "NIFI_PASSWORD", "S3_ACCESS_KEY", "S3_SECRET_KEY"):
        if not env.get(required):
            print(f"ERROR: {required} missing in environment / .env", file=sys.stderr)
            return 1

    secrets_to_guard = [
        env.get("S3_SECRET_KEY", ""),
        env.get("NIFI_PASSWORD", ""),
        env.get("NIFI_SENSITIVE_PROPS_KEY", ""),
        env.get("CENSUS_API_KEY", ""),
    ]

    client = NiFiClient(args.nifi_url, env["NIFI_USERNAME"], env["NIFI_PASSWORD"])
    print(f"Connecting to {args.nifi_url} ...")
    client.wait_and_login()
    root_id = client.get("/flow/process-groups/root")["processGroupFlow"]["id"]

    if args.export_only:
        export_flows(client, root_id, secrets_to_guard)
        return 0

    ensure_prometheus_reporting_task(client)      # chunk 11: Prometheus target nifi:9092
    if args.metrics_only:
        return 0

    ctx_id = ensure_parameter_context(client, env)
    bind_parameter_context(client, root_id, ctx_id)
    cs_id = ensure_minio_credentials(client, root_id)

    existing = {
        pg["component"]["name"]: pg["id"]
        for pg in client.get(f"/process-groups/{root_id}/process-groups")["processGroups"]
    }

    if args.reset:
        for name in args.groups:
            if name in existing:
                stop_and_delete_pg(client, existing.pop(name), name)

    positions = {
        "BATCH_FILES": (0, 0),
        "CENSUS_API": (450, 0),
        "LIVE_TO_KAFKA": (900, 0),
    }

    for name in args.groups:
        if name not in existing:
            pg_id = create_pg(client, root_id, name, positions[name], ctx_id)
            if name == "BATCH_FILES":
                build_batch_files(client, pg_id, cs_id)
            elif name == "CENSUS_API":
                build_census_api(client, pg_id, cs_id)
            else:
                build_live_to_kafka(client, pg_id)
            existing[name] = pg_id
        else:
            bind_parameter_context(client, existing[name], ctx_id)
            print(f"Process group '{name}' already exists ({existing[name]})")

        # Give NiFi a moment to evaluate processor validation
        time.sleep(2)
        assert_all_valid(client, existing[name], name)
        client.put(f"/flow/process-groups/{existing[name]}", {"id": existing[name], "state": "RUNNING"})
        print(f"Started process group '{name}'")

    export_flows(client, root_id, secrets_to_guard)
    print("\nNiFi setup complete. All 3 process groups are RUNNING.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
