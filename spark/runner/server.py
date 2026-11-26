"""Spark job runner: lets Airflow start the Spark jobs INSIDE the Spark image (chunk 9).

Why: Airflow and Spark need different Python environments (Airflow 2.9 constraints
vs pyspark 3.5.1 + delta-spark + jars). Instead of installing Spark in Airflow, or
giving Airflow the Docker socket (= root on the host), Airflow calls this small
HTTP service, on the internal Docker network only.

    POST /jobs                 {"job": "gold_batch", "args": ["--x", "y"]}  -> 202 {"id": ...}
    GET  /jobs/<id>?offset=N   state, exit code and the log from byte N
    POST /jobs/<id>/cancel     SIGTERM (then SIGKILL after 30 s) to the job's process group
    GET  /health               no auth: {"ok": true, "running": n}

Security
  * Bearer token (SPARK_RUNNER_TOKEN), compared in constant time
  * only the jobs of ALLOWED_JOBS, arguments from a strict character set,
    started WITHOUT a shell (no injection), never a long-running streaming mode
  * no port published on the host (see docker-compose.yml)

Standard library only.
"""
from __future__ import annotations

import datetime as dt
import hmac
import json
import os
import pathlib
import re
import signal
import subprocess
import sys
import threading
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

APP_DIR = pathlib.Path(os.getenv("RUNNER_APP_DIR", "/app"))
LOG_DIR = pathlib.Path(os.getenv("RUNNER_LOG_DIR", "/reports/runner"))
PORT = int(os.getenv("SPARK_RUNNER_PORT", "8099"))
MAX_RUNNING = int(os.getenv("SPARK_RUNNER_MAX_JOBS", "1"))   # one JVM at a time on a laptop
KEEP_FINISHED = 300
MAX_LOG_CHUNK = 64 * 1024

ALLOWED_JOBS = {
    "check_sources", "bronze_history", "bronze_census", "silver_history", "silver_census",
    "silver_live", "gx_validate", "gold_batch", "gold_live", "train_flip_model", "predict_live",
    "publish_dw", "maintain_delta", "inspect_gold", "inspect_ml", "inspect_dw",
}
REQUIRED_ARGS = {"silver_live": "--once"}          # Airflow is not the streaming engine
FORBIDDEN_ARGS = {"--watch"}                       # no never-ending loops from Airflow
ARG_RE = re.compile(r"^[A-Za-z0-9_.:=/@,+-]{1,200}$")
JOB_ID_RE = re.compile(r"^[0-9a-f]{32}$")


class Busy(Exception):
    pass


def validate(body: object) -> tuple[str, list[str]]:
    """(job, args) or ValueError. Pure function: unit-tested in spark/tests/test_runner.py."""
    if not isinstance(body, dict):
        raise ValueError("body must be a JSON object")
    job, args = body.get("job"), body.get("args", [])
    if not isinstance(job, str) or job not in ALLOWED_JOBS:
        raise ValueError(f"job not allowed: {job!r}")
    if not isinstance(args, list) or len(args) > 40 or not all(isinstance(a, str) for a in args):
        raise ValueError("args must be a list of at most 40 strings")
    bad = [a for a in args if not ARG_RE.match(a)]
    if bad:
        raise ValueError(f"argument(s) with forbidden characters: {bad}")
    if FORBIDDEN_ARGS & set(args):
        raise ValueError(f"forbidden argument(s): {sorted(FORBIDDEN_ARGS & set(args))}")
    if job in REQUIRED_ARGS and REQUIRED_ARGS[job] not in args:
        raise ValueError(f"{job} must be started with {REQUIRED_ARGS[job]}")
    return job, args


class Job:
    def __init__(self, job: str, args: list[str]):
        self.id = uuid.uuid4().hex
        self.job, self.args = job, args
        self.state, self.exit_code = "running", None
        self.started = dt.datetime.now(dt.timezone.utc)
        self.ended: dt.datetime | None = None
        self.log_path = LOG_DIR / f"{self.started:%Y%m%dT%H%M%S}-{job}-{self.id[:8]}.log"
        self.proc: subprocess.Popen | None = None
        self.cancelled = False

    def as_dict(self) -> dict:
        return {"id": self.id, "job": self.job, "args": self.args, "state": self.state,
                "exit_code": self.exit_code, "started": self.started.isoformat(),
                "ended": self.ended.isoformat() if self.ended else None, "log_file": str(self.log_path)}


JOBS: dict[str, Job] = {}
LOCK = threading.Lock()


def running_count() -> int:
    return sum(1 for j in JOBS.values() if j.state == "running")


def start_job(job: str, args: list[str]) -> Job:
    with LOCK:
        if running_count() >= MAX_RUNNING:
            raise Busy(f"{MAX_RUNNING} job(s) already running")
        j = Job(job, args)
        LOG_DIR.mkdir(parents=True, exist_ok=True)
        log = j.log_path.open("wb")
        log.write(f"$ python jobs/{job}.py {' '.join(args)}\n".encode())
        log.flush()
        j.proc = subprocess.Popen([sys.executable, f"jobs/{job}.py", *args], cwd=APP_DIR,
                                  stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        JOBS[j.id] = j
        finished = sorted((x for x in JOBS.values() if x.state != "running"), key=lambda x: x.started)
        for old in finished[:-KEEP_FINISHED]:
            JOBS.pop(old.id, None)
    threading.Thread(target=wait_job, args=(j, log), daemon=True).start()
    print(f"[runner] started {j.job} {j.args} id={j.id}", flush=True)
    return j


def wait_job(j: Job, log) -> None:
    code = j.proc.wait()
    log.close()
    with LOCK:
        j.exit_code, j.ended = code, dt.datetime.now(dt.timezone.utc)
        j.state = "cancelled" if j.cancelled else ("success" if code == 0 else "failed")
    print(f"[runner] {j.job} id={j.id} -> {j.state} (exit {code})", flush=True)


def cancel_job(j: Job) -> None:
    if j.state != "running" or not j.proc:
        return
    j.cancelled = True
    try:
        os.killpg(j.proc.pid, signal.SIGTERM)
    except ProcessLookupError:
        return

    def force():
        try:
            j.proc.wait(timeout=30)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(j.proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
    threading.Thread(target=force, daemon=True).start()


def read_log(j: Job, offset: int) -> tuple[str, int]:
    try:
        with j.log_path.open("rb") as fh:
            fh.seek(max(offset, 0))
            data = fh.read(MAX_LOG_CHUNK)
    except FileNotFoundError:
        return "", offset
    return data.decode("utf-8", errors="replace"), max(offset, 0) + len(data)


class Handler(BaseHTTPRequestHandler):
    server_version = "spark-runner/1.0"

    def log_message(self, fmt, *args):   # one short line per request, never headers (token)
        sys.stderr.write(f"[runner] {self.command} {urlparse(self.path).path} -> {args[1] if len(args) > 1 else ''}\n")

    def send_json(self, status: int, payload: dict) -> None:
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def authorized(self) -> bool:
        expected = f"Bearer {os.environ.get('SPARK_RUNNER_TOKEN', '')}"
        given = self.headers.get("Authorization", "")
        if hmac.compare_digest(given.encode(), expected.encode()):
            return True
        self.send_json(401, {"error": "unauthorized"})
        return False

    def job_from_path(self, parts: list[str]) -> Job | None:
        if len(parts) < 2 or not JOB_ID_RE.match(parts[1]):
            self.send_json(404, {"error": "unknown job"})
            return None
        j = JOBS.get(parts[1])
        if not j:
            self.send_json(404, {"error": "unknown job"})
        return j

    def do_GET(self):
        url = urlparse(self.path)
        parts = [p for p in url.path.split("/") if p]
        if parts == ["health"]:
            with LOCK:
                return self.send_json(200, {"ok": True, "running": running_count(), "max": MAX_RUNNING})
        if not self.authorized():
            return
        if parts == ["jobs"]:
            with LOCK:
                return self.send_json(200, {"jobs": [j.as_dict() for j in JOBS.values()]})
        if parts and parts[0] == "jobs" and len(parts) == 2:
            j = self.job_from_path(parts)
            if j:
                try:
                    offset = int(parse_qs(url.query).get("offset", ["0"])[0])
                except ValueError:
                    offset = 0
                text, new_offset = read_log(j, offset)
                with LOCK:
                    payload = j.as_dict()
                self.send_json(200, {**payload, "log": text, "offset": new_offset})
            return
        self.send_json(404, {"error": "not found"})

    def do_POST(self):
        parts = [p for p in urlparse(self.path).path.split("/") if p]
        if not self.authorized():
            return
        if parts == ["jobs"]:
            try:
                length = min(int(self.headers.get("Content-Length", "0")), 64 * 1024)
                job, args = validate(json.loads(self.rfile.read(length) or b"{}"))
                j = start_job(job, args)
            except (ValueError, json.JSONDecodeError) as exc:
                return self.send_json(400, {"error": str(exc)})
            except Busy as exc:
                return self.send_json(409, {"error": str(exc), "retry": True})
            return self.send_json(202, j.as_dict())
        if len(parts) == 3 and parts[0] == "jobs" and parts[2] == "cancel":
            j = self.job_from_path(parts)
            if j:
                cancel_job(j)
                self.send_json(202, {"id": j.id, "cancel_requested": True})
            return
        self.send_json(404, {"error": "not found"})


def main() -> int:
    if len(os.environ.get("SPARK_RUNNER_TOKEN", "")) < 16:
        print("[runner] SPARK_RUNNER_TOKEN missing or shorter than 16 characters: refusing to start "
              "(run make env-update).", flush=True)
        return 1
    server = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)

    def shutdown(*_):
        with LOCK:
            for j in JOBS.values():
                cancel_job(j)
        threading.Thread(target=server.shutdown, daemon=True).start()
    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)
    print(f"[runner] listening on :{PORT}, {len(ALLOWED_JOBS)} allowed jobs, max {MAX_RUNNING} at a time",
          flush=True)
    server.serve_forever()
    return 0


if __name__ == "__main__":
    sys.exit(main())
