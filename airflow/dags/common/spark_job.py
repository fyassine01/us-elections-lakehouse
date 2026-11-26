"""Airflow side of the Spark job runner (chunk 9).

SparkJobOperator asks the runner (service spark-runner, Spark image) to start
`python jobs/<job>.py <args>`, then follows it: the job's log is copied into
the Airflow task log, and the task fails if the job's exit code is not 0.
Killing the task in the UI cancels the Spark job.

Nothing here imports Spark: the Airflow image stays small and keeps its own
dependency constraints.
"""
from __future__ import annotations

import os
import time
from datetime import timedelta

import requests
from airflow.exceptions import AirflowException
from airflow.models import BaseOperator

SPARK_POOL = "spark"          # created by airflow-init with 1 slot
DEFAULT_ARGS = {
    "owner": "lakehouse",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(hours=1),
}
# A loaded laptop can lose Docker DNS or the runner for a few seconds: one failed
# poll must not fail a task whose Spark job is still running fine.
MAX_RUNNER_OUTAGE_S = 600
TRANSIENT_ERRORS = (requests.ConnectionError, requests.Timeout)


def _runner() -> tuple[str, dict]:
    url = os.environ.get("SPARK_RUNNER_URL", "http://spark-runner:8099").rstrip("/")
    token = os.environ.get("SPARK_RUNNER_TOKEN", "")
    if not token:
        raise AirflowException("SPARK_RUNNER_TOKEN is not set in the Airflow containers")
    return url, {"Authorization": f"Bearer {token}"}


class SparkJobOperator(BaseOperator):
    """Run spark/jobs/<job>.py in the Spark image and wait for it."""

    template_fields = ("args",)
    ui_color = "#fde2c8"

    def __init__(self, *, job: str, args: list[str] | None = None, poll_seconds: int = 10, **kwargs):
        kwargs.setdefault("pool", SPARK_POOL)
        super().__init__(**kwargs)
        self.job = job
        self.args = list(args or [])
        self.poll_seconds = poll_seconds
        self._job_id: str | None = None

    def _call(self, method: str, url: str, headers: dict, **kwargs) -> requests.Response:
        """HTTP call that rides out short runner/DNS outages (and 5xx), up to MAX_RUNNER_OUTAGE_S."""
        deadline = time.monotonic() + MAX_RUNNER_OUTAGE_S
        while True:
            try:
                resp = requests.request(method, url, headers=headers, timeout=30, **kwargs)
                if resp.status_code < 500:
                    return resp
                problem = f"HTTP {resp.status_code}"
            except TRANSIENT_ERRORS as exc:
                problem = str(exc).splitlines()[0][:200]
            if time.monotonic() > deadline:
                raise AirflowException(f"Spark runner unreachable for {MAX_RUNNER_OUTAGE_S}s: {problem}")
            self.log.warning("Spark runner not reachable (%s); retrying in %ss", problem, self.poll_seconds)
            time.sleep(self.poll_seconds)

    def _same_job_running(self, url: str, headers: dict) -> str | None:
        """Id of a runner job identical to this task (left by a previous attempt), if one is running."""
        jobs = self._call("GET", f"{url}/jobs", headers).json().get("jobs", [])
        for j in jobs:
            if j["state"] == "running" and j["job"] == self.job and j["args"] == self.args:
                return j["id"]
        return None

    def execute(self, context):
        url, headers = _runner()
        # 1. submit (the runner answers 409 while another Spark job is running). If the
        #    running job is THIS task's job from a previous attempt, follow it instead of
        #    starting the same work twice.
        while True:
            resp = self._call("POST", f"{url}/jobs", headers, json={"job": self.job, "args": self.args})
            if resp.status_code == 202:
                self._job_id = resp.json()["id"]
                self.log.info("Started %s %s (runner job %s)", self.job, self.args, self._job_id)
                break
            if resp.status_code == 409:
                previous = self._same_job_running(url, headers)
                if previous:
                    self._job_id = previous
                    self.log.info("Attached to %s %s already running (runner job %s, previous attempt)",
                                  self.job, self.args, previous)
                    break
                self.log.info("Runner busy (%s); retrying in %ss", resp.json().get("error"), self.poll_seconds)
                time.sleep(self.poll_seconds)
                continue
            raise AirflowException(f"runner refused {self.job}: HTTP {resp.status_code} {resp.text[:300]}")

        # 2. follow: copy new log lines, stop on a final state
        offset, state = 0, "running"
        while True:
            r = self._call("GET", f"{url}/jobs/{self._job_id}", headers, params={"offset": offset})
            if r.status_code == 404:
                raise AirflowException(f"runner lost job {self._job_id} (spark-runner restarted?)")
            r.raise_for_status()
            body = r.json()
            for line in body.get("log", "").splitlines():
                self.log.info("| %s", line)
            offset, state = body["offset"], body["state"]
            if state != "running" and not body.get("log"):
                break
            if state == "running":
                time.sleep(self.poll_seconds)
        if state != "success":
            raise AirflowException(f"{self.job} ended in state {state} (exit code {body.get('exit_code')})")
        return {"job": self.job, "runner_job_id": self._job_id, "exit_code": body.get("exit_code")}

    def on_kill(self):
        if not self._job_id:
            return
        url, headers = _runner()
        try:
            requests.post(f"{url}/jobs/{self._job_id}/cancel", headers=headers, timeout=10)
            self.log.info("Cancel requested for runner job %s", self._job_id)
        except requests.RequestException as exc:
            self.log.warning("Could not cancel runner job %s: %s", self._job_id, exc)
