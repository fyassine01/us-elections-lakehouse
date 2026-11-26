"""Small MLflow helpers shared by training, scoring and checks (chunk 8)."""
from __future__ import annotations

import os
import time
import urllib.error
import urllib.request

MODEL_NAME = os.getenv("MLFLOW_MODEL_NAME", "state_flip_classifier")
MODEL_ALIAS = "current"
EXPERIMENT = os.getenv("MLFLOW_EXPERIMENT", "us-elections-flip")


def tracking_uri() -> str:
    return os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000")


def wait_for_mlflow(max_wait_s: int = 120) -> None:
    """The server needs a few seconds after 'docker compose up' (database migrations)."""
    url = tracking_uri().rstrip("/") + "/health"
    deadline = time.time() + max_wait_s
    while True:
        try:
            with urllib.request.urlopen(url, timeout=5) as resp:
                if resp.status == 200:
                    return
        except (urllib.error.URLError, OSError):
            pass
        if time.time() > deadline:
            raise RuntimeError(f"MLflow is not reachable at {url}: run 'make up-mlflow' first")
        time.sleep(3)
