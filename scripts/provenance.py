"""Provenance manifest shared by every acquisition script (standard library only).

Each downloaded file gets an entry in data/raw/_manifest.json:
source, URL, download time (UTC), size and SHA-256. This is the traceability
that the GDPR / governance section of the project promises, and Spark copies
these fields into the Bronze tables in chunk 5.

Inside the Spark container the scripts live in /scripts, so PROJECT_ROOT is
"/" and RAW_DIR is /data/raw (the ./data volume). On the host the same code
resolves to ./data/raw. No configuration needed.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import pathlib

PROJECT_ROOT = pathlib.Path(__file__).resolve().parent.parent
RAW_DIR = PROJECT_ROOT / "data" / "raw"
SYNTHETIC_DIR = PROJECT_ROOT / "data" / "synthetic"
MANIFEST = RAW_DIR / "_manifest.json"
USER_AGENT = "us-elections-lakehouse/1.0 (student project; public aggregated data)"


def sha256_of(path: pathlib.Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for block in iter(lambda: fh.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat()


def atomic_write(path: pathlib.Path, data: bytes) -> None:
    """Write to <name>.part then rename: an interrupted download never leaves
    a truncated file under the final name."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".part")
    tmp.write_bytes(data)
    os.replace(tmp, path)


def manifest_key(path: pathlib.Path) -> str:
    # as_posix(): same key on Windows and Linux ("data/raw/medsl/...").
    return path.resolve().relative_to(PROJECT_ROOT).as_posix()


def load_manifest() -> dict:
    return json.loads(MANIFEST.read_text(encoding="utf-8")) if MANIFEST.exists() else {}


def record(path: pathlib.Path, source: str, url: str, **extra) -> dict:
    """Add or replace the manifest entry for one file and return it."""
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    manifest = load_manifest()
    entry = {
        "source": source,
        "url": url,
        "downloaded_at_utc": utc_now(),
        "size_bytes": path.stat().st_size,
        "sha256": sha256_of(path),
        **extra,
    }
    manifest[manifest_key(path)] = entry
    tmp = MANIFEST.with_name(MANIFEST.name + ".part")
    tmp.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(tmp, MANIFEST)
    return entry
