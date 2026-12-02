"""Data catalogue + lineage model (chunk 12). Pure Python: no Spark, no network.

docs/catalog.yml holds the hand-written metadata of every dataset. This module
loads it, validates it (required fields, unique names, known owners, inputs that
exist, no cycle in the lineage) and renders the Markdown/Mermaid documents.
spark/jobs/build_catalog.py adds the facts read from the real tables.
"""
from __future__ import annotations

import pathlib
import re
from collections import defaultdict

import yaml

REQUIRED = ("name", "kind", "layer", "path", "description", "grain", "source", "produced_by",
            "inputs", "frequency", "quality", "owner", "sensitivity", "retention")
KINDS = {"external", "files", "kafka", "delta", "mlflow", "postgres", "view", "consumer"}
LAYERS = ("source", "bronze", "silver", "gold", "serving")
LAYER_TITLES = {"source": "Sources", "bronze": "Bronze (raw, immutable)", "silver": "Silver (validated)",
                "gold": "Gold (business, ML)", "serving": "Serving (warehouse, apps)"}


def load(path: str | pathlib.Path) -> dict:
    with open(path, encoding="utf-8") as fh:
        doc = yaml.safe_load(fh)
    if not isinstance(doc, dict) or not isinstance(doc.get("datasets"), list):
        raise ValueError(f"{path}: expected a mapping with a 'datasets' list")
    return doc


def validate(doc: dict) -> list[str]:
    """Every problem found, as readable sentences (an empty list means valid)."""
    errors: list[str] = []
    owners = doc.get("owners") or {}
    levels = doc.get("sensitivity_levels") or {}
    seen: set[str] = set()
    for i, ds in enumerate(doc["datasets"]):
        name = ds.get("name", f"#{i}")
        for key in REQUIRED:
            value = ds.get(key)
            if value is None or (isinstance(value, str) and not value.strip()):
                errors.append(f"{name}: field '{key}' is missing or empty")
        if name in seen:
            errors.append(f"{name}: duplicate name")
        seen.add(name)
        if ds.get("kind") not in KINDS:
            errors.append(f"{name}: unknown kind {ds.get('kind')!r}")
        if ds.get("layer") not in LAYERS:
            errors.append(f"{name}: unknown layer {ds.get('layer')!r}")
        if ds.get("owner") not in owners:
            errors.append(f"{name}: owner {ds.get('owner')!r} is not declared under 'owners'")
        if ds.get("sensitivity") not in levels:
            errors.append(f"{name}: sensitivity {ds.get('sensitivity')!r} is not declared")
        if not isinstance(ds.get("inputs", []), list):
            errors.append(f"{name}: 'inputs' must be a list")
        if ds.get("kind") == "delta" and not str(ds.get("path", "")).startswith(f"s3a://{ds.get('layer')}/"):
            errors.append(f"{name}: a Delta table of layer {ds.get('layer')} must live in s3a://{ds.get('layer')}/")
    for ds in doc["datasets"]:
        for src in ds.get("inputs") or []:
            if src not in seen:
                errors.append(f"{ds.get('name')}: input {src!r} is not a catalogued dataset")
    cycle = find_cycle(doc)
    if cycle:
        errors.append("lineage has a cycle: " + " -> ".join(cycle))
    return errors


def find_cycle(doc: dict) -> list[str] | None:
    """Depth-first search on input -> output edges; returns one cycle or None."""
    graph = {ds["name"]: list(ds.get("inputs") or []) for ds in doc["datasets"] if "name" in ds}
    state: dict[str, int] = {}          # 1 = on the stack, 2 = done
    stack: list[str] = []

    def visit(node: str) -> list[str] | None:
        state[node] = 1
        stack.append(node)
        for parent in graph.get(node, []):
            if state.get(parent) == 1:
                return stack[stack.index(parent):] + [parent]
            if parent in graph and state.get(parent) is None:
                found = visit(parent)
                if found:
                    return found
        stack.pop()
        state[node] = 2
        return None

    for node in graph:
        if state.get(node) is None:
            found = visit(node)
            if found:
                return found
    return None


def by_name(doc: dict) -> dict[str, dict]:
    return {ds["name"]: ds for ds in doc["datasets"]}


def downstream(doc: dict, name: str) -> list[str]:
    """Every dataset that depends, directly or not, on `name` (impact analysis)."""
    children = defaultdict(list)
    for ds in doc["datasets"]:
        for src in ds.get("inputs") or []:
            children[src].append(ds["name"])
    out, todo = [], list(children[name])
    while todo:
        node = todo.pop(0)
        if node not in out:
            out.append(node)
            todo.extend(children[node])
    return out


def delta_paths(doc: dict) -> dict[str, str]:
    """s3a path -> dataset name, for the Delta tables."""
    return {ds["path"]: ds["name"] for ds in doc["datasets"] if ds.get("kind") == "delta"}


def warehouse_objects(doc: dict) -> dict[str, str]:
    """'dw.<object>' -> dataset name, for PostgreSQL tables and views."""
    return {ds["path"].split(".", 1)[1]: ds["name"] for ds in doc["datasets"] if ds.get("kind") in ("postgres", "view")}


# ------------------------------------------------------------------ rendering
def _node(name: str) -> str:
    return re.sub(r"[^A-Za-z0-9_]", "_", name)


def mermaid(doc: dict) -> str:
    """Lineage as a Mermaid flowchart (GitHub and most Markdown viewers render it)."""
    lines = ["flowchart LR"]
    for layer in LAYERS:
        members = [ds for ds in doc["datasets"] if ds["layer"] == layer]
        if not members:
            continue
        lines.append(f'  subgraph {layer}["{LAYER_TITLES[layer]}"]')
        for ds in members:
            shape = ('[("{}")]' if ds["kind"] in ("delta", "postgres") else
                     '(["{}"])' if ds["kind"] in ("view", "consumer") else '["{}"]')
            lines.append(f"    {_node(ds['name'])}{shape.format(ds['name'])}")
        lines.append("  end")
    for ds in doc["datasets"]:
        for src in ds.get("inputs") or []:
            lines.append(f"  {_node(src)} --> {_node(ds['name'])}")
    return "\n".join(lines)


def jobs(doc: dict) -> dict[str, dict[str, list[str]]]:
    """produced_by -> {'inputs': [...], 'outputs': [...]} (one line per job in lineage.md)."""
    out: dict[str, dict[str, list[str]]] = {}
    for ds in doc["datasets"]:
        job = out.setdefault(ds["produced_by"], {"inputs": [], "outputs": []})
        job["outputs"].append(ds["name"])
        for src in ds.get("inputs") or []:
            if src not in job["inputs"]:
                job["inputs"].append(src)
    for job in out.values():                 # an output of the same job is not an input of it
        job["inputs"] = [i for i in job["inputs"] if i not in job["outputs"]]
    return out


def _cell(value) -> str:
    text = ", ".join(map(str, value)) if isinstance(value, list) else str(value)
    return text.replace("|", "\\|").replace("\n", " ")


def _size(n) -> str:
    if n is None:
        return "—"
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024:
            return f"{n:.0f} {unit}"
        n /= 1024
    return f"{n:.1f} TB"


def render_catalog(doc: dict, facts: dict[str, dict], generated_at: str) -> str:
    """docs/data_catalog.md: metadata (catalog.yml) + facts read from the real tables."""
    owners, levels = doc.get("owners", {}), doc.get("sensitivity_levels", {})
    out = [
        "# Data catalogue — US Elections Lakehouse",
        "",
        f"_Generated by `spark/jobs/build_catalog.py` on {generated_at} from `docs/catalog.yml` "
        "(meaning, owner, quality, sensitivity, retention) and the real tables (columns, types, rows, "
        "last write). Do not edit by hand: edit catalog.yml and run `make catalog`._",
        "",
        "> This is a documentary catalogue versioned in Git, regenerated on demand. It is not an "
        "automated metadata service (no Hive Metastore, DataHub or Unity Catalog in this project).",
        "",
        "## Owners", "",
        *[f"- **{k}**: {v}" for k, v in owners.items()],
        "", "## Sensitivity levels", "",
        *[f"- **{k}**: {v}" for k, v in levels.items()],
        "", "## Overview", "",
        "| Dataset | Layer | Kind | Grain | Owner | Sensitivity | Rows | Last write | Status |",
        "|---|---|---|---|---|---|---:|---|---|",
    ]
    for ds in doc["datasets"]:
        f = facts.get(ds["name"], {})
        rows = f.get("rows")
        out.append("| [{n}](#{a}) | {l} | {k} | {g} | {o} | {s} | {r} | {w} | {st} |".format(
            n=ds["name"], a=_node(ds["name"]).lower(), l=ds["layer"], k=ds["kind"], g=_cell(ds["grain"]),
            o=ds["owner"], s=ds["sensitivity"], r="—" if rows is None else f"{rows:,}",
            w=f.get("last_write", "—"), st=f.get("status", "not checked")))
    for layer in LAYERS:
        members = [ds for ds in doc["datasets"] if ds["layer"] == layer]
        if not members:
            continue
        out += ["", f"## {LAYER_TITLES[layer]}"]
        for ds in members:
            f = facts.get(ds["name"], {})
            out += ["", f'<a id="{_node(ds["name"]).lower()}"></a>', f"### {ds['name']}", "",
                    ds["description"], "",
                    "| Property | Value |", "|---|---|"]
            for key, label in (("path", "Name / path"), ("kind", "Kind"), ("grain", "Grain"),
                               ("source", "Source"), ("produced_by", "Produced by"), ("inputs", "Inputs"),
                               ("frequency", "Refresh frequency"), ("quality", "Quality rules"),
                               ("owner", "Owner"), ("sensitivity", "Sensitivity"), ("retention", "Retention")):
                value = ds.get(key)
                if key == "owner":
                    value = f"{value} — {owners.get(value, '?')}"
                out.append(f"| {label} | {_cell(value) if value not in (None, []) else '—'} |")
            for key, label in (("status", "Status (checked)"), ("rows", "Rows"), ("version", "Delta version"),
                               ("last_write", "Last write"), ("operation", "Last operation"),
                               ("files", "Files"), ("bytes", "Size"), ("partitions", "Partitioned by"),
                               ("append_only", "delta.appendOnly")):
                if f.get(key) not in (None, [], ""):
                    value = _size(f[key]) if key == "bytes" else f[key]
                    value = f"{value:,}" if key in ("rows", "files") else value
                    out.append(f"| {label} | {_cell(value)} |")
            impact = downstream(doc, ds["name"])
            if impact:
                out.append(f"| Downstream (impact) | {_cell(impact)} |")
            if f.get("columns"):
                out += ["", "| Column | Type | Nullable |", "|---|---|---|"]
                out += [f"| `{c}` | {t} | {'yes' if n else 'no'} |" for c, t, n in f["columns"]]
    return "\n".join(out) + "\n"


TEXT_LINEAGE = """\
MEDSL CSV -> NiFi -> MinIO Bronze -> Spark Silver -> Spark SQL Gold -> MLlib/MLflow
         -> PostgreSQL -> Streamlit

Simulator -> NiFi -> Kafka -> Spark Streaming -> Bronze/Silver/Gold live
         -> PostgreSQL -> Streamlit + Grafana

Census API -> NiFi -> MinIO Bronze -> Silver census -> Gold county_features -> ML"""


def render_lineage(doc: dict, generated_at: str) -> str:
    """docs/lineage.md: the guide's text lineage, the Mermaid graph and the job table."""
    out = [
        "# Data lineage — US Elections Lakehouse", "",
        f"_Generated by `spark/jobs/build_catalog.py` on {generated_at} from the `inputs` and "
        "`produced_by` fields of `docs/catalog.yml`._", "",
        "## The three paths (summary)", "", "```text", TEXT_LINEAGE, "```", "",
        "## Dataset-level lineage", "",
        "Cylinders are Delta or PostgreSQL tables, rounded boxes are views and applications.", "",
        "```mermaid", mermaid(doc), "```", "",
        "## Jobs: what each one reads and writes", "",
        "| Job / flow | Reads | Writes |", "|---|---|---|",
    ]
    for job, io in sorted(jobs(doc).items()):
        out.append(f"| `{_cell(job)}` | {_cell(io['inputs']) or '—'} | {_cell(io['outputs'])} |")
    out += ["", "## Impact analysis", "",
            "If a source changes, these datasets must be recomputed (transitive dependants):", ""]
    for ds in doc["datasets"]:
        if ds["layer"] == "source":
            out.append(f"- **{ds['name']}** → {', '.join(downstream(doc, ds['name'])) or 'nothing'}")
    out += ["", "## Run-level lineage", "",
            "Each simulation run carries its `run_id` from the simulator event to the warehouse "
            "(`dw.live_run`). `make purge-run run=<id>` uses exactly this chain to delete a test run "
            "everywhere (see docs/gdpr_security.md). Each Gold table also records `_gold_ts`, the "
            "Silver tables `_silver_ts`, Bronze `ingestion_ts`, and the MLflow run logs the Delta "
            "version of `gold/ml_features` it was trained on."]
    return "\n".join(out) + "\n"
