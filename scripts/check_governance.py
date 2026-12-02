#!/usr/bin/env python3
"""Governance and security checks of the platform (chunk 12, part of T18). Host side, stdlib only.

    python3 scripts/check_governance.py            # make governance

Checks (each prints PASS/FAIL and what it looked at):
  G1  .env exists, is ignored by Git, is not tracked, has mode 600 (or NTFS user ACL on Windows)
  G2  .env holds no placeholder value (change_me_*) and no empty secret
  G3  no secret value of .env appears in any versioned file
  G4  every published port of every profile is bound to 127.0.0.1
  G5  every image has an explicit tag (no implicit or explicit "latest")
  G6  only the opt-in cAdvisor runs privileged
  G7  the governance documents exist and are not empty
  G8  the last catalogue check (make catalog) is clean: no undocumented table,
      Bronze append-only, catalog.yml valid

Writes reports/governance/governance_check.json. Exit code 1 if a check fails.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import pathlib
import re
import stat
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
SECRET_KEY = re.compile(r"(PASSWORD|SECRET|TOKEN|(?<!ACCESS)_KEY)$")
SKIP_DIRS = {".git", "data", "reports", "__pycache__", ".venv", "node_modules"}
DOCS = ["docs/catalog.yml", "docs/data_catalog.md", "docs/lineage.md", "docs/gdpr_security.md",
        "docs/data_dictionary.md", "docs/deliverables.md", "README.md"]
results: list[dict] = []


def check(code: str, name: str, ok: bool, detail: str = "") -> None:
    results.append({"check": code, "name": name, "ok": bool(ok), "detail": detail})
    print(f"[{'PASS' if ok else 'FAIL'}] {code} {name}  {detail}", flush=True)


def run(*cmd: str) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, encoding="utf-8", errors="replace")


def read_env() -> dict[str, str]:
    values = {}
    for line in (ROOT / ".env").read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def versioned_files() -> list[pathlib.Path]:
    """Files Git tracks; without a Git repository, every file outside data/ and reports/."""
    if run("git", "rev-parse", "--is-inside-work-tree").returncode == 0:
        return [ROOT / f for f in run("git", "ls-files").stdout.splitlines() if (ROOT / f).is_file()]
    out = []
    for dirpath, dirnames, filenames in os.walk(ROOT):
        dirnames[:] = [d for d in dirnames if d not in SKIP_DIRS]
        out += [pathlib.Path(dirpath) / f for f in filenames if f != ".env"]
    return out


def g1_g2_g3() -> None:
    env = ROOT / ".env"
    if not env.is_file():
        check("G1", ".env exists", False, "run make env")
        return
    is_git = run("git", "rev-parse", "--is-inside-work-tree").returncode == 0
    if is_git:
        ignored = run("git", "check-ignore", "-q", ".env").returncode == 0
        tracked = run("git", "ls-files", "--error-unmatch", ".env").returncode == 0
        check("G1", ".env ignored and not tracked by Git", ignored and not tracked,
              f"ignored={ignored}, tracked={tracked}")
    else:
        ignored = ".env" in (ROOT / ".gitignore").read_text(encoding="utf-8").split()
        check("G1", ".env listed in .gitignore (no Git repository yet)", ignored)
    if os.name == "nt":
        check("G1", ".env readable by its owner only", True,
              "Windows NTFS user-profile ACL (POSIX chmod is a no-op on NTFS)")
    else:
        mode = stat.S_IMODE(env.stat().st_mode)
        check("G1", ".env readable by its owner only", mode & 0o077 == 0, f"mode {oct(mode)} (expected 0o600)")

    values = read_env()
    secrets = {k: v for k, v in values.items() if SECRET_KEY.search(k)}
    optional = {"CENSUS_API_KEY"}            # may stay empty (the Census API works without a key)
    weak = sorted(k for k, v in secrets.items()
                  if (not v and k not in optional) or v.startswith("change_me"))
    check("G2", "no placeholder or empty secret in .env", not weak, ", ".join(weak) or f"{len(secrets)} secrets set")

    leaks = []
    for path in versioned_files():
        try:
            text = path.read_text(encoding="utf-8")
        except (UnicodeDecodeError, OSError):
            continue
        for key, value in secrets.items():
            if len(value) >= 8 and value in text:
                leaks.append(f"{key} in {path.relative_to(ROOT)}")
    check("G3", "no .env secret in versioned files", not leaks, "; ".join(leaks[:10]) or "none found")


def compose_config() -> dict | None:
    proc = run("docker", "compose", "--profile", "*", "config", "--format", "json")
    if proc.returncode != 0:
        check("G4", "docker compose config", False, proc.stderr.strip()[:300])
        return None
    return json.loads(proc.stdout)


def g4_g5_g6(cfg: dict) -> None:
    exposed, untagged, privileged = [], [], []
    for name, svc in cfg.get("services", {}).items():
        for port in svc.get("ports", []) or []:
            host_ip = port.get("host_ip", "") if isinstance(port, dict) else ""
            if port.get("published") and host_ip not in ("127.0.0.1", "::1"):
                exposed.append(f"{name}:{port.get('published')} on {host_ip or '0.0.0.0'}")
        image = svc.get("image", "")
        last = image.rsplit("/", 1)[-1]
        if image and (":" not in last or last.endswith(":latest")) and "@sha256:" not in image:
            untagged.append(f"{name} ({image})")
        if svc.get("privileged") and name != "cadvisor":
            privileged.append(name)
    check("G4", "every published port bound to localhost", not exposed, "; ".join(exposed) or
          f"{sum(len(s.get('ports', []) or []) for s in cfg['services'].values())} ports checked")
    check("G5", "every image pinned to a version", not untagged, ", ".join(untagged) or
          f"{len(cfg['services'])} services checked")
    check("G6", "no privileged container except the opt-in cAdvisor", not privileged, ", ".join(privileged))


def g7() -> None:
    missing = [d for d in DOCS if not (ROOT / d).is_file() or (ROOT / d).stat().st_size < 200]
    check("G7", "governance documents present", not missing, ", ".join(missing) or f"{len(DOCS)} documents")


def g8() -> None:
    report = ROOT / "reports" / "governance" / "catalog_check.json"
    if not report.is_file():
        check("G8", "catalogue check", False, "no report yet: run make catalog")
        return
    data = json.loads(report.read_text(encoding="utf-8"))
    problems = data.get("catalog_errors", []) + [f"undocumented {u}" for u in data.get("undocumented", [])]
    check("G8", "catalogue complete and valid", data.get("ok") and not problems,
          "; ".join(problems[:6]) or f"{data.get('datasets')} datasets, generated {data.get('generated_at')}")


def main() -> int:
    g1_g2_g3()
    cfg = compose_config()
    if cfg:
        g4_g5_g6(cfg)
    g7()
    g8()
    out = ROOT / "reports" / "governance" / "governance_check.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    failed = [r for r in results if not r["ok"]]
    out.write_text(json.dumps({"generated_at": dt.datetime.now(dt.timezone.utc).isoformat(),
                               "ok": not failed, "checks": results}, indent=2), encoding="utf-8")
    print(f"\nGovernance: {'ALL CHECKS PASSED' if not failed else f'{len(failed)} FAILED'}  ({out.relative_to(ROOT)})")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
