"""Chunk 2 acceptance checks (run inside the Spark image by check_chunk2.sh).

PASS = verified, FAIL = wrong, WAIT = an input is still missing (for example
the MEDSL file you download by hand, or the Census key). Exit code: 1 if any
FAIL, 2 if only WAITs remain, 0 when everything passed.
"""
from __future__ import annotations

import json
import os
import pathlib
import subprocess
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import provenance  # noqa: E402

RAW, SYN, ROOT = provenance.RAW_DIR, provenance.SYNTHETIC_DIR, provenance.PROJECT_ROOT
REPORTS = ROOT / "reports"
# Facts published by Dataverse for the pinned MEDSL release (DDI metadata).
MEDSL_FILE, MEDSL_VERSION, MEDSL_ROWS = "countypres_2000-2024.csv", "20.0", 94_151
PROJECT_YEARS = (2000, 2004, 2008, 2012, 2016, 2020)
VINTAGES = (2012, 2016, 2020)

results: list[tuple[str, str, str]] = []


def report(status: str, label: str, detail: str = "") -> None:
    results.append((status, label, detail))
    colour = {"PASS": "32", "FAIL": "31", "WAIT": "33"}[status]
    print(f"\033[{colour}m[{status}]\033[0m {label}" + (f"  ({detail})" if detail else ""))


def check(label: str, ok: bool, detail: str = "") -> None:
    report("PASS" if ok else "FAIL", label, detail)


def manifest_entry(path: pathlib.Path) -> dict | None:
    return provenance.load_manifest().get(provenance.manifest_key(path))


def main() -> int:
    # ---------------------------------------------------------- C2-01 rules
    tests = subprocess.run([sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider",
                            str(ROOT / "scripts" / "tests")], capture_output=True, text=True)
    last = (tests.stdout.strip().splitlines() or ["no output"])[-1]
    check("C2-01 cleaning-rule unit tests", tests.returncode == 0, last)

    # ---------------------------------------------------------- C2-02 MEDSL file
    medsl = RAW / "medsl" / MEDSL_FILE
    if not medsl.exists():
        report("WAIT", "C2-02 MEDSL file registered",
               f"download data/raw/medsl/{MEDSL_FILE} by hand, then: bash scripts/lake.sh data-medsl")
    else:
        e = manifest_entry(medsl)
        ok = bool(e) and e.get("md5_verified") and e.get("dataset_version") == MEDSL_VERSION \
            and e.get("sha256") == provenance.sha256_of(medsl)
        check("C2-02 MEDSL file registered (MD5 = Dataverse, version pinned, SHA-256 unchanged)",
              ok, f"version {e.get('dataset_version') if e else '?'}")

    # ---------------------------------------------------------- C2-03 Census files
    key = (os.getenv("CENSUS_API_KEY") or "").strip()
    census_files = [RAW / "census" / f"acs5_{y}_county.json" for y in VINTAGES]
    if not all(p.exists() for p in census_files):
        why = "add CENSUS_API_KEY to .env" if not key else "run: bash scripts/lake.sh data-census"
        report("WAIT", "C2-03 Census ACS 2012/2016/2020 files", why)
    else:
        problems = []
        for p in census_files:
            e = manifest_entry(p)
            if not e or e.get("sha256") != provenance.sha256_of(p):
                problems.append(f"{p.name}: not in manifest or modified")
            elif not 3100 <= e.get("rows", 0) <= 3300:
                problems.append(f"{p.name}: {e.get('rows')} rows")
        check("C2-03 Census ACS 2012/2016/2020 files (manifest + 3,100-3,300 counties)",
              not problems, "; ".join(problems))

    # ---------------------------------------------------------- C2-04 secret hygiene
    manifest_text = provenance.MANIFEST.read_text(encoding="utf-8") if provenance.MANIFEST.exists() else ""
    leaked = (key and key in manifest_text) or "key=" in manifest_text
    check("C2-04 no API key in the provenance manifest", not leaked)

    # ---------------------------------------------------------- C2-05/06 real profile
    summary_path = REPORTS / "profiling" / "profile_summary.json"
    summary = json.loads(summary_path.read_text()) if summary_path.exists() else {}
    m = summary.get("medsl")
    if not medsl.exists():
        report("WAIT", "C2-05 MEDSL profile", "needs the MEDSL file")
    elif not m or m.get("file") != MEDSL_FILE:
        report("FAIL", "C2-05 MEDSL profile", "run: bash scripts/lake.sh profile")
    else:
        years_ok = all(y in m["years"] for y in PROJECT_YEARS)
        states_ok = all(m["states_per_year"].get(str(y)) == 51 for y in PROJECT_YEARS)
        check("C2-05 MEDSL profile: schema, rows, years, 51 states",
              not m.get("missing_columns") and m["rows"] == MEDSL_ROWS and years_ok and states_ok
              and not m["bad_state_po"],
              f"rows={m['rows']:,} (Dataverse says {MEDSL_ROWS:,}), years={m['years']}")
        sc = m["in_scope"]
        check("C2-05b 2000-2020: no duplicates, no empty mode, and the mode rule matches "
              "totalvotes in every county",
              sc["duplicate_rows_natural_key"] == 0 and sc["blank_mode_rows"] == 0
              and sc["counties_totalvotes_mismatch"] == 0,
              f"duplicates={sc['duplicate_rows_natural_key']}, empty modes={sc['blank_mode_rows']}, "
              f"total mismatches={sc['counties_totalvotes_mismatch']}, "
              f"counties TOTAL+breakdown={sc['counties_total_and_breakdown']}, "
              f"breakdown only={sc['counties_breakdown_only']}")
        gaps = {y: m["national_gap_pct"].get(str(y)) for y in PROJECT_YEARS}
        worst = max(abs(g) for g in gaps.values() if g is not None)
        check("C2-06 national totals within 1% of the official FEC totals",
              all(g is not None for g in gaps.values()) and worst < 1.0,
              ", ".join(f"{y}: {g:+.2f}%" for y, g in gaps.items() if g is not None))

    c = summary.get("census")
    if not all(p.exists() for p in census_files):
        report("WAIT", "C2-07 Census profile", "needs the Census files")
    elif not c or not all(f"acs5_{y}_county.json" in c for y in VINTAGES):
        report("FAIL", "C2-07 Census profile", "run: bash scripts/lake.sh profile")
    else:
        ok = all(v["duplicate_fips"] == 0 and "72" in v["states_outside_scope"] for v in c.values())
        ct2020 = c["acs5_2020_county.json"]["connecticut_units"]
        ok = ok and ct2020 == [f"09{n:03d}" for n in range(1, 16, 2)]
        check("C2-07 Census profile: no duplicate FIPS, Puerto Rico out of scope, 8 CT counties in 2020",
              ok, f"CT 2020 = {', '.join(ct2020)}")

    # ---------------------------------------------------------- C2-08 synthetic fallback
    syn_summary = REPORTS / "profiling_synthetic" / "profile_summary.json"
    if not (SYN / "medsl" / "countypres_synthetic.csv").exists() or not syn_summary.exists():
        report("WAIT", "C2-08 synthetic fallback",
               "bash scripts/lake.sh data-synthetic && bash scripts/lake.sh profile --source synthetic")
    else:
        s = json.loads(syn_summary.read_text())["medsl"]
        planted = (s["counties_total_and_breakdown"], s["counties_breakdown_only"],
                   s["rows_missing_fips"], s["counties_totalvotes_mismatch"])
        check("C2-08 profiler finds exactly the traps planted in the synthetic data",
              planted == (24, 24, 12, 0),
              f"total+breakdown={planted[0]}, breakdown-only={planted[1]}, "
              f"missing FIPS={planted[2]}, total mismatches={planted[3]}")
    mixed = list((RAW / "medsl").glob("*synthetic*")) + list((RAW / "census").glob("*synthetic*"))
    check("C2-09 synthetic files never mixed into data/raw/", not mixed,
          ", ".join(p.name for p in mixed))

    statuses = [r[0] for r in results]
    print()
    if "FAIL" in statuses:
        print(f"Chunk 2: {statuses.count('FAIL')} test(s) FAILED")
        return 1
    if "WAIT" in statuses:
        print(f"Chunk 2: {statuses.count('PASS')} passed, {statuses.count('WAIT')} waiting for input")
        return 2
    print("Chunk 2: ALL TESTS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
