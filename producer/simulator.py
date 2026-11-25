"""Election-night simulator: replays the REAL 2020 county results as live updates.

What it does
  1. Reads the MEDSL county file and keeps the final 2020 result of every
     county (same mode rule and party mapping as the Silver layer).
  2. Splits each county's final result into N cumulative snapshots
     (update_seq 1..N). The last snapshot equals the official result exactly,
     so the Lambda reconciliation of chunk 7 can be checked to the vote.
  3. Spreads the snapshots over a compressed "election night" (polls close
     by time zone, big counties report more often, mail ballots shift the
     margin late) and POSTs them to NiFi ListenHTTP at the right moment.
  4. Injects faults ON PURPOSE, each counted in a manifest:
       duplicate  : the same event (same event_id) sent twice
       late       : an event delivered after a later update of its county
       corrupted  : an EXTRA, well-formed but invalid event (bad FIPS, wrong
                    sum, negative votes, pct > 100, unknown state, missing
                    event_id, total above expected) -> Spark quarantine
       malformed  : an EXTRA body that is not valid JSON -> NiFi dead-letter
     Corrupted and malformed events are additions: the valid stream is always
     complete, so the final valid state still equals the official result.

It is a SIMULATION, not an official live feed: every event says so
(source="simulator", is_simulated=true).

Outputs (data/export/simulator/<run_id>/):
  manifest.json : parameters + exact counts of every injected fault
  truth.csv     : final official result per county (what the stream converges to)
  events.jsonl  : every body sent, with its send time (always written)

Examples
  python simulator.py --duration-minutes 15                       # all counties
  python simulator.py --states AZ GA MI NV NC PA WI --duration-minutes 5
  python simulator.py --dry-run --states DE                        # no HTTP, files only

Standard library only.
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import glob
import json
import math
import os
import pathlib
import random
import sys
import time
import urllib.error
import urllib.request
from collections import Counter, defaultdict
from dataclasses import dataclass

VALID_STATES = {
    "AL", "AK", "AZ", "AR", "CA", "CO", "CT", "DE", "DC", "FL", "GA", "HI", "ID", "IL",
    "IN", "IA", "KS", "KY", "LA", "ME", "MD", "MA", "MI", "MN", "MS", "MO", "MT", "NE",
    "NV", "NH", "NJ", "NM", "NY", "NC", "ND", "OH", "OK", "OR", "PA", "RI", "SC", "SD",
    "TN", "TX", "UT", "VT", "VA", "WA", "WV", "WI", "WY",
}
# Hours after the first (Eastern) poll closings at which each state starts reporting.
POLL_CLOSE_OFFSET_H = {
    **dict.fromkeys("CT DE DC FL GA IN KY ME MD MA MI NH NJ NY NC OH PA RI SC VT VA WV".split(), 0.0),
    **dict.fromkeys("AL AR IL IA KS LA MN MS MO NE ND OK SD TN TX WI".split(), 1.0),
    **dict.fromkeys("AZ CO ID MT NM UT WY".split(), 2.0),
    **dict.fromkeys("CA NV OR WA".split(), 3.0),
    "AK": 5.0, "HI": 5.0,
}
NIGHT_HOURS = 10.0  # simulated length of the night, compressed into --duration-minutes
CORRUPTIONS = ("fips_short", "sum_mismatch", "negative_votes", "pct_out_of_range",
               "unknown_state", "missing_event_id", "over_expected")


@dataclass
class County:
    state_po: str
    fips: str
    name: str
    dem: int
    rep: int
    oth: int

    @property
    def total(self) -> int:
        return self.dem + self.rep + self.oth


# --------------------------------------------------------------------------- input
def normalize_fips(raw: str) -> str | None:
    s = (raw or "").strip()
    if s.endswith(".0"):
        s = s[:-2]
    return s.zfill(5) if s.isdigit() and len(s) <= 5 else None


def load_final_results(path: pathlib.Path, year: int, states: set[str]) -> tuple[list[County], Counter]:
    """Final result per county: TOTAL mode if present, else the sum of all modes."""
    skipped: Counter = Counter()
    acc: dict = defaultdict(lambda: {"name": "", "modes": defaultdict(Counter)})
    with path.open(newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            if row.get("year") != str(year) or row.get("office") != "US PRESIDENT":
                continue
            state = (row.get("state_po") or "").strip()
            if state not in VALID_STATES:
                skipped["unknown_state"] += 1
                continue
            if states and state not in states:
                continue  # not requested with --states: not an anomaly
            fips = normalize_fips(row.get("county_fips", ""))
            if fips is None:
                skipped["no_usable_fips"] += 1
                continue
            try:
                votes = int(float(row["candidatevotes"]))
            except (TypeError, ValueError):
                skipped["non_numeric_votes"] += 1
                continue
            party = row.get("party") if row.get("party") in ("DEMOCRAT", "REPUBLICAN") else "OTHER"
            unit = acc[(state, fips)]
            unit["name"] = (row.get("county_name") or "").title()
            unit["modes"][(row.get("mode") or "TOTAL").strip()][party] += max(votes, 0)

    counties = []
    for (state, fips), unit in sorted(acc.items()):
        modes = unit["modes"]
        votes = modes["TOTAL"] if "TOTAL" in modes else sum(modes.values(), Counter())
        county = County(state, fips, unit["name"], votes["DEMOCRAT"], votes["REPUBLICAN"], votes["OTHER"])
        if county.total > 0:
            counties.append(county)
        else:
            skipped["zero_votes"] += 1
    return counties, skipped


# ---------------------------------------------------------------------- snapshots
def build_snapshots(county: County, rng: random.Random) -> list[tuple[float, int, int, int]]:
    """Cumulative (fraction, dem, rep, oth) snapshots; monotonic; last = official."""
    size = max(county.total, 10)
    n = min(10, max(2, int(math.log10(size)) + rng.randint(-1, 2)))
    fractions = sorted(rng.uniform(0.05, 0.97) for _ in range(n - 1)) + [1.0]
    # bias > 0: Democratic votes counted later (mail ballots), < 0: the opposite.
    bias = max(-0.35, min(0.35, rng.gauss(0.0, 0.12)))
    snaps, prev = [], (0, 0, 0)
    for f in fractions:
        if f >= 1.0:
            cur = (county.dem, county.rep, county.oth)
        else:
            cur = (round(county.dem * f ** (1 + bias)),
                   round(county.rep * f ** (1 - bias)),
                   round(county.oth * f))
        cur = tuple(max(c, p) for c, p in zip(cur, prev))  # never decrease
        snaps.append((f, *cur))
        prev = cur
    assert snaps[-1][1:] == (county.dem, county.rep, county.oth)
    return snaps


def schedule(county: County, n: int, rng: random.Random) -> list[float]:
    """Simulated seconds after the first poll closing for each of n updates."""
    start_h = POLL_CLOSE_OFFSET_H.get(county.state_po, 1.0) + rng.uniform(0.05, 1.2)
    end_h = min(NIGHT_HOURS, start_h + rng.uniform(2.5, 7.5))
    return sorted(rng.uniform(start_h, end_h) * 3600 for _ in range(n))


# ------------------------------------------------------------------------ events
def iso(ts: dt.datetime) -> str:
    return ts.astimezone(dt.timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def make_event(run_id: str, year: int, county: County, seq: int, snap, expected: int | None,
               event_ts: dt.datetime) -> dict:
    _, dem, rep, oth = snap
    total = dem + rep + oth
    reliable = expected is not None
    return {
        "run_id": run_id,  # first key: survives truncation of malformed bodies
        "event_id": f"{run_id}-{year}-{county.fips}-{seq:03d}",
        "event_ts": iso(event_ts),
        "election_year": year,
        "update_seq": seq,
        "state_po": county.state_po,
        "county_fips": county.fips,
        "county_name": county.name,
        "votes_dem": dem,
        "votes_rep": rep,
        "votes_other": oth,
        "total_votes_counted": total,
        "expected_total_votes": expected,
        "expected_reliable": reliable,
        "pct_reporting": round(100.0 * total / expected, 1) if reliable else None,
        "source": "simulator",
        "is_simulated": True,
    }


def corrupt(event: dict, kind: str, n: int, rng: random.Random) -> dict:
    bad = dict(event)
    bad["event_id"] = f"{event['event_id']}-bad{n}"
    if kind == "fips_short":
        bad["county_fips"] = event["county_fips"][1:]
    elif kind == "sum_mismatch":
        bad["total_votes_counted"] = event["total_votes_counted"] + rng.randint(1, 500)
    elif kind == "negative_votes":
        bad["votes_rep"] = -abs(event["votes_rep"]) - 1
    elif kind == "pct_out_of_range":
        bad["expected_reliable"] = True
        bad["expected_total_votes"] = bad["expected_total_votes"] or event["total_votes_counted"]
        bad["pct_reporting"] = round(100 + rng.uniform(0.1, 50), 1)
    elif kind == "unknown_state":
        bad["state_po"] = "ZZ"
    elif kind == "missing_event_id":
        bad["event_id"] = None
    elif kind == "over_expected":
        bad["expected_reliable"] = True
        bad["expected_total_votes"] = max(event["total_votes_counted"] - 1, 0)
        bad["pct_reporting"] = 100.0
    bad["injected_fault"] = kind  # makes the quarantine easy to explain in the demo
    return bad


# -------------------------------------------------------------------------- send
def post(url: str, body: str, timeout: float = 10.0) -> int:
    request = urllib.request.Request(
        url, data=body.encode("utf-8"), method="POST",
        headers={"Content-Type": "application/json", "X-Event-Source": "simulator"})
    for attempt in range(1, 6):
        try:
            with urllib.request.urlopen(request, timeout=timeout) as resp:
                return resp.status
        except (urllib.error.URLError, TimeoutError, ConnectionError) as exc:
            if attempt == 5:
                raise RuntimeError(f"NiFi unreachable after 5 attempts: {exc}") from exc
            time.sleep(min(2 ** attempt, 15))
    return 0


def wait_for_endpoint(url: str, max_wait_s: int = 300) -> None:
    deadline = time.time() + max_wait_s
    while time.time() < deadline:
        try:
            urllib.request.urlopen(urllib.request.Request(url, method="GET"), timeout=5)
            return
        except urllib.error.HTTPError:
            return  # any HTTP answer (405 for GET) means ListenHTTP is up
        except (urllib.error.URLError, ConnectionError, TimeoutError):
            print(f"Waiting for NiFi at {url} ...", flush=True)
            time.sleep(5)
    raise SystemExit(f"NiFi ListenHTTP not reachable at {url}. Is LIVE_TO_KAFKA started?")


# -------------------------------------------------------------------------- main
def main() -> int:
    p = argparse.ArgumentParser(description="Election-night simulator (2020 replay).")
    p.add_argument("--input", default=None, help="MEDSL CSV (default: first data/raw/medsl/countypres_*.csv)")
    p.add_argument("--year", type=int, default=2020)
    p.add_argument("--states", nargs="*", default=[], help="limit to these state codes")
    p.add_argument("--duration-minutes", type=float, default=15.0, help="real length of the replay")
    p.add_argument("--run-id", default=None, help="same run id + seed = same event ids (idempotent replay)")
    p.add_argument("--seed", type=int, default=2020)
    p.add_argument("--reliable-share", type=float, default=0.7,
                   help="share of counties with a reliable expected_total_votes")
    p.add_argument("--dup-rate", type=float, default=0.03)
    p.add_argument("--late-rate", type=float, default=0.02)
    p.add_argument("--corrupt-rate", type=float, default=0.01)
    p.add_argument("--malformed-rate", type=float, default=0.005)
    p.add_argument("--min-faults", type=int, default=0,
                   help="inject at least this many of each fault type (useful for small test runs)")
    p.add_argument("--url", default=os.getenv("NIFI_INGEST_URL", "http://nifi:8088/ingest"))
    p.add_argument("--data-dir", default=os.getenv("DATA_DIR", "/data"))
    p.add_argument("--dry-run", action="store_true", help="write files only, no HTTP")
    args = p.parse_args()

    rng = random.Random(args.seed)
    data_dir = pathlib.Path(args.data_dir)
    run_id = args.run_id or f"sim{args.year}-s{args.seed}"
    states = {s.upper() for s in args.states}

    source = pathlib.Path(args.input) if args.input else None
    if source is None:
        candidates = sorted(glob.glob(str(data_dir / "raw" / "medsl" / "countypres_*.csv")))
        if not candidates:
            raise SystemExit("No MEDSL file in data/raw/medsl/ (chunk 2).")
        source = pathlib.Path(candidates[0])
    counties, skipped = load_final_results(source, args.year, states)
    if not counties:
        raise SystemExit(f"No county found for year {args.year} and states {sorted(states) or 'ALL'}.")

    # ---- build the plan: (send_at_seconds, kind, body)
    compression = NIGHT_HOURS * 3600 / (args.duration_minutes * 60)
    run_start = dt.datetime.now(dt.timezone.utc)
    plan: list[tuple[float, str, str]] = []
    valid_events: list[tuple[float, dict]] = []
    truth_rows = []
    for county in counties:
        snaps = build_snapshots(county, rng)
        times = schedule(county, len(snaps), rng)
        expected = None
        if rng.random() < args.reliable_share:  # estimate slightly above the final count
            expected = math.ceil(county.total * rng.uniform(1.00, 1.04))
        for seq, (snap, sim_t) in enumerate(zip(snaps, times), start=1):
            send_at = sim_t / compression
            event = make_event(run_id, args.year, county, seq, snap, expected,
                               run_start + dt.timedelta(seconds=send_at))
            valid_events.append((send_at, event))
        truth_rows.append({**county.__dict__, "total": county.total, "n_updates": len(snaps),
                           "expected_total_votes": expected, "expected_reliable": expected is not None})

    counts: Counter = Counter(valid=len(valid_events))
    fault_by_kind: Counter = Counter()

    def pick(rate: float) -> list[int]:
        chosen = [i for i in range(len(valid_events)) if rng.random() < rate]
        while len(chosen) < min(args.min_faults, len(valid_events)):
            chosen.append(rng.randrange(len(valid_events)))
        return chosen

    late_ids = set(pick(args.late_rate))
    for i, (send_at, event) in enumerate(valid_events):
        delay = rng.uniform(15, 90) if i in late_ids else 0.0  # event_ts stays the original
        plan.append((send_at + delay, "valid", json.dumps(event)))
    counts["late"] = len(late_ids)

    for i in pick(args.dup_rate):
        send_at, event = valid_events[i]
        plan.append((send_at + rng.uniform(0.2, 5.0), "duplicate", json.dumps(event)))
        counts["duplicate"] += 1

    corrupt_targets = pick(args.corrupt_rate)
    for n, i in enumerate(corrupt_targets):
        send_at, event = valid_events[i]
        kind = CORRUPTIONS[n % len(CORRUPTIONS)] if args.min_faults else rng.choice(CORRUPTIONS)
        plan.append((send_at + rng.uniform(0.0, 3.0), "corrupted", json.dumps(corrupt(event, kind, n, rng))))
        fault_by_kind[kind] += 1
    counts["corrupted"] = len(corrupt_targets)

    for i in pick(args.malformed_rate):
        send_at, event = valid_events[i]
        text = json.dumps({**event, "event_id": f"{event['event_id']}-malformed"})
        plan.append((send_at + rng.uniform(0.0, 3.0), "malformed", text[: len(text) // 2] + ",,"))
        counts["malformed"] += 1

    plan.sort(key=lambda item: item[0])

    # ---- outputs
    out_dir = data_dir / "export" / "simulator" / run_id
    out_dir.mkdir(parents=True, exist_ok=True)
    with (out_dir / "truth.csv").open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(truth_rows[0]))
        writer.writeheader()
        writer.writerows(truth_rows)
    manifest = {
        "run_id": run_id, "seed": args.seed, "election_year": args.year,
        "source_file": source.name, "states": sorted(states) or "ALL",
        "counties": len(counties), "skipped_source_rows": dict(skipped),
        "duration_minutes": args.duration_minutes, "compression": round(compression, 2),
        "reliable_share": args.reliable_share,
        "events": dict(counts), "corruptions_by_kind": dict(fault_by_kind),
        # What chunk 4/5 tests expect to find downstream:
        "expected_in_main_topic": counts["valid"] + counts["duplicate"] + counts["corrupted"],
        "expected_in_dlq_topic": counts["malformed"],
        "expected_distinct_valid_event_ids": counts["valid"],
        "started_at_utc": iso(run_start), "dry_run": args.dry_run, "is_simulated": True,
    }
    (out_dir / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({k: manifest[k] for k in ("run_id", "counties", "events", "corruptions_by_kind",
                                               "expected_in_main_topic", "expected_in_dlq_topic")}, indent=2))

    # ---- replay
    if not args.dry_run:
        wait_for_endpoint(args.url)
    t0 = time.monotonic()
    sent = 0
    with (out_dir / "events.jsonl").open("w", encoding="utf-8") as log:
        for send_at, kind, body in plan:
            if not args.dry_run:
                delay = send_at - (time.monotonic() - t0)
                if delay > 0:
                    time.sleep(delay)
                post(args.url, body)
            log.write(json.dumps({"send_at_s": round(send_at, 3), "kind": kind, "body": body}) + "\n")
            sent += 1
            if sent % 500 == 0:
                print(f"{sent:,}/{len(plan):,} sent ({kind}), elapsed {time.monotonic() - t0:,.0f}s", flush=True)

    manifest["finished_at_utc"] = iso(dt.datetime.now(dt.timezone.utc))
    manifest["http_posts"] = 0 if args.dry_run else sent
    (out_dir / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    print(f"Done: {sent:,} bodies {'written' if args.dry_run else 'sent'}. Files in {out_dir}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
