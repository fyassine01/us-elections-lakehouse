"""Extract county-level socio-economic indicators from the Census ACS 5-year API.

One request per vintage, all US counties at once:
  https://api.census.gov/data/<year>/acs/acs5?get=NAME,<vars>&for=county:*&in=state:*

The response (a JSON array of arrays, first row = header) is saved UNCHANGED
to data/raw/census/acs5_<year>_county.json. Cleaning (annotation codes,
rates, FIPS) happens in Spark Silver (chunk 5), never here.

API KEY REQUIRED. Since 2026 the Census API redirects every request without
a key to .../missing_key.html. A key is free and arrives by e-mail in a
minute: https://api.census.gov/data/key_signup.html
Put it in .env as CENSUS_API_KEY=... (never commit it). The key is never
printed, logged or written to the manifest.

Role in the architecture: NiFi is the official ingestion tool for this API
(chunk 3, InvokeHTTP). This script exists to (1) profile the API before you
build the NiFi flow, (2) give a reproducible fallback if NiFi is not ready.
Both produce the same raw file format.

Usage (standard library only; normally run through scripts/lake.sh):
    python /scripts/fetch_census.py                 # vintages 2012 2016 2020
    python /scripts/fetch_census.py --years 2020
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

import provenance

API = "https://api.census.gov/data/{year}/acs/acs5"
TARGET_DIR = provenance.RAW_DIR / "census"
KEY_SIGNUP = "https://api.census.gov/data/key_signup.html"

# Variable -> meaning (documented in docs/data_dictionary.md)
VARIABLES = {
    "B01003_001E": "total population",
    "B19013_001E": "median household income (inflation-adjusted dollars of the vintage)",
    "B15003_001E": "population 25 years and over (education universe)",
    "B15003_022E": "bachelor's degree",
    "B15003_023E": "master's degree",
    "B15003_024E": "professional school degree",
    "B15003_025E": "doctorate degree",
}

# Why 2012 / 2016 / 2020:
#  - table B15003 exists in the ACS 5-year from the 2012 vintage onwards;
#  - one vintage per election year from 2012 keeps features "known before
#    the election" (no leakage for the ML model of chunk 8);
#  - 2020 is the last vintage with the 8 historical Connecticut counties:
#    from 2022 the Census uses Connecticut planning regions (09110...09190),
#    which would no longer join with MEDSL county FIPS.
DEFAULT_YEARS = (2012, 2016, 2020)
# 50 states + DC + Puerto Rico: about 3,220 counties. Far fewer = broken answer.
MIN_COUNTIES, MAX_COUNTIES = 3100, 3300


class CensusKeyError(RuntimeError):
    pass


def public_url(year: int) -> str:
    """The request URL WITHOUT the key: the only form ever logged or stored."""
    return f"{API.format(year=year)}?get=NAME,{','.join(VARIABLES)}&for=county:*&in=state:*"


def fetch(year: int, key: str | None) -> list[list[str]]:
    params = {"get": "NAME," + ",".join(VARIABLES), "for": "county:*", "in": "state:*"}
    if key:
        params["key"] = key
    url = API.format(year=year) + "?" + urllib.parse.urlencode(params, safe=":*,")
    request = urllib.request.Request(url, headers={"User-Agent": provenance.USER_AGENT})
    for attempt in range(1, 5):
        try:
            with urllib.request.urlopen(request, timeout=120) as response:
                final_url = response.geturl()
                body = response.read().decode("utf-8")
            break
        except urllib.error.HTTPError as exc:
            if exc.code in (429, 500, 502, 503) and attempt < 4:
                print(f"   HTTP {exc.code} for {year}, retry {attempt}/3 in {5 * attempt}s")
                time.sleep(5 * attempt)
                continue
            # Do not chain the exception: its message would contain the key.
            raise RuntimeError(f"Census API HTTP {exc.code} for vintage {year}") from None
        except urllib.error.URLError as exc:
            raise RuntimeError(f"Census API unreachable for vintage {year}: {exc.reason}") from None

    # A missing or invalid key is answered by a redirect to an HTML page (status 200).
    if "missing_key" in final_url:
        raise CensusKeyError(
            f"The Census API now requires a key. Get one for free at {KEY_SIGNUP}, "
            "then add CENSUS_API_KEY=<your key> to .env and rerun.")
    if "invalid_key" in final_url or not body.lstrip().startswith("["):
        raise CensusKeyError(
            "The Census API refused the key (invalid or not yet activated: click the "
            "activation link in the e-mail). Check CENSUS_API_KEY in .env.")

    rows = json.loads(body)
    header = rows[0]
    missing = [v for v in [*VARIABLES, "state", "county"] if v not in header]
    if missing:
        raise RuntimeError(f"Columns missing in the {year} response: {missing}")
    if not MIN_COUNTIES <= len(rows) - 1 <= MAX_COUNTIES:
        raise RuntimeError(f"Vintage {year}: {len(rows) - 1} counties, expected "
                           f"{MIN_COUNTIES}-{MAX_COUNTIES}. Not saved.")
    return rows


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--years", type=int, nargs="+", default=list(DEFAULT_YEARS))
    parser.add_argument("--force", action="store_true",
                        help="download again even if the file is registered and unchanged")
    args = parser.parse_args()

    # Idempotent: a registered, unchanged file is never silently replaced
    # (the Census can revise published numbers; a new download must be a choice).
    todo = []
    for year in args.years:
        target = TARGET_DIR / f"acs5_{year}_county.json"
        entry = provenance.load_manifest().get(provenance.manifest_key(target))
        if (not args.force and target.exists() and entry
                and entry.get("sha256") == provenance.sha256_of(target)):
            print(f"ACS5 {year}: already registered and unchanged (use --force to download again).")
        else:
            todo.append(year)
    if not todo:
        return 0
    args.years = todo

    key = (os.getenv("CENSUS_API_KEY") or "").strip() or None
    if not key:
        print(f"ERROR: CENSUS_API_KEY is empty in .env. The Census API requires a key "
              f"(free): {KEY_SIGNUP}", file=sys.stderr)
        return 2
    for year in args.years:
        try:
            rows = fetch(year, key)
        except CensusKeyError as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 2
        target = TARGET_DIR / f"acs5_{year}_county.json"
        provenance.atomic_write(target, json.dumps(rows).encode("utf-8"))
        provenance.record(target, source="US Census Bureau ACS 5-year", url=public_url(year),
                          vintage=year, rows=len(rows) - 1, variables=VARIABLES,
                          license="Public domain (US federal government work)")
        print(f"ACS5 {year}: {len(rows) - 1:,} counties -> {target}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
