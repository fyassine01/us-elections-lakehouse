"""Download the MEDSL county presidential returns from Harvard Dataverse.

Dataset: MIT Election Data and Science Lab, "County Presidential Election
Returns 2000-2024", doi:10.7910/DVN/VOQCHQ (CC0 public domain).

The script asks the Dataverse API for the file list of ONE PINNED dataset
version, picks the county presidential CSV, downloads it in its ORIGINAL
format (otherwise Dataverse serves its own tab-separated ".tab" conversion),
verifies the MD5 published by Dataverse (mismatch = nothing saved, exit 1),
and records provenance in data/raw/_manifest.json.

Guestbook: since 2026 MEDSL requires a guestbook form (name, e-mail) before
any download, so the API answers HTTP 400. The script then prints how to
download the file once in a browser. When you rerun it, it verifies the
file's MD5 against Dataverse and registers it, so the provenance stays
just as strong as with an API download.

Why pin a version: ":latest-published" moved from 18.0 to 20.0 between
January and February 2026 alone. A pinned version means you and your
teammates profile and model exactly the same bytes.
  - 20.0 (default): countypres_2000-2024.csv. Bronze keeps every year,
    Silver keeps ELECTION_YEARS (2000-2020) from spark/lakehouse/reference.py.
  - 13.0: the last release that stops at 2020 (countypres_2000-2020.csv).

The raw file is never modified: renaming columns or filtering years happens
in Spark (Bronze -> Silver, chunk 5), so we can always prove what we received.

Usage (standard library only; normally run through scripts/lake.sh):
    python /scripts/download_medsl.py               # pinned version 20.0
    python /scripts/download_medsl.py --version 13.0
    python /scripts/download_medsl.py --list        # only show versions/files
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
import urllib.error
import urllib.parse
import urllib.request

import provenance

DATAVERSE = "https://dataverse.harvard.edu"
DOI = "doi:10.7910/DVN/VOQCHQ"
DEFAULT_VERSION = "20.0"
FILE_PATTERN = re.compile(r"^countypres_2000-20\d\d\.(csv|tab)$", re.IGNORECASE)
TARGET_DIR = provenance.RAW_DIR / "medsl"


def http_get(url: str, timeout: int = 120) -> bytes:
    request = urllib.request.Request(url, headers={"User-Agent": provenance.USER_AGENT})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return response.read()


def api_json(path: str) -> dict:
    query = urllib.parse.urlencode({"persistentId": DOI})
    payload = json.loads(http_get(f"{DATAVERSE}/api/datasets/:persistentId/{path}?{query}"))
    if payload.get("status") != "OK":
        raise RuntimeError(f"Dataverse answered: {payload}")
    return payload["data"]


def dataset_files(version: str) -> tuple[str, list[dict]]:
    data = api_json(f"versions/{version}")
    return f"{data['versionNumber']}.{data['versionMinorNumber']}", data["files"]


def pick_file(files: list[dict]) -> dict:
    for item in files:
        datafile = item["dataFile"]
        names = {datafile.get("filename", ""), datafile.get("originalFileName", "")}
        if any(FILE_PATTERN.match(n) for n in names if n):
            return datafile
    listing = "\n  ".join(f["dataFile"].get("filename", "?") for f in files)
    raise RuntimeError(f"No countypres_2000-20xx file found. Files in the dataset:\n  {listing}")


def md5_of(path) -> str:
    digest = hashlib.md5()  # noqa: S324 - integrity check, not security
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def guestbook_help(page: str, name: str) -> str:
    return f"""
Dataverse requires a guestbook form (name, e-mail, institution) before this
file can be downloaded, so the API alone cannot fetch it. Do it once by hand:

  1. Open  {page}
  2. Files tab -> {name} -> Access File -> "Original File Format" (.csv,
     NOT "Tab-Delimited"). Fill in the guestbook and download.
  3. Move the file to  data/raw/medsl/{name}
     (keep the exact name; do not open it in Excel and save it).
  4. Rerun:  bash scripts/lake.sh data-medsl
     The script then checks the file's MD5 against Dataverse and records it
     in data/raw/_manifest.json.
"""


def list_versions() -> None:
    print("Published versions (newest first):")
    for v in api_json("versions"):
        names = [f["dataFile"].get("originalFileName") or f["dataFile"]["filename"]
                 for f in v.get("files", [])]
        county = next((n for n in names if FILE_PATTERN.match(n)), "-")
        print(f"  {v['versionNumber']}.{v['versionMinorNumber']:<4} "
              f"{v.get('releaseTime', '')[:10]}  {county}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--version", default=DEFAULT_VERSION,
                        help=f"Dataverse dataset version (default {DEFAULT_VERSION}; "
                             "':latest-published' is NOT reproducible)")
    parser.add_argument("--list", action="store_true", help="list versions and files, download nothing")
    parser.add_argument("--force", action="store_true", help="download even if the file exists")
    args = parser.parse_args()

    if args.list:
        list_versions()
    version, files = dataset_files(args.version)
    print(f"Dataset {DOI}, version {version}: {len(files)} file(s)")
    if args.list:
        for item in files:
            d = item["dataFile"]
            print(f"  id={d['id']:<10} {d.get('originalFileName') or d['filename']}"
                  f"  ({d.get('originalFileSize') or d.get('filesize', '?')} bytes)")
        return 0

    datafile = pick_file(files)
    name = datafile.get("originalFileName") or datafile["filename"]
    target = TARGET_DIR / name
    expected_md5 = (datafile.get("checksum") or {}).get("value") or datafile.get("md5")
    url = f"{DATAVERSE}/api/access/datafile/{datafile['id']}?format=original"
    page = f"{DATAVERSE}/dataset.xhtml?persistentId={DOI}&version={version}"
    meta = dict(doi=DOI, dataset_version=version, dataverse_file_id=datafile["id"],
                license="CC0 1.0")

    if target.exists() and not args.force:
        entry = provenance.load_manifest().get(provenance.manifest_key(target))
        if entry and entry.get("sha256") == provenance.sha256_of(target):
            print(f"{target} already registered and unchanged (use --force to download again).")
            return 0
        # A file placed by hand (browser download): verify it, then register it.
        actual_md5 = md5_of(target)
        if expected_md5 and actual_md5 != expected_md5:
            print(f"ERROR: {target.name} does not match version {version} on Dataverse "
                  f"(md5 {actual_md5} != {expected_md5}). Wrong version, the .tab export "
                  "instead of the original CSV, or a damaged download.", file=sys.stderr)
            return 1
        entry = provenance.record(target, source="MEDSL county presidential returns", url=page,
                                  acquisition="manual browser download (Dataverse guestbook)",
                                  md5=actual_md5, md5_verified=bool(expected_md5), **meta)
        print(f"Registered {target} ({entry['size_bytes']:,} bytes): md5 matches Dataverse "
              f"version {version}.")
        return 0

    print(f"Downloading {name} (file id {datafile['id']}) ...")
    try:
        content = http_get(url, timeout=600)
    except urllib.error.HTTPError as exc:
        message = exc.read().decode("utf-8", "replace")
        if exc.code in (400, 403) and "guestbook" in message.lower():
            print(guestbook_help(page, name), file=sys.stderr)
            return 3
        raise

    # Dataverse publishes the MD5 of the original upload: it must match.
    actual_md5 = hashlib.md5(content).hexdigest()  # noqa: S324 - integrity check, not security
    if expected_md5 and expected_md5 != actual_md5:
        print(f"ERROR: MD5 differs from Dataverse ({expected_md5} != {actual_md5}). "
              "Nothing saved; retry (proxy or interrupted download?).", file=sys.stderr)
        return 1

    provenance.atomic_write(target, content)
    entry = provenance.record(target, source="MEDSL county presidential returns", url=url,
                              acquisition="Dataverse API", md5=actual_md5,
                              md5_verified=bool(expected_md5), **meta)
    print(f"Saved {target} ({entry['size_bytes']:,} bytes, md5 verified, "
          f"sha256 {entry['sha256'][:12]}...)")
    if not name.lower().startswith("countypres_2000-2020"):
        print("NOTE: this release covers more years than 2000-2020. Bronze keeps every row; "
              "Silver keeps ELECTION_YEARS from spark/lakehouse/reference.py.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
