"""Download the Maven jars listed in jars.txt and verify their SHA-1.

Usage: python download_jars.py jars.txt <destination_dir>
Pure standard library (no curl needed in the image). Fails the Docker build
on any network error or checksum mismatch, so a broken jar never ships.
"""
import hashlib
import pathlib
import sys
import time
import urllib.request

REPO = "https://repo1.maven.org/maven2"


def fetch(url: str, attempts: int = 5) -> bytes:
    for attempt in range(1, attempts + 1):
        try:
            with urllib.request.urlopen(url, timeout=120) as resp:
                return resp.read()
        except Exception as exc:  # noqa: BLE001 - retry any network error
            if attempt == attempts:
                raise
            wait = 3 * attempt
            print(f"   retry {attempt}/{attempts} in {wait}s ({exc})")
            time.sleep(wait)
    raise RuntimeError("unreachable")


def main(list_file: str, dest: str) -> None:
    dest_dir = pathlib.Path(dest)
    if not dest_dir.is_dir():
        sys.exit(f"Destination {dest_dir} does not exist (is pyspark installed?)")
    for line in pathlib.Path(list_file).read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        group, artifact, version = line.split(":")
        name = f"{artifact}-{version}.jar"
        url = f"{REPO}/{group.replace('.', '/')}/{artifact}/{version}/{name}"
        print(f"-> {name}")
        data = fetch(url)
        expected = fetch(url + ".sha1").decode().split()[0].strip()
        actual = hashlib.sha1(data).hexdigest()  # noqa: S324 - Maven publishes SHA-1
        if actual != expected:
            sys.exit(f"Checksum mismatch for {name}: expected {expected}, got {actual}")
        (dest_dir / name).write_bytes(data)
    print("All jars downloaded and verified.")


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
