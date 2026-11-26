"""T16 smoke test against the REAL warehouse: render every page headless and list
what a visitor would see (metrics, tables, charts). Run inside the dashboard container:

    docker compose exec dashboard python -m tests.smoke [--require-data]

--require-data fails unless the live page shows a published run with states and votes,
and the history page shows results: the business indicators are visible (T16).
"""
import argparse
import pathlib
import sys

from streamlit.testing.v1 import AppTest

VIEWS = pathlib.Path(__file__).resolve().parent.parent / "views"
PAGES = ["live.py", "swing.py", "history.py", "quality.py"]


def render(page: str) -> AppTest:
    return AppTest.from_file(str(VIEWS / page), default_timeout=120).run()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--require-data", action="store_true")
    args = parser.parse_args()

    failures: list[str] = []
    seen: dict[str, AppTest] = {}
    for page in PAGES:
        at = render(page)
        seen[page] = at
        print(f"\n=== {page}")
        for e in at.exception:
            failures.append(f"{page}: exception {e.value}")
        for m in at.metric:
            print(f"  metric  {m.label:34s} {m.value}")
        print(f"  tables  {len(at.dataframe)}   waiting messages {sum('Waiting for data' in i.value for i in at.info)}")
        for i in at.info:
            if "Waiting for data" in i.value:
                print(f"  info    {i.value.splitlines()[0][:110]}")

    if args.require_data:
        live = {m.label: m.value for m in seen["live.py"].metric}
        states = live.get("States with data", "0 / 0")
        if not live or states.startswith("0 "):
            failures.append(f"live page: no state with data ({states!r})")
        if live.get("Votes counted", "—") in ("—", "0"):
            failures.append("live page: no vote counted")
        if any("Waiting for data" in i.value for i in seen["history.py"].info):
            failures.append("history page: results not published")
        if not any(m.label == "Reporting rate" for m in seen["live.py"].metric):
            failures.append("live page: reporting rate indicator missing")

    print()
    for f in failures:
        print(f"[FAIL] {f}")
    print("T16 dashboard smoke test: " + ("FAILED" if failures else "PASSED"))
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
