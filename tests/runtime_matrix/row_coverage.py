#!/usr/bin/env python3
"""Row-coverage gate for the runtime matrix.

Every runtime row in crates/lambda/runtime_manifest.json must produce an
integration verdict (exact | labeled-nearest) in matrix-result.jsonl from
the test run. A row that never ran (or records an unexpected verdict) means
an integration gap — exit 1.
"""

from __future__ import annotations

import collections
import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[2]
MANIFEST = ROOT / "crates/lambda/runtime_manifest.json"
RESULTS = pathlib.Path(__file__).resolve().parent / "matrix-result.jsonl"

VALID = {"exact", "labeled-nearest"}


def main() -> int:
    rows = json.loads(MANIFEST.read_text())["runtimes"]
    expected = {r["name"] for r in rows}

    latest: dict[str, str] = {}
    if RESULTS.exists():
        for line in RESULTS.read_text().splitlines():
            if not line.strip():
                continue
            entry = json.loads(line)
            # count every run, last one wins
            latest[entry["runtime"]] = entry["verdict"]

    missing = sorted(expected - set(latest))
    unexpected = [
        {
            "runtime": k,
            "verdicts": [v],
        }
        for k, v in latest.items()
        if k not in expected
    ]

    bad_verdict = sorted(k for k, v in latest.items() if v not in VALID and k in expected)

    if missing or bad_verdict or unexpected:
        print(
            f"row-coverage FAIL: missing={missing} bad_verdict={bad_verdict} "
            f"unexpected_rows={unexpected}"
        )
        return 1

    counts = collections.Counter(latest.values())
    print(f"row-coverage OK: {len(expected)}/{len(expected)} runtimes are covered ({dict(counts)})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
