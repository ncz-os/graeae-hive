#!/usr/bin/env python3
"""Read-only inventory of closed failures and their blocked parents (2026-11-08).

    python3 tools/failure_inventory.py --base http://pythia:5005 --limit 500

Prints one line per failure class with counts, whether the parent is still
unresolved, and a JSON dump with every row. It never writes.
"""

from __future__ import annotations

import argparse
import json
import os
import urllib.request
from collections import Counter
from typing import Any

from hive.cp import failure_classes as fc

TERMINAL = ("cancelled", "failed", "failed_completion", "dead-letter")


def get(base: str, path: str) -> Any:
    with urllib.request.urlopen(base.rstrip("/") + path, timeout=30) as resp:  # noqa: S310 - operator URL
        return json.load(resp)


def jobs(base: str, status: str, limit: int) -> list[dict[str, Any]]:
    body = get(base, f"/v1/jobs?status={status}&limit={limit}")
    return list(body.get("jobs") or body.get("rows") or [])


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--base", default=os.environ.get("HIVE_BUS_URL") or os.environ.get("HIVE_URL") or "http://127.0.0.1:5005"
    )
    ap.add_argument("--limit", type=int, default=500)
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args()

    rows: list[dict[str, Any]] = []
    for status in TERMINAL:
        rows.extend(jobs(args.base, status, args.limit))
    parents: dict[str, dict[str, Any]] = {}
    counts: Counter[str] = Counter()
    blocked: Counter[str] = Counter()
    out = []
    for row in rows:
        failure = fc.failure_of(row)
        counts[failure.cls] += 1
        parent = None
        if failure.parent_job_id:
            parent = parents.get(failure.parent_job_id)
            if parent is None:
                try:
                    parent = get(args.base, f"/v1/jobs/{failure.parent_job_id}")
                except Exception:  # noqa: BLE001 - a missing parent is evidence too
                    parent = {}
                parents[failure.parent_job_id] = parent
        unresolved = str((parent or {}).get("status") or "") not in ("done", "dead-letter", "cancelled")
        if unresolved:
            blocked[failure.cls] += 1
        out.append(
            {
                **failure.__dict__,
                "parent_status": (parent or {}).get("status"),
                "parent_unresolved": unresolved,
                "remedy": fc.remedy(failure, parent_unresolved=unresolved).action,
            }
        )
    if args.json:
        print(
            json.dumps(
                {"counts": counts, "blocked_parents": blocked, "rows": out}, indent=2, sort_keys=True, default=str
            )
        )
    else:
        print(f"scanned {len(rows)} terminal rows")
        for cls in fc.FAILURE_CLASSES:
            print(f"{cls:28} {counts.get(cls, 0):5}  parents unresolved: {blocked.get(cls, 0)}")
        print(f"unresolved parents are blocked by: {sum(blocked.values())} rows")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
