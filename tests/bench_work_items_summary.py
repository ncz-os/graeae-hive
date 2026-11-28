"""Micro-benchmark: work-items job scan, full decode vs compact projection (2026-11-09).

NOT a pass/fail gate. It prints the numbers and always exits 0 -- except when
the two paths disagree on the built items, which is printed as a failure so a
run is never silently green on broken parity.

It drives the REAL SQLite repository through the REAL ``list_jobs`` scan with
``ROWS`` synthetic rows (default ``JOB_SCAN_MAX`` = 5000) whose ``result``
payloads are ~20 KB each, then times ``hive.cp.work_items.build_work_items``
over the rows each path hands it:

* old path  -- ``include_result=True`` with no projection (the whole ~20 KB
  result decoded per row),
* new path  -- ``include_result=True, result_fields=job_summary.RESULT_SUMMARY_FIELDS``
  (the compact summary, the projection under test).

Reported per path: rows/s for the scan and for the build, and the bytes of
JSON the builder had to parse -- the cost the projection exists to cut.

Run::

    python3 tests/bench_work_items_summary.py
    # or
    python3 -m pytest tests/bench_work_items_summary.py -s -q   # see the print

Env: ``HIVE_BENCH_ROWS`` (default 5000), ``HIVE_BENCH_RESULT_BYTES``
(default 20480), ``HIVE_BENCH_REPS`` (default 3).
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import tempfile
import time

os.environ.setdefault("HIVE_BACKEND", "sqlite")

ROWS = int(os.environ.get("HIVE_BENCH_ROWS", "5000"))
RESULT_BYTES = int(os.environ.get("HIVE_BENCH_RESULT_BYTES", str(20 * 1024)))
REPS = int(os.environ.get("HIVE_BENCH_REPS", "3"))
NOW = 1_794_000_000.0


def _synthetic_jobs(rows: int, result_bytes: int) -> list[dict]:
    """``rows`` job rows whose results are close to ``result_bytes`` each.

    A spread of the producer shapes (build cost, review child with a
    ``reviewer`` object and shas, failed verify with an ``error``/tail) plus a
    filler blob padded to the target size -- the real decode cost driver.
    """
    jobs = []
    for i in range(rows):
        iid = f"01a2{i:04d}-0000-7000-8000-{i:012d}"
        parent = f"01a2{i - 1:04d}-0000-7000-8000-{i - 1:012d}" if i % 4 else None
        if i % 4 in (0, 2):
            kind, branch = "build:zeroclaw", f"hv/branch-{i // 4}"
            is_review = False
        else:
            kind, branch = "review:zoder", f"review/01a2{max(i - 1, 0):04d}"
            is_review = True
        status = "failed" if i % 7 == 0 else "done"
        base = {
            "total_cost": round(0.05 + (i % 100) / 1000.0, 6) if not is_review else None,
            "model": "MiniMax-M3.1-Flash" if not is_review else None,
            "reviewer": (
                {"verdict": "approve" if i % 5 else "request_changes",
                 "model": "muse-spark-1.3-contributor",
                 "display": "Muse Spark 1.3", "family": "muse"}
                if is_review else None
            ),
            "verdict": None,
            "review_model": "muse-spark-1.3-contributor" if is_review else None,
            "remote_verified": bool(i % 2) if is_review else None,
            "remote_sha": ("a" * 40) if is_review else None,
            "head_sha": ("b" * 40) if is_review else None,
            "tail": 'ALL GREEN "total_cost_usd": 0.12 end',
            "error": "suite failed: 3 tests\n" if status == "failed" else None,
            "commits": [{"sha": "c" * 40, "subject": "a commit"} for _ in range(3)],
            "review_evidence": {"reviewers": [{"verdict": "approve", "model": "muse"}]},
        }
        head = json.dumps(base, separators=(",", ":"))
        pad = max(result_bytes - len(head) - 32, 0)
        base["log"] = "L" * pad
        jobs.append(
            {
                "id": iid,
                "parent_job_id": parent,
                "kind": kind,
                "repo": "graeae-hive" if i % 3 else "zoder",
                "head_branch": branch,
                "status": status,
                "description": ("[verify] verification " if i % 9 == 0 else "") + f"job {i}",
                "claimed_by": f"urn:agent:zoder:host{i % 6}:s1",
                "claimed_model": "muse-spark-1.3-contributor",
                "started_at": NOW - 7000 + i,
                "ended_at": NOW - 6900 + i,
                "result": base,
            }
        )
    return jobs


async def _load(repo, jobs) -> None:
    async with repo.connection() as tx:
        for job in jobs:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, parent_job_id, kind, description, status, repo, "
                "head_branch, started_at, ended_at, result, claimed_by, claimed_model) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    job["id"],
                    "urn:agent:x:host:s1",
                    job["parent_job_id"],
                    job["kind"],
                    job["description"],
                    job["status"],
                    job["repo"],
                    job["head_branch"],
                    job["started_at"],
                    job["ended_at"],
                    json.dumps(job["result"]),
                    job["claimed_by"],
                    job["claimed_model"],
                ),
            )
        await tx.commit()


async def _scan(repo, *, summary: bool):
    from hive.cp import job_summary

    filters = {"since": 0.0, "limit": ROWS, "include_result": True}
    if summary:
        filters["result_fields"] = job_summary.RESULT_SUMMARY_FIELDS
    async with repo.connection() as tx:
        return await repo.list_jobs(tx, **filters)


def _decoded_bytes(rows) -> int:
    """The JSON bytes the builder must parse off the rows it was handed."""
    return sum(len(json.dumps(row["result"])) for row in rows if row.get("result") is not None)


async def _bench(repo, *, summary: bool):
    from hive.cp import work_items as wi

    await _scan(repo, summary=summary)  # warm: open a connection, plan the SQL
    scan_times, build_times, items = [], [], []
    for _ in range(REPS):
        t0 = time.perf_counter()
        _total, rows = await _scan(repo, summary=summary)
        scan_times.append(time.perf_counter() - t0)
        t0 = time.perf_counter()
        items = wi.build_work_items(rows, now=NOW)
        build_times.append(time.perf_counter() - t0)
    return {
        "scan_s": min(scan_times),
        "build_s": min(build_times),
        "rows": len(rows),
        "decoded_bytes": _decoded_bytes(rows),
        "items": items,
    }


async def main() -> int:
    from hive.persistence.sqlite import SqliteHiveRepository

    if ROWS < 1:
        print("HIVE_BENCH_ROWS must be >= 1")
        return 0

    print(f"work-items scan micro-benchmark: {ROWS} rows x ~{RESULT_BYTES} B results, best of {REPS}")
    print(f"backend: sqlite (temp dir), python {sys.version.split()[0]}")
    with tempfile.TemporaryDirectory() as tmp:
        repo = SqliteHiveRepository(os.path.join(tmp, "bench.db"))
        await repo.init()
        jobs = _synthetic_jobs(ROWS, RESULT_BYTES)
        t0 = time.perf_counter()
        await _load(repo, jobs)
        print(f"loaded {len(jobs)} rows in {time.perf_counter() - t0:.2f}s "
              f"({len(jobs) * RESULT_BYTES / 1e6:.1f} MB of result payload)")

        full = await _bench(repo, summary=False)
        proj = await _bench(repo, summary=True)
        await repo.close()

    def line(name, r):
        rows_s = r["rows"] / r["scan_s"] if r["scan_s"] else float("inf")
        build_rows_s = r["rows"] / r["build_s"] if r["build_s"] else float("inf")
        return (
            f"{name:<9} scan {r['scan_s'] * 1000:8.1f} ms  ({rows_s:9.0f} rows/s)   "
            f"build {r['build_s'] * 1000:8.1f} ms  ({build_rows_s:9.0f} rows/s)   "
            f"decoded {r['decoded_bytes'] / 1e6:9.2f} MB"
        )

    print()
    print(line("old/full", full))
    print(line("new/proj", proj))
    total_old = full["scan_s"] + full["build_s"]
    total_new = proj["scan_s"] + proj["build_s"]
    speedup = (total_old / total_new) if total_new else float("inf")
    saved = full["decoded_bytes"] - proj["decoded_bytes"]
    print()
    print(f"scan+build: {total_old * 1000:.1f} ms -> {total_new * 1000:.1f} ms  "
          f"({speedup:.2f}x, {saved / 1e6:.1f} MB less JSON decoded)")

    same = json.dumps(full["items"], sort_keys=True) == json.dumps(proj["items"], sort_keys=True)
    print(f"items identical across paths: {same}")
    if not same:
        print("FAIL: the projection changed the built items -- parity broken")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))


# --------------------------------------------------------------------------- #
# pytest entry: prints the numbers, never gates on speed
# --------------------------------------------------------------------------- #


def test_benchmark_prints_and_parity_holds(monkeypatch):
    """Runs the benchmark at a reduced size so the suite stays quick; prints
    rows/s and bytes decoded for both paths. The ONLY assertion is parity --
    the projection must not change the built items (a perf number is not a
    pass/fail gate)."""
    monkeypatch.setattr(sys.modules[__name__], "ROWS", 800)
    monkeypatch.setattr(sys.modules[__name__], "REPS", 1)
    rc = asyncio.run(main())
    assert rc == 0, "the projection changed the built items (parity broken)"
