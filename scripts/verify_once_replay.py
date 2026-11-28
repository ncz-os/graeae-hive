#!/usr/bin/env python3
"""Replay a bus job snapshot through the verify-once ledger and count the verifies it would have avoided.

Usage::

    python3 scripts/verify_once_replay.py jobs.json            # a saved GET /v1/jobs?limit=2000 body
    python3 scripts/verify_once_replay.py --bus http://<bus>:5005 [--limit 2000] [--json]

Every control-plane verify child (``verify:`` kind with the ``[verify]`` marker) is taken in submission order.
A child is AVOIDED when, at the moment it was submitted, the ledger built from the children kept so far
already held, for the same key:

* ``measured``  -- a finished measurement of (repo, head, target tip) within the reuse window;
* ``open``      -- a child of that head still running;
* ``final``     -- a non-infrastructure failure of that head (retrying cannot change it);

and otherwise it is KEPT (and enters the ledger). Infrastructure failures stay retryable, so they never avoid
anything. The key's target tip is the base sha the child measured. ``by_head`` repeats the count with the
old per-head key (no target), for comparison.

It also reports what the inline brief review did to verify timings: ``ended_at`` versus the measured
``result.verified_at``.
"""

from __future__ import annotations

import argparse
import json
import sys
import urllib.request
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from hive.cp import verify_ledger  # noqa: E402


def _jobs(payload: Any) -> list[dict[str, Any]]:
    if isinstance(payload, Mapping):
        payload = payload.get("jobs") or payload.get("items") or []
    return [dict(row) for row in payload or [] if isinstance(row, Mapping)]


def _entry(row: Mapping[str, Any], *, as_of: float) -> verify_ledger.Entry | None:
    """The child as the ledger would hold it at ``as_of`` (open until it finished)."""
    fields = verify_ledger._observe(row)
    if fields is None:
        return None
    submitted = float(fields.get("submitted_at") or 0.0)
    finished = float(fields.get("finished_at") or 0.0)
    status = fields["status"]
    if submitted > as_of:
        return None
    if status != "open" and finished and finished > as_of:
        status = "open"
    return verify_ledger.Entry(
        child_id=str(row.get("id")),
        repo=fields["repo"],
        head_sha=fields["head_sha"],
        target_sha=fields["target_sha"] if status != "open" else "",
        policy=verify_ledger.DEFAULT_POLICY,
        status=status,
        infra=bool(fields["infra"]),
        failure_reason=str(fields.get("failure_reason") or ""),
        host=str(fields.get("host") or ""),
        submitted_at=submitted,
        finished_at=finished if status != "open" else 0.0,
    )


def _why_avoided(ledger: verify_ledger.Ledger, row: Mapping[str, Any], *, keyed_by_target: bool) -> str:
    fields = verify_ledger._observe(row) or {}
    repo, head = fields.get("repo", ""), fields.get("head_sha", "")
    target = fields.get("target_sha", "") if keyed_by_target else ""
    if keyed_by_target and not target:
        target = ""  # a child that never measured a base: any measurement of its head answers it
    if ledger.measured(repo, head, target) is not None:
        return "measured"
    if ledger.open(repo, head) is not None:
        return "open"
    if any(not e.infra for e in ledger.failures(repo, head, target)):
        return "final"
    return ""


def _quantile(values: list[float], q: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    return round(ordered[int(q * (len(ordered) - 1))], 1)


def replay(jobs: Iterable[Mapping[str, Any]], *, keyed_by_target: bool = True) -> dict[str, Any]:
    children = sorted(
        (row for row in jobs if verify_ledger.is_verify_child(row)),
        key=lambda r: float(r.get("started_at") or r.get("created_at") or 0.0),
    )
    kept: list[Mapping[str, Any]] = []
    reasons: Counter[str] = Counter()
    per_head: defaultdict[tuple[str, str], int] = defaultdict(int)
    for row in children:
        at = float(row.get("started_at") or row.get("created_at") or 0.0)
        entries = [e for e in (_entry(k, as_of=at) for k in kept) if e is not None]
        ledger = verify_ledger.Ledger(entries=entries, now=at, policy=verify_ledger.DEFAULT_POLICY)
        why = _why_avoided(ledger, row, keyed_by_target=keyed_by_target)
        fields = verify_ledger._observe(row) or {}
        per_head[(fields.get("repo", ""), fields.get("head_sha", "")[:12])] += 1
        if why:
            reasons[why] += 1
        else:
            kept.append(row)
    total = len(children)
    avoided = sum(reasons.values())
    return {
        "verify_children": total,
        "heads": len(per_head),
        "max_per_head": max(per_head.values(), default=0),
        "kept": len(kept),
        "avoided": avoided,
        "avoided_share": round(avoided / total, 4) if total else 0.0,
        "avoided_by": dict(reasons),
    }


def inline_review_timing(jobs: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    """How the brief review moved ``ended_at`` on verify rows (minutes)."""
    out: dict[str, Any] = {}
    done = [r for r in jobs if verify_ledger.is_verify_child(r) and r.get("status") == "done"]
    for label, rows in (
        ("with_brief_review", [r for r in done if verify_ledger._result(r).get("hive_reviews")]),
        ("without", [r for r in done if not verify_ledger._result(r).get("hive_reviews")]),
    ):
        ended, measured, lag = [], [], []
        for r in rows:
            start = float(r.get("started_at") or 0.0)
            end = float(r.get("ended_at") or 0.0)
            verified = float(verify_ledger._result(r).get("verified_at") or 0.0)
            if start and end:
                ended.append((end - start) / 60)
            if start and verified:
                measured.append((verified - start) / 60)
            if end and verified:
                lag.append((end - verified) / 60)
        out[label] = {
            "rows": len(rows),
            "ended_minus_started_p50_p90": [_quantile(ended, 0.5), _quantile(ended, 0.9)],
            "verified_minus_started_p50_p90": [_quantile(measured, 0.5), _quantile(measured, 0.9)],
            "ended_after_verified_p50_p90": [_quantile(lag, 0.5), _quantile(lag, 0.9)],
        }
    return out


def report(jobs: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "by_key": replay(jobs, keyed_by_target=True),
        "by_head": replay(jobs, keyed_by_target=False),
        "inline_review": inline_review_timing(jobs),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("snapshot", nargs="?", help="a saved GET /v1/jobs body (JSON)")
    parser.add_argument("--bus", help="read GET <bus>/v1/jobs?limit=N instead of a file")
    parser.add_argument("--limit", type=int, default=2000)
    parser.add_argument("--json", action="store_true", help="print the report as JSON")
    args = parser.parse_args(argv)
    if args.bus:
        with urllib.request.urlopen(f"{args.bus.rstrip('/')}/v1/jobs?limit={args.limit}", timeout=60) as resp:
            payload = json.loads(resp.read())
    elif args.snapshot:
        payload = json.loads(Path(args.snapshot).read_text(encoding="utf-8"))
    else:
        parser.error("give a snapshot file or --bus")
    out = report(_jobs(payload))
    if args.json:
        print(json.dumps(out, indent=2, sort_keys=True))
        return 0
    key, head = out["by_key"], out["by_head"]
    print(f"verify children: {key['verify_children']} over {key['heads']} heads (max {key['max_per_head']} per head)")
    print(
        f"verify-once by (repo, head, target): kept {key['kept']}, avoided {key['avoided']} "
        f"({key['avoided_share']:.1%}) {key['avoided_by']}"
    )
    print(
        f"old per-head key for comparison: kept {head['kept']}, avoided {head['avoided']} "
        f"({head['avoided_share']:.1%}) {head['avoided_by']}"
    )
    for label, timing in out["inline_review"].items():
        print(f"{label}: {timing}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
