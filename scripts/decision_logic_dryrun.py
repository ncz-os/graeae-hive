#!/usr/bin/env python3
"""Dry-run classification of the open control-plane questions (hive/cp/decision_logic.py).

Read-only: it reads saved copies of ``GET /v1/cp/questions``, ``GET /v1/jobs``
(plus by-id reads of the question jobs, with the ids the bus answered 404 for),
``GET /v1/work-items`` and ``GET /v1/cp/loops`` and prints how the decision
logic would settle each question: closed by a rule, requeued by a rule, sent to
the LLM judge, escalated, or skipped (lane B, an escalation inside its deadline).
No model is called and nothing is written.

    python3 scripts/decision_logic_dryrun.py --questions q.json --jobs jobs.json \
        --work-items wi.json --loops loops.json [--limit 100] [--now 1794080000]
"""

from __future__ import annotations

import argparse
import collections
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from hive.cp import decision_logic as dl  # noqa: E402


def _load(path: str | None) -> dict:
    return json.loads(Path(path).read_text()) if path else {}


def read_ancestry(path: str | None, jobs: dict) -> tuple[dict, dict]:
    """``merged`` (job -> proof, never the job's own branch) and ``tips`` from the forge's git answers."""
    if not path:
        return {}, {}
    by_id = {j.get("id"): j for j in jobs.get("jobs") or []}
    merged, tips = {}, {}
    for line in Path(path).read_text().splitlines():
        parts = line.split("\t")
        if len(parts) < 2 or parts[0] not in by_id:
            continue
        job = by_id[parts[0]]
        targets = [p.split(":", 1)[1] for p in parts[1].split() if p.startswith("merged:")]
        targets = [t for t in targets if t != job.get("head_branch")]
        if targets:
            merged[parts[0]] = {"merged_into": targets[0], "proof": "git merge-base --is-ancestor"}
        tip = next((p.split("=", 1)[1] for p in parts[2:] if p.startswith("tip=")), "")
        if tip and job.get("head_branch"):
            tips[(job.get("repo") or "", job["head_branch"])] = tip
    return merged, tips


def classify(
    questions: list,
    jobs: dict,
    work_items: dict,
    loops: dict,
    *,
    now: float,
    env: dict | None = None,
    ancestry: tuple = ({}, {}),
) -> dict:
    listing = questions.get("questions") if isinstance(questions, dict) else questions
    qs = dl.questions_from_listing(listing or [])
    facts = dl.build_facts(
        jobs.get("jobs") or [],
        [],
        gone=jobs.get("gone") or [],
        work_items=work_items.get("items") or [],
        loop_modes={row["loop"]: row["mode"] for row in loops.get("loops") or []},
        merged=ancestry[0],
        tips=ancestry[1],
    )
    cfg = dl.config(env or {})
    by_outcome: collections.Counter = collections.Counter()
    by_rule: collections.Counter = collections.Counter()
    by_class: dict[str, collections.Counter] = collections.defaultdict(collections.Counter)
    rows = []
    for q in qs:
        verdict = dl.deterministic(q, facts, now=now, cfg=cfg)
        if verdict is None:
            outcome, rule = "llm_judge", "llm_judge"
        else:
            outcome = {
                "close": "close",
                "requeue": "requeue",
                "escalate": "escalate",
                "abandon": "abandon",
                "skip": "skip",
            }.get(verdict.decision, verdict.decision)
            rule = verdict.rule
        by_outcome[outcome] += 1
        by_rule[rule] += 1
        by_class[f"{q.loop}/{q.rule}"][rule] += 1
        rows.append({"job_id": q.job_id, "owner": q.loop, "class": q.rule, "outcome": outcome, "rule": rule})
    return {
        "questions": len(qs),
        "by_outcome": dict(by_outcome.most_common()),
        "by_rule": dict(by_rule.most_common()),
        "by_class": {k: dict(v.most_common()) for k, v in sorted(by_class.items())},
        "rows": rows,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--questions", required=True)
    parser.add_argument("--jobs", required=True)
    parser.add_argument("--work-items")
    parser.add_argument("--loops")
    parser.add_argument(
        "--limit", type=int, default=0, help="only the N oldest questions (the endpoint default is 100)"
    )
    parser.add_argument("--now", type=float, default=0.0)
    parser.add_argument(
        "--ancestry", help="TSV: job, merged:<target>... | unmerged, tip=<sha>, head=<sha> (git on the forge)"
    )
    parser.add_argument("--rows", action="store_true", help="print one line per question")
    args = parser.parse_args(argv)
    questions = _load(args.questions)
    listing = sorted(questions.get("questions") or [], key=lambda q: q.get("created_at") or 0)
    if args.limit:
        listing = listing[: args.limit]
    jobs = _load(args.jobs)
    out = classify(
        listing,
        jobs,
        _load(args.work_items),
        _load(args.loops),
        now=args.now or time.time(),
        ancestry=read_ancestry(args.ancestry, jobs),
    )
    if not args.rows:
        out.pop("rows")
    print(json.dumps(out, indent=2, sort_keys=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
