#!/usr/bin/env python3
"""Replay the waiting-vs-stuck classification against a live bus, read-only (operator 2026-11-07).

Reads ``GET /v1/hive/triage``, ``/v1/cp/lifecycle``, ``/v1/cp/loops``, ``/v1/jobs`` and the per-job
``/v1/cp/decisions?job_id=...`` (nothing is written anywhere), then prints, per work item (repo + branch root):

* BEFORE -- the dashboard's old STUCK count (``tqStuckSummary``: every class outside the review pipeline);
* AFTER  -- :func:`hive.cp.flow_state.classify_flow` per row (waiting | active | stuck | needs_you) with the
  owner loop, next action and due time, and the triage category the row now renders.

The bus does not list every lifecycle row (``/v1/cp/lifecycle`` names the newest 20 per phase), so a triage
row missing there gets its state from its own evidence: the disposition engine's question
("state awaiting_review for N min"), else the newest owner-loop decision, else its bus status. That
inference is printed per row (``state_src``). The deployed endpoint reads the lifecycle table instead.

Usage: ``python3 scripts/flow_replay.py [--bus URL] [--json OUT]``.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
import urllib.request
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from hive.core import triage_view  # noqa: E402
from hive.cp import flow_state  # noqa: E402

PIPELINE = {"new", "re_review", "reviewing", "verifying", "merge_ready"}
_MIN = re.compile(r"state (\w+) for (\d+) min")


def get(bus: str, path: str) -> dict:
    with urllib.request.urlopen(bus.rstrip("/") + path, timeout=120) as resp:  # noqa: S310 - operator's bus URL
        return json.load(resp)


def old_stuck(rows: list[dict]) -> tuple[int, int, int]:
    """The dashboard's pre-flow tqStuckSummary: (stuck, pipeline, need-you) work items keyed (repo, head_branch)."""
    stuck, pipe, human = set(), set(), set()
    for r in rows:
        t = r.get("triage") or {}
        c = t.get("category") or "other"
        if c == "report":
            continue
        k = (r.get("repo"), r.get("head_branch")) if r.get("repo") and r.get("head_branch") else r.get("id")
        (pipe if c in PIPELINE else stuck).add(k)
        if t.get("needs_human") and str(r.get("project") or "") not in ("riskyeats", "etlantis", "calliope"):
            human.add(k)
    return len(stuck), len(pipe - stuck), len(human)


def infer_state(job: dict, decisions: list[dict], listed: dict) -> tuple[dict, str]:
    """A lifecycle-row shape for one bus row: exact when the lifecycle listing names it, else inferred."""
    jid = str(job.get("id"))
    if jid in listed:
        return listed[jid], "lifecycle"
    newest = flow_state.newest_first(decisions)
    latest = flow_state.latest_by_loop(newest)
    disp = latest.get("disposition")
    base = {"job_id": jid, "repo": job.get("repo"), "head_branch": job.get("head_branch"), "kind": job.get("kind")}
    q = str(
        ((disp or {}).get("outcome") or {}).get("source_question")
        or ((disp or {}).get("outcome") or {}).get("question")
        or ""
    )
    m = _MIN.search(q)
    state_in = str(
        ((disp or {}).get("inputs") or {}).get("state")
        or ((disp or {}).get("outcome") or {}).get("evidence", {}).get("state")
        or ""
    )
    by_loop = [d for d in newest if d.get("loop") in ("reviewer", "merge_train", "verifier")]
    owner_dec = by_loop[0] if by_loop else None
    if owner_dec is not None:
        loop = owner_dec["loop"]
        if loop == "reviewer":
            state = "stale_approval" if (owner_dec.get("inputs") or {}).get("stale_approval") else "awaiting_review"
        elif loop == "merge_train":
            state = "merge_ready"
        else:
            # the verifier checks merge-ready and awaiting rows alike: the reviewer / merge train decision decides
            other = [d for d in newest if d.get("loop") in ("reviewer", "merge_train")]
            state = (
                "merge_ready"
                if other and other[0]["loop"] == "merge_train"
                else (
                    "stale_approval"
                    if other and (other[0].get("inputs") or {}).get("stale_approval")
                    else "awaiting_review"
                )
            )
        src = f"decision:{loop}"
    elif state_in:
        state, src = state_in, "disposition"
    else:
        state, src = flow_state.derived_state(job) or "", "status"
    owner = flow_state.OWNER.get(state, "")
    # entered: the disposition question's "for N min" when it names this state, else the owner loop's oldest
    # decision in the window (a lower bound on the age: errs towards stuck, never towards waiting)
    entered = None
    if m and m.group(1) == state:
        entered = float(disp["created_at"]) - int(m.group(2)) * 60.0
    else:
        own = [d for d in newest if d.get("loop") == owner]
        if own:
            entered = min(float(d["created_at"]) for d in own)
    return {**base, "state": state, "owner": owner, "entered_at": entered, "facts": {"status": job.get("status")}}, src


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument(
        "--bus", default=os.environ.get("HIVE_BUS_URL") or os.environ.get("HIVE_URL") or "http://127.0.0.1:5005"
    )
    ap.add_argument("--json", help="write the per-row replay here")
    args = ap.parse_args(argv)
    now = time.time()
    triage = get(args.bus, "/v1/hive/triage?limit=300")
    lifecycle = get(args.bus, "/v1/cp/lifecycle")
    loops = get(args.bus, "/v1/cp/loops")
    jobs = get(args.bus, "/v1/jobs?limit=2000").get("jobs") or []
    by_job = {str(j.get("id")): j for j in jobs}
    modes = {str(lp.get("loop")): str(lp.get("mode") or "off") for lp in loops.get("loops") or []}
    listed = {}
    for phase in lifecycle.get("phases") or []:
        for j in phase.get("jobs") or []:
            listed[str(j["job_id"])] = {**j, "state": phase["phase"], "facts": {}}

    rows = [r for r in triage.get("rows") or [] if isinstance(r, dict)]
    children: dict[str, dict] = {}
    live = flow_state.LIVE_STATUSES | flow_state.QUEUED_STATUSES
    for child in jobs:
        parent, kind = str(child.get("parent_job_id") or ""), str(child.get("kind") or "")
        if (
            parent
            and kind.startswith(("review:", "verify:"))
            and child.get("status") in live
            and (parent not in children or kind.startswith("review:"))
        ):
            children[parent] = child

    def decisions_of(jid: str) -> list[dict]:
        return get(args.bus, f"/v1/cp/decisions?limit=500&job_id={jid}").get("decisions") or []

    decisions = {str(r["id"]): decisions_of(str(r["id"])) for r in rows}
    holders = set()
    for ds in decisions.values():
        for d in flow_state.newest_first(ds)[:3]:
            h = flow_state.holder_of(d)
            if h and h != "?" and h not in decisions:
                holders.add(h)
    for h in holders:
        decisions[h] = decisions_of(h)

    life_rows, src = [], {}
    for jid in decisions:
        job = by_job.get(jid) or next((r for r in rows if str(r.get("id")) == jid), None) or {"id": jid}
        lrow, src[jid] = infer_state(job, decisions[jid], listed)
        life_rows.append(lrow)
    cfg = flow_state.config()
    bus_rows = [by_job.get(j) or next((r for r in rows if str(r.get("id")) == j), {"id": j}) for j in decisions]
    flows = flow_state.flow_map(
        life_rows, now=now, jobs=bus_rows, decisions=decisions, children=children, loop_modes=modes, cfg=cfg
    )
    states = {str(r["job_id"]): str(r.get("state") or "") for r in life_rows}
    after = triage_view.triage_rows(rows, now=now, children=children, flows=flows, states=states)
    before = triage_view.triage_rows(rows, now=now, children=children)

    b_stuck, b_pipe, b_human = old_stuck(before)
    counts = triage_view.flow_counts(after) or {}
    print(f"rows: {len(rows)}  (triage generated_at {triage.get('generated_at')}, replay now {now:.0f})")
    print(f"BEFORE (dashboard tqStuckSummary): stuck={b_stuck} pipeline={b_pipe} need_you={b_human}")
    print(f"BEFORE categories: {dict(Counter(r['triage']['category'] for r in before))}")
    print(f"AFTER  (flow_state per work item):  {counts}")
    states_by_item = flow_state.item_states((r, r["triage"].get("flow")) for r in after)
    worst = {k: v for k, v in states_by_item.items() if v in ("stuck", "needs_you")}
    print(
        "AFTER  stuck/needs-you items: "
        + "; ".join(f"{k.replace(chr(0), chr(32))}={v}" for k, v in sorted(worst.items()))
    )
    print(f"AFTER  categories: {dict(Counter(r['triage']['category'] for r in after))}")
    print(f"state sources: {dict(Counter(src[str(r['id'])] for r in rows))}")
    # the reviewer timer added with this replay: rows the bus has refused (review_exists) past the timer
    from hive.cp import review_timers as rt

    tcfg = rt.config()
    subs = [
        {**d, "job_id": j}
        for j, ds in decisions.items()
        for d in ds
        if d.get("loop") == "reviewer" and d.get("action") == "submit_review"
    ]
    stalled = {j: at for j, at in rt.refused_since(subs).items() if rt.refused_stalled(at, now, tcfg)}
    print(f"review_exists refusal stalls (now asked once): {len(stalled)} {sorted(j[:13] for j in stalled)}")
    print()
    out = []
    for r in sorted(
        after, key=lambda x: (x["triage"].get("flow_state") or "", str(x.get("repo")), str(x.get("head_branch")))
    ):
        t, f = r["triage"], r["triage"].get("flow") or {}
        if t["category"] == "report":
            continue
        due = f.get("due_at")
        rec = {
            "id": r["id"],
            "repo": r.get("repo"),
            "head_branch": r.get("head_branch"),
            "status": r.get("status"),
            "state": states.get(str(r["id"])),
            "state_src": src.get(str(r["id"])),
            "category_before": next(x["triage"]["category"] for x in before if x["id"] == r["id"]),
            "category_after": t["category"],
            **f,
        }
        out.append(rec)
        print(
            f"{str(r['id'])[:13]} {str(r.get('repo'))[:11]:11} {str(r.get('head_branch'))[:44]:44} "
            f"{rec['category_before']:>10}->{t['category']:<10} {str(f.get('flow_state')):9} "
            f"owner={f.get('owner_loop')} due={'-' if due is None else f'{(due - now) / 3600:+.1f}h'} "
            f"[{rec['state']}/{rec['state_src']}] {f.get('reason')}"
        )
    if args.json:
        Path(args.json).write_text(
            json.dumps({"before": [b_stuck, b_pipe, b_human], "after": counts, "rows": out}, indent=1)
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
