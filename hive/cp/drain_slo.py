"""Drain SLOs: every lifecycle status leaves, and the board says so (W2 drain, 2026-11-15).

The standing digest (``hive_stability.py``) printed ``RED loops live: 13/7``: the expected count was a literal 7
written when seven loops existed, while the control plane knows fourteen and runs thirteen live (``escalation``
is deliberately ``dry_run`` until its rollout). A board that is always red is a board nobody reads, so the
expectation now comes from the control plane's own list (``known_loops``) minus an explicit, reviewed table of
loops that are intentionally not live, and every drain check is one row of one table.

Rows (name, value, ok, why):

* ``loops live`` -- every known loop except :data:`INTENDED_NOT_LIVE` is live with a fresh heartbeat; an
  intended-not-live loop that is live, or an expected one that is not, is red either way (drift in both directions).
* ``status <phase> oldest age`` -- one row per lifecycle phase with a limit in :data:`STATUS_LIMIT_H`: red when a
  row older than the limit carries no label (``needs_you`` / ``lane_b`` / ``waiting`` on a human is a label: somebody
  was asked or the owner's lane is excluded by rule). ``None`` limit = labelled by definition.
* ``merge_ready in/out`` -- rows entering merge_ready against rows leaving it (merged, closed, moved on), over the
  last :data:`RATIO_HOURS` hours; red when the lane lands less than :data:`RATIO_FLOOR` of what it takes in while
  more than :data:`RATIO_BACKLOG` rows wait.
* ``merge_ready churn`` -- rows leaving merge_ready against merges landed: equal in/out with few merges is a state
  that flaps, not a lane that drains.
* ``review failures`` -- the reviewer's failed children by cause over the last window, from the bus job listing:
  ``route_alias_mismatch`` must be zero (a deterministic route fault the circuit opens on at once), and
  ``reviewers_unavailable`` is red above :data:`UNAVAILABLE_SHARE` of finished reviews.

Pure over the bus payloads; the CLI (``python -m hive.cp.drain_slo --bus URL``) is the only I/O, read-only GETs.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.request
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from hive.cp import routes as cp_routes

#: Loops whose rollout is deliberately not live, and the mode they are expected in. Reviewed with the loop's rollout:
#: promoting a loop is a change to this table, so the board never reads a promoted loop as drift (or the reverse).
INTENDED_NOT_LIVE: Mapping[str, str] = {"escalation": "dry_run"}

#: Hours a lifecycle phase's oldest row may sit before the board is red, unless the row is labelled. ``None`` = the
#: phase is labelled by definition (a human or the lane owner holds it). Chosen against the loops' own SLAs
#: (``flow_state``: merge_ready 1 h, awaiting_review 2 h) with room for a busy hour.
STATUS_LIMIT_H: Mapping[str, float | None] = {
    "queued": 1.0,
    "placing": 1.0,
    "authoring": 3.0,
    "verifying": 2.0,
    "checking": 2.0,
    "in_review": 2.0,
    "awaiting_review": 4.0,
    "stale_approval": 4.0,
    "review_changes_requested": 6.0,
    "blocked_infra": 6.0,
    "stale_base": 6.0,
    "empty_delivery_wip": 6.0,
    "merge_ready": 4.0,
    "needs_human": None,
    "lane_b_hold": None,
}
#: ``flow_state`` values that say a person (or the owner's lane) holds the row: a label, not a drain failure
LABELLED_FLOWS = frozenset({"needs_you", "lane_b"})
LABELLED_OWNERS = frozenset({"lane_b"})

RATIO_HOURS = 6
RATIO_FLOOR = 0.9
RATIO_BACKLOG = 10
HEARTBEAT_STALE_S = 600.0
UNAVAILABLE_SHARE = 0.2
REVIEW_WINDOW_S = 6 * 3600.0


@dataclass(frozen=True)
class SloRow:
    name: str
    value: str
    ok: bool
    why: str = ""

    def line(self) -> str:
        tail = f"  [{self.why}]" if self.why and not self.ok else ""
        return f"{'OK  ' if self.ok else 'RED '}{self.name}: {self.value}{tail}"


# ---- loops --------------------------------------------------------------------------------------------


def expected_live_loops(loops: Mapping[str, Any]) -> list[str]:
    """The control plane's known loops minus the intended-not-live table."""
    known = [str(name) for name in loops.get("known_loops") or []]
    return [name for name in known if name not in INTENDED_NOT_LIVE]


def _age(row: Mapping[str, Any]) -> float | None:
    value = row.get("heartbeat_age_s")
    return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else None


def loops_live_row(loops: Mapping[str, Any], *, stale_after_s: float = HEARTBEAT_STALE_S) -> SloRow:
    expected = expected_live_loops(loops)
    if not expected:
        return SloRow("loops live", "0/0", False, "the control plane named no known loops: no expectation to check")
    by_name = {str(row.get("loop")): row for row in loops.get("loops") or [] if isinstance(row, Mapping)}
    not_live = [n for n in expected if (by_name.get(n) or {}).get("mode") != "live"]
    # a live loop that reports no heartbeat age is unknown, and unknown is not healthy
    stale = [
        n
        for n in expected
        if (by_name.get(n) or {}).get("mode") == "live"
        and ((_age(by_name[n]) is None) or _age(by_name[n]) > stale_after_s)
    ]
    drift = [n for n, mode in INTENDED_NOT_LIVE.items() if (by_name.get(n) or {}).get("mode") not in (mode, None)]
    live = len(expected) - len(not_live)
    problems = []
    if not_live:
        problems.append("not live: " + ", ".join(not_live))
    if stale:
        problems.append("stale or missing heartbeat: " + ", ".join(stale))
    if drift:
        problems.append(
            "intended " + ", ".join(f"{n}={INTENDED_NOT_LIVE[n]}" for n in drift) + " but running otherwise"
        )
    return SloRow("loops live", f"{live}/{len(expected)}", not problems, "; ".join(problems))


# ---- statuses -----------------------------------------------------------------------------------------


def _labelled(job: Mapping[str, Any]) -> bool:
    return str(job.get("flow_state") or "") in LABELLED_FLOWS or str(job.get("owner_loop") or "") in LABELLED_OWNERS


def status_rows(lifecycle: Mapping[str, Any]) -> list[SloRow]:
    """One row per limited phase: the oldest unlabelled row against its limit."""
    out: list[SloRow] = []
    phases = {str(p.get("phase")): p for p in lifecycle.get("phases") or [] if isinstance(p, Mapping)}
    for phase, limit_h in STATUS_LIMIT_H.items():
        entry = phases.get(phase)
        if not entry or not int(entry.get("count") or 0):
            out.append(SloRow(f"status {phase}", "0", True))
            continue
        count = int(entry["count"])
        jobs = [j for j in entry.get("jobs") or [] if isinstance(j, Mapping)]
        oldest = entry.get("oldest_age_s")
        if limit_h is None:
            out.append(SloRow(f"status {phase}", f"{count} (labelled by definition)", True))
            continue
        limit_s = limit_h * 3600.0
        listed_all = len(jobs) >= count
        over = [j for j in jobs if float(j.get("age_s") or 0.0) > limit_s]
        unlabelled = [j for j in over if not _labelled(j)]
        if listed_all or jobs:
            # the listing is the evidence; a truncated one is trusted for the rows it shows and the phase's own
            # oldest age speaks for the rest (a row older than the limit that the listing does not show)
            hidden_old = (
                not listed_all
                and oldest is not None
                and float(oldest) > limit_s
                and int((entry.get("flow") or {}).get("stuck") or 0) > len(unlabelled)
            )
            ok = not unlabelled and not hidden_old
        else:
            ok = oldest is None or float(oldest) <= limit_s or int((entry.get("flow") or {}).get("stuck") or 0) == 0
        age = "" if oldest is None else f", oldest {float(oldest) / 3600:.1f} h"
        why = (
            f"{len(unlabelled)} unlabelled over {limit_h:g} h"
            if unlabelled
            else f"older than {limit_h:g} h and unlabelled"
        )
        out.append(SloRow(f"status {phase}", f"{count}{age} (limit {limit_h:g} h)", ok, why))
    return out


def merge_ready_ratio_row(lifecycle: Mapping[str, Any], *, hours: int = RATIO_HOURS) -> SloRow:
    drain = lifecycle.get("merge_ready_drain") or {}
    ins, outs = list(drain.get("in_per_hour") or []), list(drain.get("out_per_hour") or [])
    if not ins or not outs:
        return SloRow("merge_ready in/out", "no flow data", False, "the lifecycle feed carries no merge_ready_drain")
    window_in, window_out = sum(ins[-hours:]), sum(outs[-hours:])
    backlog = int((lifecycle.get("counts") or {}).get("merge_ready") or 0)
    ratio = (window_out / window_in) if window_in else 1.0
    ok = ratio >= RATIO_FLOOR or backlog <= RATIO_BACKLOG
    return SloRow(
        "merge_ready in/out",
        f"{window_in} in / {window_out} out over {hours} h (ratio {ratio:.2f}, waiting {backlog})",
        ok,
        f"the lane lands under {RATIO_FLOOR:.0%} of its intake with {backlog} rows waiting",
    )


CHURN_FACTOR = 5.0
CHURN_MIN_PER_H = 10.0


def landed_24h(lanes: Mapping[str, Any] | None) -> int | None:
    """Merges the train landed in the last day, summed over the lanes (``None`` when the feed is not given)."""
    if not isinstance(lanes, Mapping):
        return None
    return sum(int((lane.get("counts") or {}).get("merged_24h") or 0) for lane in lanes.get("lanes") or [])


def merge_ready_churn_row(
    lifecycle: Mapping[str, Any], landed: int | None, *, hours: int = RATIO_HOURS
) -> SloRow | None:
    """Rows leaving merge_ready far faster than merges land: rows flap in and out of the state.

    Live 2026-11-15: ~54 rows an hour entered and left ``merge_ready`` (the in/out board read as healthy) while the
    lane held 37 rows and landed about four an hour; a row cannot enter 54 times an hour from a population of 37
    unless it oscillates (merge_ready -> stale_approval / review_changes_requested -> merge_ready).
    """
    if landed is None:
        return None
    drain = lifecycle.get("merge_ready_drain") or {}
    outs = list(drain.get("out_per_hour") or [])[-hours:]
    if not outs:
        return None
    out_avg = sum(outs) / len(outs)
    landed_avg = landed / 24.0
    ok = out_avg < CHURN_MIN_PER_H or out_avg <= CHURN_FACTOR * max(landed_avg, 0.5)
    return SloRow(
        "merge_ready churn",
        f"{out_avg:.1f}/h leave the state, {landed_avg:.1f}/h are merged",
        ok,
        f"rows leave merge_ready over {CHURN_FACTOR:g}x faster than merges land: the state flaps",
    )


# ---- reviews ------------------------------------------------------------------------------------------


def review_failure_counts(
    jobs: Sequence[Mapping[str, Any]], *, now: float, window_s: float = REVIEW_WINDOW_S
) -> dict[str, Any]:
    """``{finished, failed: {signal: n}, by_route: {route: {signal: n}}}`` over the reviews finished in the window."""
    finished = 0
    failed: Counter[str] = Counter()
    by_route: dict[str, Counter[str]] = {}
    for job in jobs:
        if not str(job.get("kind") or "").startswith("review:"):
            continue
        ended = job.get("ended_at")
        if not isinstance(ended, (int, float)) or now - float(ended) > window_s:
            continue
        if str(job.get("status") or "") not in ("done", "failed", "failed_completion", "cancelled"):
            continue
        finished += 1
        signal = cp_routes.review_failure_signal(job)
        if signal:
            failed[signal] += 1
            pinned = job.get("preferred_models") or []
            route = str((pinned[0] if pinned else job.get("claimed_model")) or "?")
            by_route.setdefault(route, Counter())[signal] += 1
    return {"finished": finished, "failed": dict(failed), "by_route": {r: dict(c) for r, c in by_route.items()}}


def review_rows(counts: Mapping[str, Any]) -> list[SloRow]:
    failed = counts.get("failed") or {}
    finished = int(counts.get("finished") or 0)
    alias = int(failed.get(cp_routes.SIGNAL_ALIAS_MISMATCH) or 0)
    routes = sorted(r for r, c in (counts.get("by_route") or {}).items() if c.get(cp_routes.SIGNAL_ALIAS_MISMATCH))
    unavailable = int(failed.get("reviewers_unavailable") or 0)
    share = (unavailable / finished) if finished else 0.0
    return [
        SloRow(
            "review route_alias_mismatch",
            f"{alias} in {finished} finished reviews",
            alias == 0,
            "a route answers under another model name than the one asked for ("
            + ", ".join(routes)
            + "): configure its alias",
        ),
        SloRow(
            "review reviewers_unavailable",
            f"{unavailable} in {finished} ({share:.0%})",
            share <= UNAVAILABLE_SHARE,
            f"over {UNAVAILABLE_SHARE:.0%} of finished reviews had no model answer",
        ),
    ]


# ---- the board ----------------------------------------------------------------------------------------


def evaluate(
    loops: Mapping[str, Any],
    lifecycle: Mapping[str, Any],
    jobs: Sequence[Mapping[str, Any]],
    *,
    now: float,
    lanes: Mapping[str, Any] | None = None,
) -> list[SloRow]:
    rows = [loops_live_row(loops)]
    rows.extend(status_rows(lifecycle))
    rows.append(merge_ready_ratio_row(lifecycle))
    churn = merge_ready_churn_row(lifecycle, landed_24h(lanes))
    if churn is not None:
        rows.append(churn)
    rows.extend(review_rows(review_failure_counts(jobs, now=now)))
    return rows


def _get(base: str, path: str, timeout: float = 40.0) -> Any:
    with urllib.request.urlopen(base.rstrip("/") + path, timeout=timeout) as response:  # noqa: S310 - operator bus URL
        return json.load(response)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Hive drain SLO board (read-only GETs; exit 3 when any row is red).")
    parser.add_argument("--bus", required=True)
    args = parser.parse_args(argv)
    now = time.time()
    loops = _get(args.bus, "/v1/cp/loops")
    lifecycle = _get(args.bus, "/v1/cp/lifecycle")
    jobs = _get(args.bus, f"/v1/jobs?limit=1000&since={now - REVIEW_WINDOW_S:.0f}").get("jobs") or []
    lanes = _get(args.bus, "/v1/cp/lanes")
    rows = evaluate(loops, lifecycle, jobs, now=now, lanes=lanes)
    for row in rows:
        sys.stdout.write(row.line() + "\n")
    red = [row.name for row in rows if not row.ok]
    sys.stdout.write("RED: " + (", ".join(red) if red else "none") + "\n")
    return 3 if red else 0


if __name__ == "__main__":
    raise SystemExit(main())
