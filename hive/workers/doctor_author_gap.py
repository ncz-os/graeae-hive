"""Doctor author gap (operator 2026-11-02): no row waits on an author that does not exist.

Measured 2026-11-02 19:15 ET: 18 needs-review rows, the oldest 29 h, the backlog
SLO firing. ``doctor_next.owner`` said ``author`` (too_large, stale_base) or
``doctor`` with "the grind runs a fix in place" (request_changes), and nothing
ever acted. Root causes found on the live board and the doctor's own log:

* **The fix landed, the row never saw it.** The grind's in-place fix jobs
  DELIVERED (01a19e32-5229 pushed 36b5b5dd onto hv/zf-d8-cooldown-20261031-r1,
  remote_verified) but the work row kept its old ``head_sha``. Every sweep
  re-read the old head's findings and logged ``continuation: stall -- the
  same finding fingerprint survived the fix on b227b2c12a89 (round 1)``: five
  rows, all with a delivered fix nobody adopted.
* request_changes rows whose grind stopped (stall, cap, no fixer) had no next
  action at all; too_large rows waited on an author who cannot split a vendored
  kernel patch; stale_base rows waited on a sibling with no deadline.

This module is the doctor's own author of last resort, bounded:

* :func:`adoptable_fix` -- a delivered, pushed fix child on the row's own
  branch whose head DESCENDS from the row's head (git-proven) moves the row's
  delivered head (compare-and-set PATCH); the closure re-reviews the new head.
* :func:`plan` -- one deterministic decision per row from data only (the
  live-board replay in ``tests/fixtures/author_gap_live_20261102.json`` runs
  through it in a test): dispatch ONE in-place fix per (row, head, attempt) up
  the ladder, ``split_required`` with a proposal, settle a verify row the
  doctor itself asked for, cancel a row the orchestrator marked
  ``superseded_by``, and -- past ``MAX_AGE_SEC`` with no doctor action --
  ``owner: orchestrator`` with the one decision needed (never silence).
* :class:`Runner` -- executes a decision through injected bus/git callables
  (``doctor.py`` wires them), behind the kill switches, the per-day cap and the
  open-fix valve; every action is one ``doctor.remediation`` event.

Never touched: lane-B rows (RiskyEats), repos queued for an upstream PR.
"""

from __future__ import annotations

import json
import logging
import os
import time
from collections.abc import Callable
from typing import Any

from hive import review_queue, review_verdict
from hive.core import verification
from hive.workers import doctor_elastic
from hive.workers import doctor_remediation as dr

log = logging.getLogger("hive.doctor.author_gap")


def _switch(name: str, default: str) -> bool:
    return os.environ.get(name, default).strip().lower() not in ("0", "false", "no", "off", "")


def _env_float(name: str, default: float) -> float:
    try:
        value = float(os.environ.get(name, "") or default)
    except ValueError:
        return default
    return value if value >= 0 else default


# ── Switches and caps ───────────────────────────────────────────────────────

#: Master kill switch: ``0`` turns every action of this module off (the rows
#: keep the closure's own doctor_next, as before).
ENABLED = _switch("HIVE_DOCTOR_AUTHOR_GAP", "1")
#: Plan and log every action, write nothing.
DRY_RUN = _switch("HIVE_DOCTOR_AUTHOR_GAP_DRY_RUN", "0")
#: Per-action switches (each defaults on under the master switch).
ADOPT_ENABLED = _switch("HIVE_DOCTOR_AUTHOR_GAP_ADOPT", "1")
DISPATCH_ENABLED = _switch("HIVE_DOCTOR_AUTHOR_GAP_DISPATCH", "1")
SUPERSEDE_ENABLED = _switch("HIVE_DOCTOR_AUTHOR_GAP_SUPERSEDE", "1")
SETTLE_VERIFY_ENABLED = _switch("HIVE_DOCTOR_AUTHOR_GAP_SETTLE_VERIFY", "1")
#: The Codex rung (gpt-6-luna, confined codex worker): off unless the operator turns it on.
CODEX_ENABLED = _switch("HIVE_DOCTOR_AUTHOR_GAP_CODEX", "0")
#: Fix jobs one row may get from this module before the orchestrator owns it.
MAX_ATTEMPTS = int(_env_float("HIVE_DOCTOR_AUTHOR_GAP_MAX_ATTEMPTS", 3))
#: Doctor-dispatched fixes open at once (the open-row valve).
MAX_OPEN = int(_env_float("HIVE_DOCTOR_AUTHOR_GAP_MAX_OPEN", 4))


def max_open() -> int:
    """Open fixes allowed right now: ``MAX_OPEN`` scaled by the backlog (doctor_elastic)."""
    return doctor_elastic.scaled(MAX_OPEN, doctor_elastic.FIX_PER, doctor_elastic.FIX_CEIL)


#: Fix jobs per UTC day, all rows.
DAILY_MAX = int(_env_float("HIVE_DOCTOR_AUTHOR_GAP_DAILY_MAX", 12))
#: A request for changes the grind has not acted on for this long is the doctor's.
GRACE_SEC = _env_float("HIVE_DOCTOR_AUTHOR_GAP_GRACE_MIN", 30.0) * 60.0
#: A row may not sit owner author/doctor longer than this without an action record.
MAX_AGE_SEC = (
    _env_float("HIVE_DOCTOR_AUTHOR_GAP_MAX_AGE_HOURS", _env_float("HIVE_DOCTOR_SLO_MAX_AGE_HOURS", 4.0)) * 3600.0
)
#: A dispatched fix still in flight after this long stops holding a valve slot.
OPEN_TTL_SEC = _env_float("HIVE_DOCTOR_AUTHOR_GAP_OPEN_TTL_HOURS", 6.0) * 3600.0
#: ``no_fixer_available`` (no usable model on any rung at or above the row's
#: next one) stays the doctor's this long, then it is the orchestrator's
#: decision (live 01a19e1b, 2026-11-03: "retried next sweep" with no deadline).
NO_FIXER_SEC = _env_float("HIVE_DOCTOR_AUTHOR_GAP_NO_FIXER_HOURS", 2.0) * 3600.0
#: A row whose head has not moved and got no new strong verdict for this long,
#: with nothing of the doctor's running on it, is a human's decision (live
#: 01a19873-2191: 31.5 h, ``healthy_row`` / ``no blocking finding`` / ``stall``).
NO_PROGRESS_SEC = _env_float("HIVE_DOCTOR_AUTHOR_GAP_NO_PROGRESS_HOURS", 12.0) * 3600.0
#: doctor_next reasons that mean the doctor has something RUNNING on the row.
WORKING_REASONS = frozenset(
    {"fix_in_flight", "awaiting_strong_review", "review_in_flight", "direct_review_started", "grind_grace"}
)
#: MiniMax is "tight" (no authoring) under these remaining percentages (operator 2026-11-02).
MM_WEEKLY_TIGHT_PCT = _env_float("MM_WEEKLY_TIGHT_PCT", 30.0)
MM_INTERVAL_TIGHT_PCT = _env_float("MM_INTERVAL_TIGHT_PCT", 25.0)

KEY_PREFIX = f"{dr._KEY_MARK}:author_gap"
OPEN_KEY = f"{KEY_PREFIX}:open"
IDEMPOTENCY_PREFIX = "doctor-authorgap"
MARKER_FIELD = "superseded_by"
ADOPTED_FIELD = "fix_adopted"
EVIDENCE_FIELD = "superseded_evidence"

OWNER_DOCTOR = "doctor"
OWNER_ORCHESTRATOR = "orchestrator"
WAITING = ("author", "doctor")

# Actions (``plan()["action"]``).
ADOPT = "adopt_fix_head"
DISPATCH = "dispatch_fix"
FIX_IN_FLIGHT = "fix_in_flight"
GRIND_GRACE = "grind_grace"
CAPPED = "dispatch_capped"
NO_FIXER = "no_fixer_available"
EXHAUSTED = "author_gap_exhausted"
SPLIT_REQUIRED = "split_required"
SUPERSEDE = "superseded_by_marker"
MARKER_INVALID = "superseded_marker_invalid"
SETTLE_VERIFY = "settle_verify"
DECISION_NEEDED = "decision_needed"
NONE = ""

_IN_FLIGHT = frozenset({"queued", "offered", "claimed", "running", "queued_rescue"})
_DELIVERED = frozenset({"done", "needs-review"})


# ── Ladder (operator 2026-11-02) ────────────────────────────────────────────
# local qwen38 -> MiniMax Flash (not tight) / DeepSeek (off-peak) / MiMo bulk ->
# MiniMax M3 (not tight) / DeepSeek (off-peak) -> Codex gpt-6-luna (gate on).
# Never EIH as an author; MiMo authors only (never reviews); never astra or sol.

CODEX_MODEL = "gpt-6-luna"


#: Muse runs on the contributor tier only (operator 2026-11-03; the standard
#: ``muse-spark-1.3`` is ~15x the price and is never a rung).
MUSE_MODEL = "muse-spark-1.3-contributor"
NEMOTRON_ULTRA = "nvidia/nemotron-3-ultra-550b-a55b"
ARCEE_GLM = "zai-org/glm-5.3"


def ladder(routing: dict[str, Any]) -> list[list[str]]:
    """The fix ladder for this sweep's routing facts: one list of candidate models per rung."""
    mm = str(routing.get("minimax") or "unknown")
    peak = bool(routing.get("deepseek_peak"))
    flash = [m for m, ok in (("MiniMax-M3.1-Flash", mm == "usable"), ("deepseek-flash", not peak)) if ok]
    flash.append("mimo-v2.6-flash")
    # Coder and reviewer models are interchangeable (operator 2026-11-03): the models that review also code.
    # Each carries an in-flight cap (doctor_elastic), so none is overcommitted.
    extra = [m for m, ok in ((MUSE_MODEL, routing.get("muse", True)), (NEMOTRON_ULTRA, routing.get("eih", True))) if ok]
    flash += extra
    m3 = [m for m, ok in (("MiniMax-M3", mm == "usable"), ("deepseek-flash", not peak)) if ok]
    m3 += extra + ([ARCEE_GLM] if routing.get("arcee", True) else [])
    rungs = [["qwen38"], flash, m3]
    if routing.get("codex"):
        rungs.append([CODEX_MODEL])
    return rungs


def ladder_reasons(attempt: int, routing: dict[str, Any], *, avoid_families: set[str]) -> str:
    """Why no rung at or above ``attempt`` has a fixer: ``rung 3: MiniMax-M3: MiniMax tight, ...``."""
    mm = str(routing.get("minimax") or "unknown")
    peak = bool(routing.get("deepseek_peak"))
    full = [
        ["qwen38"],
        ["MiniMax-M3.1-Flash", "deepseek-flash", "mimo-v2.6-flash", MUSE_MODEL, NEMOTRON_ULTRA],
        ["MiniMax-M3", "deepseek-flash", MUSE_MODEL, NEMOTRON_ULTRA, ARCEE_GLM],
        [CODEX_MODEL],
    ]
    parts = []
    for index in range(max(0, int(attempt) - 1), len(full)):
        why = []
        for model in full[index]:
            family = review_queue.family_of(model)
            if family and family in avoid_families:
                why.append(f"{model}: requesting reviewer's family")
            elif model.startswith("MiniMax") and mm != "usable":
                why.append(f"{model}: MiniMax {mm}")
            elif model == "deepseek-flash" and peak:
                why.append(f"{model}: DeepSeek peak")
            elif model == MUSE_MODEL and not routing.get("muse", True):
                why.append(f"{model}: Muse route off")
            elif model == NEMOTRON_ULTRA and not routing.get("eih", True):
                why.append(f"{model}: EIH route down")
            elif model == ARCEE_GLM and not routing.get("arcee", True):
                why.append(f"{model}: Arcee route off")
            elif model == CODEX_MODEL and not routing.get("codex"):
                why.append(f"{model}: Codex rung off (HIVE_DOCTOR_AUTHOR_GAP_CODEX=0)")
            else:
                why.append(f"{model}: usable")
        parts.append(f"rung {index + 1}: " + ", ".join(why))
    return "; ".join(parts) or "no rung above the attempts already spent"


def minimax_state(interval_pct: Any, weekly_pct: Any) -> str:
    """``usable`` | ``tight`` | ``unknown`` from the Token Plan's two remaining percentages."""
    try:
        interval, weekly = float(interval_pct), float(weekly_pct)
    except (TypeError, ValueError):
        return "unknown"
    if interval < MM_INTERVAL_TIGHT_PCT or weekly < MM_WEEKLY_TIGHT_PCT:
        return "tight"
    return "usable"


def pick_fixer(attempt: int, routing: dict[str, Any], *, avoid_families: set[str]) -> tuple[int, str] | None:
    """``(rung index, model)`` for the ``attempt``-th fix (1-based), or None.

    The rung is the attempt's own (attempt 1 = local, 2 = Flash/DeepSeek/MiMo,
    3 = M3/DeepSeek, 4 = Codex); a rung with no usable model moves UP, never
    down. A model whose family requested the changes is never the fixer.

    Elastic routing (operator 2026-11-03: never overcommit qwen38/TYDEUS, spread the load over
    every provider): the candidates are never taken first-fit. A model at its in-flight cap is
    skipped, and among the rest the LEAST LOADED wins (load over cap, paid routes carrying a small
    penalty so the free local model fills first). The first attempt's pool is the local rung plus
    the Flash tier, so a busy qwen38 hands the work to MiniMax/DeepSeek/MiMo at once."""
    rungs = ladder(routing)
    for index in range(max(0, int(attempt) - 1), len(rungs)):
        pool = list(rungs[index])
        if index == 0 and len(rungs) > 1:
            pool += [m for m in rungs[1] if m not in pool]  # the first attempt may start on the Flash tier
        order = {m: i for i, m in enumerate(pool)}
        usable = []
        for model in pool:
            family = review_queue.family_of(model)
            if family and family in avoid_families:
                continue
            if family in review_queue.FORBIDDEN_FAMILIES or ("nvidia" in family and model != NEMOTRON_ULTRA):
                continue  # never an Anthropic author; EIH only as Nemotron-ultra (its other models are poor)
            if doctor_elastic.saturated(model):
                continue  # at its in-flight cap
            usable.append(model)
        if usable:
            best = min(usable, key=lambda m: (doctor_elastic.load_score(m), order[m]))
            return (0 if best in rungs[0] else (1 if index == 0 else index)), best
    return None


# ── Pure helpers ────────────────────────────────────────────────────────────


def ledger_key(job_id: str) -> str:
    return f"{KEY_PREFIX}:row:{job_id}"


def day_key(now: float) -> str:
    return f"{KEY_PREFIX}:day:{time.strftime('%Y%m%d', time.gmtime(now))}"


def _is_full_sha(value: Any) -> bool:
    text = str(value or "")
    return len(text) == 40 and all(c in "0123456789abcdef" for c in text)


def row_branch(row: dict[str, Any]) -> str:
    """The branch the row delivered on: ``head_branch``, else the branch its worker recorded.

    A follow-up row is submitted without a ``head_branch`` (live 01a19e1b: the
    worker cut ``fix/refind-addonly-append-uniqueness-20261102`` and recorded it
    as ``result.branch``)."""
    head = str(row.get("head_branch") or "").strip()
    if head:
        return head
    res = dr.result_dict(row)
    branch = str(res.get("branch") or "").strip()
    ref = str(res.get("remote_ref") or "").strip()
    if not branch and ref.startswith("refs/heads/"):
        branch = ref[len("refs/heads/") :]
    return branch if dr._valid_branch(branch) else ""


def fix_children(row: dict[str, Any], children: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Children of the row that commit on the row's OWN branch (grind or author-gap fixes)."""
    branch = row_branch(row)
    out = []
    # A fix on a ``followup:`` row is itself ``followup:`` (the in-place fix
    # keeps the row's kind; live 01a19e1b-929d, 2026-11-03: the doctor could
    # not see its own fix in flight and dispatched a second one 22 s later).
    own_kind = str(row.get("kind") or "")
    for child in children or []:
        if not isinstance(child, dict) or str(child.get("parent_job_id") or "") != str(row.get("id") or ""):
            continue
        kind = str(child.get("kind") or "")
        if kind.startswith(("review:", "verify:", "triage:")):
            continue
        if kind.startswith("followup:") and not own_kind.startswith("followup:"):
            continue
        if not branch or str(child.get("head_branch") or "").strip() != branch:
            continue
        out.append(child)
    return out


def adoptable_fix(
    row: dict[str, Any], children: list[dict[str, Any]], descends: dict[str, Any]
) -> dict[str, Any] | None:
    """The newest delivered fix whose head the row should now deliver, or None.

    Delivered = finished, pushed (``remote_verified`` not false), non-empty
    commits, a full head sha that is NOT the row's head; ``descends[head]`` is
    True only when git proved the row's head is an ancestor of it (a force
    push or an unreadable graph is never adopted)."""
    from hive.workers import doctor_closure

    tip = dr.delivered_head(row)
    best = None
    for child in fix_children(row, children):
        if str(child.get("status") or "") not in _DELIVERED or doctor_closure.not_pushed(child):
            continue
        head = dr.delivered_head(child)
        if not _is_full_sha(head) or review_verdict.same_sha(head, tip) or not dr.delivered_commits(child):
            continue
        if descends.get(head) is not True:
            continue
        ended = float(child.get("ended_at") or 0)
        if best is None or ended > best[0]:
            best = (ended, child, head)
    if best is None:
        return None
    _ended, child, head = best
    commits = [*dr.delivered_commits(row)]
    commits += [c for c in dr.delivered_commits(child) if c not in commits]
    return {"child": str(child.get("id") or ""), "from": tip, "to": head, "commits": commits}


def adoption_updates(row: dict[str, Any], adopt: dict[str, Any], *, now: float) -> dict[str, Any]:
    """The result fields that move the row to the adopted head (history kept)."""
    res = dr.result_dict(row)
    history = [h for h in res.get(ADOPTED_FIELD) or [] if isinstance(h, dict)]
    return {
        "head_sha": adopt["to"],
        "commits": adopt["commits"],
        "remote_sha": adopt["to"],
        ADOPTED_FIELD: [*history, {"from": adopt["from"], "to": adopt["to"], "child": adopt["child"], "at": now}][-10:],
    }


def _readings(row: dict[str, Any], reviews: list[dict[str, Any]]) -> list[dict[str, Any]]:
    tip = dr.delivered_head(row)
    out = []
    for child in reviews or []:
        try:
            reading = dr.read_review(row, child, tip=tip)
        except Exception:  # noqa: BLE001 -- unreadable is no review
            reading = None
        if reading is not None:
            out.append({**reading, "ran_as": str(child.get("claimed_model") or "")})
    return out


def verified_objection(row: dict[str, Any], reviews: list[dict[str, Any]]) -> dict[str, Any] | None:
    """The newest STRONG, non-author, structured request for changes on the exact head (None: none).

    ``findings`` are the blocking ones when it has any, else every located
    finding (a strong request with medium findings only still needs a fix to
    move: nothing else approves the head)."""
    author_family = review_queue.family_of(dr.author_model(row) or "")
    best = None
    for reading in _readings(row, reviews):
        ran = reading.get("ran_as") or ""
        if reading.get("verdict") != "request_changes" or not ran or not dr.is_strong_reviewer(ran, job=row):
            continue
        if author_family and review_queue.family_of(ran) == author_family:
            continue
        if best is None or float(reading.get("ended_at") or 0) > float(best.get("ended_at") or 0):
            best = reading
    if best is None:
        return None
    findings = list(best.get("blocking") or []) or list(best.get("findings") or [])
    if not findings:
        return None
    return {
        **best,
        "brief_findings": findings,
        "families": [review_queue.family_of(best["ran_as"])],
        "requested_by": [review_queue.family_of(best["ran_as"])],
    }


def fix_spec(row: dict[str, Any], objection: dict[str, Any], model: str, attempt: int) -> dict[str, Any]:
    """The in-place fix job (the grind's own shape) under this module's idempotency family."""
    review = {**objection, "blocking": objection["brief_findings"], "head": dr.delivered_head(row)}
    route = (
        {"id": review_queue.CODEX_ROUTE_ID, "kind": review_queue.CODEX_WORKER_KIND}
        if model == CODEX_MODEL
        else dr.roster_route_for(model)
    )
    spec = dr.grind_spec(
        {**row, "head_branch": row_branch(row)}, review, attempt, {"model": model, "route": route}, kind=dr.FIX
    )
    tip = dr.delivered_head(row)
    spec["idempotency_key"] = f"{IDEMPOTENCY_PREFIX}:{row.get('id')}:{tip[:12]}:a{int(attempt)}"
    spec["description"] = (
        f"Doctor author-gap fix {attempt}/{MAX_ATTEMPTS} (the review loop stopped on this head).\n"
        + spec["description"]
    )
    return spec


def split_proposal(sizes: dict[str, Any], *, cap: int, hard_cap: int) -> str:
    """One line: which files to review apart (largest first) so the rest fits a chunked review."""
    items = sorted(
        ((str(p), int(n)) for p, n in (sizes or {}).items() if isinstance(n, (int, float))), key=lambda x: -x[1]
    )
    if not items:
        return "no per-file sizes recorded; split the branch by directory"
    total = sum(n for _p, n in items)
    apart, rest = [], total
    for path, n in items:
        if rest <= hard_cap and n <= cap * 8:
            break
        apart.append(f"{path} ({n // 1024} KB)")
        rest -= n
    if not apart:
        return f"fits a chunked review ({total // 1024} KB)"
    return (
        f"review apart (vendored/upstream import, by provenance): {', '.join(apart[:4])}"
        f"{' +' + str(len(apart) - 4) + ' more' if len(apart) > 4 else ''}; the remaining {rest // 1024} KB fits a "
        f"chunked review"
    )


def last_action_at(row: dict[str, Any], ledger: dict[str, Any]) -> float:
    """The newest doctor action on the row: a fix, an adoption, a review requested or recorded."""
    from hive.workers import doctor_closure

    stamps = [float(ledger.get("last_action_at") or 0)]
    sr = doctor_closure.review_state_of(row).get(doctor_closure.STRONG_REVIEW_KEY)
    if isinstance(sr, dict):
        stamps += [float(sr.get(k) or 0) for k in ("requested_at", "verdict_at") if isinstance(sr.get(k), (int, float))]
    for entry in dr.result_dict(row).get(ADOPTED_FIELD) or []:
        if isinstance(entry, dict) and isinstance(entry.get("at"), (int, float)):
            stamps.append(float(entry["at"]))
    return max(stamps)


_DECISIONS = {
    "request_changes": "a strong reviewer asked for changes and no fixer could take it: name a fixer model or cancel",
    "too_large": "the diff cannot be reviewed: split the branch or accept a provenance review",
    "stale_base": "the head cannot merge into its target: cancel it as superseded or rebase it by hand",
    "strong_review_failed": "every strong review of this head failed: pick a reviewer route",
    "strong_review_cooldown": "every strong review of this head failed: pick a reviewer route",
    "no_strong_reviewer": "no strong cross-family reviewer is configured for this row",
    "continuation": "a doctor continuation has not delivered: cancel or rerun it",
    "strong_review_truncated": "every strong review of this head ran out of tokens: raise the route's budget, "
    "pick another reviewer, or split the change",
    "no_fixer_available": "enable the Codex rung (HIVE_DOCTOR_AUTHOR_GAP_CODEX=1), name a fixer model, or cancel "
    "the row",
    "unmerged_work": "merge by hand, cancel it as superseded, or name the next step",
    "strong_review_waiting": "the strong review route is saturated: pick another reviewer route or raise its "
    "concurrency",
    "waiting": "decide the next step (merge by hand, split, or cancel)",
}


def decision_needed(nxt: dict[str, Any], *, hours: float) -> dict[str, Any]:
    """The orchestrator's one-line decision request for a row that sat too long."""
    reason = str(nxt.get("reason") or "waiting")
    ask = _DECISIONS.get(reason, "decide the next step")
    action = f"{reason} for {hours:.1f}h with no doctor action ({str(nxt.get('action') or '')[:160]}); decision: {ask}"
    return {**nxt, "owner": OWNER_ORCHESTRATOR, "action": action}


# ── The planner ─────────────────────────────────────────────────────────────


def _out(action: str, reason: str, owner: str, detail: str, **extra: Any) -> dict[str, Any]:
    return {"action": action, "reason": reason, "owner": owner, "detail": detail, **extra}


def plan(row: dict[str, Any], facts: dict[str, Any], *, now: float) -> dict[str, Any]:
    """ONE deterministic decision for ``row`` from ``facts`` (data only, no I/O).

    ``facts``: ``closure`` (this sweep's closure outcome), ``next`` (the
    doctor_next the closure computed), ``children`` (Hive child rows),
    ``reviews`` (review children incl. doctor-owned ones), ``descends``
    ({head: True/False/None}), ``ledger``, ``routing``, ``valve`` ({open, today}),
    ``marker_target`` (the row a ``superseded_by`` marker names, or None),
    ``verify_parent`` (a verify row's parent). ``action == ""`` = nothing to do."""
    from hive.workers import doctor_closure

    kind = str(row.get("kind") or "")
    if doctor_closure.is_lane_b(row):
        return _out(NONE, "", "", "lane B")
    if kind.startswith("verify:"):
        return _plan_verify(row, facts)
    if str(row.get("status") or "") != "needs-review" or doctor_closure.is_report(row):
        return _out(NONE, "", "", "not a needs-review work row")
    if dr.row_repo(row) in doctor_closure.UPSTREAM_PR_REPOS:
        return _out(NONE, "", "", "upstream PR queue")
    res = dr.result_dict(row)
    marker = res.get(MARKER_FIELD)
    if isinstance(marker, dict) and marker:
        return _plan_marker(row, marker, facts)
    adopt = adoptable_fix(row, facts.get("children") or [], facts.get("descends") or {})
    if adopt is not None:
        return _out(
            ADOPT,
            "fix_delivered",
            OWNER_DOCTOR,
            f"fix {adopt['child'][:13]} delivered {adopt['to'][:12]} on {row.get('head_branch')} "
            f"(descends from {adopt['from'][:12]}); the row now delivers it and is re-reviewed",
            adopt=adopt,
        )
    closure = str(facts.get("closure") or "")
    if closure == "strong_request_changes":
        return _plan_changes(row, facts, now=now)
    if closure == "too_large":
        sr = doctor_closure.review_state_of(row).get(doctor_closure.STRONG_REVIEW_KEY) or {}
        from hive.workers import doctor_review

        proposal = split_proposal(
            sr.get("sizes") or {}, cap=doctor_review.DIFF_CAP_BYTES, hard_cap=doctor_review.HARD_CAP_BYTES
        )
        return _out(
            SPLIT_REQUIRED,
            "split_required",
            OWNER_ORCHESTRATOR,
            f"diff of {str(sr.get('head') or '')[:12]} ({sr.get('detail') or 'too large'}) cannot be reviewed even "
            f"in chunks; proposal: {proposal}",
        )
    return _out(NONE, "", "", closure or "no author-gap action")


def _plan_changes(row: dict[str, Any], facts: dict[str, Any], *, now: float) -> dict[str, Any]:
    tip = dr.delivered_head(row)
    ledger = facts.get("ledger") or {}
    attempts = [a for a in ledger.get("attempts") or [] if isinstance(a, dict)]
    on_head = [a for a in attempts if review_verdict.same_sha(str(a.get("head") or ""), tip)]
    live = [c for c in fix_children(row, facts.get("children") or []) if str(c.get("status") or "") in _IN_FLIGHT]
    if live:
        return _out(
            FIX_IN_FLIGHT,
            "fix_in_flight",
            OWNER_DOCTOR,
            f"fix {str(live[0].get('id'))[:13]} ({live[0].get('status')}, {live[0].get('claimed_model') or 'unclaimed'}) "
            f"is working on {row.get('head_branch')}",
        )
    open_ids = facts.get("open") or {}
    pending = [a for a in on_head if str(a.get("job_id") or "") in open_ids]
    if pending:
        # The doctor's own fix on THIS head is still open in its valve: never
        # a second fix, even while the child listing lags the submit.
        last = pending[-1]
        return _out(
            FIX_IN_FLIGHT,
            "fix_in_flight",
            OWNER_DOCTOR,
            f"doctor fix {str(last.get('job_id'))[:13]} ({last.get('model')}) is open on {tip[:12]}",
        )
    objection = verified_objection(row, facts.get("reviews") or [])
    if objection is None:
        return _out(NONE, "", "", "no verified strong request for changes with located findings on the head")
    if not row_branch(row):
        return _out(
            EXHAUSTED,
            "request_changes",
            OWNER_ORCHESTRATOR,
            f"{objection['ran_as']} asked for changes on {tip[:12]} but the row names no branch to fix in place; "
            "decision: name the branch or cancel the row",
        )
    if len(attempts) >= MAX_ATTEMPTS:
        models = ", ".join(str(a.get("model")) for a in attempts)
        return _out(
            EXHAUSTED,
            "author_gap_exhausted",
            OWNER_ORCHESTRATOR,
            f"{len(attempts)} doctor fix(es) ({models}) did not clear {objection['ran_as']}'s request on "
            f"{tip[:12]}; decision: name a fixer model, take it by hand, or cancel the row",
        )
    if on_head:
        # A fix was dispatched for THIS head and finished without moving it
        # (nothing delivered, or not adopted): the next attempt climbs.
        pass
    verdict_at = float(objection.get("ended_at") or 0)
    if not on_head and not facts.get("grind_gave_up") and now - verdict_at < GRACE_SEC:
        return _out(
            GRIND_GRACE,
            "request_changes",
            OWNER_DOCTOR,
            f"strong request for changes by {objection['ran_as']}: the grind fixes in place "
            f"(the doctor takes it after {int(GRACE_SEC // 60)} min)",
        )
    avoid = {*objection["families"]}
    pick = pick_fixer(len(attempts) + 1, facts.get("routing") or {}, avoid_families=avoid)
    if pick is None:
        why = ladder_reasons(len(attempts) + 1, facts.get("routing") or {}, avoid_families=avoid)
        since = ledger.get("no_fixer_since")
        waited = now - float(since) if isinstance(since, (int, float)) and not isinstance(since, bool) else 0.0
        if waited > NO_FIXER_SEC:
            return _out(
                NO_FIXER,
                "no_fixer_available",
                OWNER_ORCHESTRATOR,
                f"no fixer for {waited / 3600.0:.1f}h after {len(attempts)} doctor fix(es) on {tip[:12]} ({why}); "
                f"decision: {_DECISIONS['no_fixer_available']}",
            )
        return _out(
            NO_FIXER,
            "request_changes",
            OWNER_DOCTOR,
            f"no fixer usable now for fix {len(attempts) + 1}/{MAX_ATTEMPTS} ({why}); retried every sweep, the "
            f"orchestrator decides after {NO_FIXER_SEC / 3600.0:.0f}h",
        )
    rung, model = pick
    valve = facts.get("valve") or {}
    if int(valve.get("open") or 0) >= max_open() or int(valve.get("today") or 0) >= DAILY_MAX:
        return _out(
            CAPPED,
            "request_changes",
            OWNER_DOCTOR,
            f"fix {len(attempts) + 1}/{MAX_ATTEMPTS} on {model} waits: {valve.get('open')}/{max_open()} open, "
            f"{valve.get('today')}/{DAILY_MAX} today",
        )
    attempt = len(attempts) + 1
    spec = fix_spec(row, objection, model, attempt)
    return _out(
        DISPATCH,
        "request_changes",
        OWNER_DOCTOR,
        f"doctor fix {attempt}/{MAX_ATTEMPTS} on {model} (rung {rung + 1}) for {len(objection['brief_findings'])} "
        f"finding(s) of {objection['ran_as']} on {tip[:12]}",
        spec=spec,
        model=model,
        rung=rung,
        attempt=attempt,
    )


def _plan_marker(row: dict[str, Any], marker: dict[str, Any], facts: dict[str, Any]) -> dict[str, Any]:
    """An orchestrator ``superseded_by`` marker: cancel with evidence when it names a real row of the repo."""
    target = facts.get("marker_target")
    jid = str(row.get("id") or "")
    named = str(marker.get("job") or marker.get("job_id") or "")
    why = str(marker.get("reason") or "").strip()
    if not named or not isinstance(target, dict) or str(target.get("id") or "") == jid:
        return _out(
            MARKER_INVALID,
            "superseded_marker_invalid",
            OWNER_ORCHESTRATOR,
            f"superseded_by marker names {named or 'no job'}, which the bus does not hold for this repo; fix the marker",
        )
    if dr.row_repo(target) != dr.row_repo(row):
        return _out(
            MARKER_INVALID,
            "superseded_marker_invalid",
            OWNER_ORCHESTRATOR,
            f"superseded_by marker names {named} in another repo ({dr.row_repo(target)}); fix the marker",
        )
    return _out(
        SUPERSEDE,
        "superseded",
        OWNER_DOCTOR,
        f"superseded: the orchestrator marked this row superseded by {named} ({target.get('status')}, "
        f"{target.get('head_branch')}){': ' + why if why else ''}",
        evidence={
            "settled_by": "doctor",
            "rule": "superseded_by_marker",
            "superseded_by": named,
            "superseded_by_status": target.get("status"),
            "superseded_by_branch": target.get("head_branch"),
            "marker": marker,
        },
    )


def _plan_verify(row: dict[str, Any], facts: dict[str, Any]) -> dict[str, Any]:
    """Settle a finished verify row the doctor asked for whose answer is now classified."""
    if str(row.get("status") or "") not in ("needs-review", "failed"):
        return _out(NONE, "", "", "verify row not finished")
    parent = facts.get("verify_parent")
    if not isinstance(parent, dict) or str(parent.get("status") or "") != "needs-review":
        return _out(NONE, "", "", "parent gone or settled: the orphan settle owns it")
    res = dr.result_dict(row)
    summary = str(res.get("summary") or "").strip()
    repo = str(res.get("repo") or row.get("repo") or "")
    kind, why = verification.kind_for(repo)
    tip = str(res.get("tip") or "")
    if summary == "no suite known" and kind == verification.NONE:
        return _out(
            SETTLE_VERIFY,
            "verify_not_applicable",
            OWNER_DOCTOR,
            f"verify of {tip[:12]}: {repo} is verification kind none ({why}); gates recorded not applicable, "
            "record kept",
        )
    if summary == "no suite known" and kind and kind != verification.NONE:
        # Answered before the repo had a suite (live 2026-11-03, 01a19873:
        # ncz-screensavers was missing from the verifier's table). The repo has
        # one now, so the gates are asked for ONCE more on the same tip.
        return _out(
            SETTLE_VERIFY,
            "verify_suite_added",
            OWNER_DOCTOR,
            f"verify of {tip[:12]}: answered 'no suite known' before {repo} had a suite ({kind}); record kept, "
            "the gates are asked for once more",
            reset_tip=tip,
            parent=str(parent.get("id") or ""),
        )
    if summary == "base run incomplete":
        return _out(
            SETTLE_VERIFY,
            "verify_base_incomplete",
            OWNER_DOCTOR,
            f"verify of {tip[:12]}: the base suite aborted at collection ({str(res.get('detail') or '')[:120]}); the "
            "verifier now continues past collection errors; record kept, the gates are asked for once more",
            reset_tip=tip,
            parent=str(parent.get("id") or ""),
        )
    return _out(NONE, "", "", f"verify answer {summary or '?'} is not classified here")


def enforce_age(
    nxt: dict[str, Any] | None, row: dict[str, Any], ledger: dict[str, Any], *, now: float
) -> dict[str, Any] | None:
    """Part F: a row waiting on author/doctor past ``MAX_AGE_SEC`` with no action becomes the orchestrator's."""
    if not isinstance(nxt, dict) or nxt.get("owner") not in WAITING:
        return nxt
    since = nxt.get("since")
    if not isinstance(since, (int, float)) or isinstance(since, bool) or since < 1e9:
        return nxt
    if now - float(since) <= MAX_AGE_SEC or now - last_action_at(row, ledger) <= MAX_AGE_SEC:
        return nxt
    return decision_needed(nxt, hours=(now - float(since)) / 3600.0)


def progress_at(row: dict[str, Any], ledger: dict[str, Any]) -> float | None:
    """When the row last moved: its head first seen by the doctor, a strong verdict on that head, an adoption.

    None when the doctor has not seen the current head yet (the clock starts
    at the first sight, so a deploy never escalates the whole board at once)."""
    from hive.workers import doctor_closure

    tip = dr.delivered_head(row)
    seen = ledger.get("progress") if isinstance(ledger.get("progress"), dict) else {}
    if not tip or not review_verdict.same_sha(str(seen.get("head") or ""), tip):
        return None
    stamps = [float(seen.get("at") or 0)]
    sr = doctor_closure.review_state_of(row).get(doctor_closure.STRONG_REVIEW_KEY)
    if isinstance(sr, dict) and review_verdict.same_sha(str(sr.get("head") or ""), tip):
        at = sr.get("verdict_at")
        if isinstance(at, (int, float)) and not isinstance(at, bool):
            stamps.append(float(at))
    for entry in dr.result_dict(row).get(ADOPTED_FIELD) or []:
        if isinstance(entry, dict) and isinstance(entry.get("at"), (int, float)):
            stamps.append(float(entry["at"]))
    return max(stamps)


def enforce_progress(
    nxt: dict[str, Any] | None, row: dict[str, Any], ledger: dict[str, Any], *, now: float
) -> dict[str, Any] | None:
    """A row waiting on author/doctor whose head has not moved for ``NO_PROGRESS_SEC`` is a human's decision.

    Nothing RUNNING on it (``WORKING_REASONS``): a fix or a review in flight is
    the doctor working. The reason is kept; the owner becomes the orchestrator
    and the action ends with ``decision: ...``."""
    if not isinstance(nxt, dict) or nxt.get("owner") not in WAITING or nxt.get("reason") in WORKING_REASONS:
        return nxt
    moved = progress_at(row, ledger)
    if moved is None or now - moved <= NO_PROGRESS_SEC:
        return nxt
    reason = str(nxt.get("reason") or "waiting")
    ask = _DECISIONS.get(reason, _DECISIONS["waiting"])
    tip = dr.delivered_head(row)
    action = (
        f"{reason} with no progress on {tip[:12]} for {(now - moved) / 3600.0:.1f}h "
        f"({str(nxt.get('action') or '')[:160]}); decision: {ask}"
    )
    return {**nxt, "owner": OWNER_ORCHESTRATOR, "action": action}


# ── The runner (bus and git through injected callables) ─────────────────────


class Runner:
    """Executes :func:`plan` decisions for one sweep. ``doctor.py`` injects the I/O.

    ``children(row)``, ``reviews(row)``, ``descends(row, old, new) -> bool|None``,
    ``job_lookup(id)``, ``patch_result(row, updates) -> bool`` (the closure's
    compare-and-set PATCH), ``submit(spec) -> (code, resp)``,
    ``cancel(id, fields, reason, expected) -> (code, resp)`` (one admin
    reclassify with ``expected_result_fields``), ``reclassify(id, status,
    reason, override, override_reason)``, ``routing() -> {minimax,
    deepseek_peak, codex}``, ``grind_gave_up(row) -> bool``."""

    def __init__(
        self,
        *,
        state: Any,
        children: Callable[[dict], list[dict]],
        reviews: Callable[[dict], list[dict]],
        descends: Callable[[dict, str, str], bool | None],
        job_lookup: Callable[[str], dict | None],
        patch_result: Callable[[dict, dict], bool],
        submit: Callable[[dict], tuple[int, Any]],
        cancel: Callable[[str, dict, str, dict], tuple[int, Any]],
        reclassify: Callable[[str, str, str, bool, str], tuple[int, Any]],
        routing: Callable[[], dict[str, Any]],
        grind_gave_up: Callable[[dict], bool] | None = None,
        now: float | None = None,
        dry_run: bool = False,
    ) -> None:
        self.state = state
        self.children = children
        self.reviews = reviews
        self.descends = descends
        self.job_lookup = job_lookup
        self.patch_result = patch_result
        self.submit = submit
        self.cancel = cancel
        self.reclassify = reclassify
        self._routing_fn = routing
        self._routing: dict[str, Any] | None = None
        self.grind_gave_up = grind_gave_up or (lambda _row: False)
        self.now = time.time() if now is None else float(now)
        self.dry_run = bool(dry_run) or DRY_RUN or dr.DRY_RUN
        self.summary: dict[str, Any] = {"actions": {}, "plans": {}, "errors": 0}
        self._kids: dict[str, list[dict]] = {}

    # -- facts ---------------------------------------------------------------

    def routing(self) -> dict[str, Any]:
        if self._routing is None:
            try:
                got = dict(self._routing_fn() or {})
            except Exception as exc:  # noqa: BLE001 -- unknown routing: local rung only
                log.warning("author_gap: routing facts unreadable: %s", exc)
                got = {"minimax": "unknown", "deepseek_peak": True}
            got["codex"] = bool(got.get("codex")) and CODEX_ENABLED
            self._routing = got
        return self._routing

    def ledger(self, jid: str) -> dict[str, Any]:
        raw = self.state.value(ledger_key(jid), None) if hasattr(self.state, "value") else None
        return dict(raw) if isinstance(raw, dict) else {}

    def _children(self, row: dict) -> list[dict]:
        jid = str(row.get("id") or "")
        if jid not in self._kids:
            self._kids[jid] = list(self.children(row) or [])
        return self._kids[jid]

    def open_fixes(self) -> dict[str, Any]:
        raw = self.state.value(OPEN_KEY, None)
        live = {}
        for job_id, entry in (raw or {}).items() if isinstance(raw, dict) else []:
            if isinstance(entry, dict) and self.now - float(entry.get("at") or 0) < OPEN_TTL_SEC:
                live[job_id] = entry
        return live

    def valve(self) -> dict[str, int]:
        day = self.state.value(day_key(self.now), None)
        return {"open": len(self.open_fixes()), "today": int((day or {}).get("n") or 0) if isinstance(day, dict) else 0}

    def facts(self, row: dict, *, closure: str, nxt: dict | None) -> dict[str, Any]:
        jid = str(row.get("id") or "")
        kind = str(row.get("kind") or "")
        out: dict[str, Any] = {"closure": closure, "next": nxt, "ledger": self.ledger(jid)}
        if kind.startswith("verify:"):
            parent_id = str(row.get("parent_job_id") or "")
            out["verify_parent"] = self.job_lookup(parent_id) if parent_id else None
            return out
        marker = dr.result_dict(row).get(MARKER_FIELD)
        if isinstance(marker, dict) and marker:
            named = str(marker.get("job") or marker.get("job_id") or "")
            out["marker_target"] = self.job_lookup(named) if named else None
            return out
        kids = self._children(row)
        out["children"] = kids
        tip = dr.delivered_head(row)
        descends: dict[str, bool | None] = {}
        for child in fix_children(row, kids):
            head = dr.delivered_head(child)
            if str(child.get("status") or "") in _DELIVERED and _is_full_sha(head) and head != tip:
                try:
                    descends[head] = self.descends(row, tip, head)
                except Exception as exc:  # noqa: BLE001 -- unknown is never "descends"
                    log.warning("author_gap: descent %s..%s unreadable: %s", tip[:12], head[:12], exc)
                    descends[head] = None
        out["descends"] = descends
        if closure == "strong_request_changes":
            out["reviews"] = self.reviews(row)
            out["routing"] = self.routing()
            out["valve"] = self.valve()
            out["open"] = self.open_fixes()
            out["grind_gave_up"] = bool(self.grind_gave_up(row))
        return out

    # -- execution -----------------------------------------------------------

    def _event(self, row: dict, decision: dict, status: str, error: str = "") -> None:
        word = decision["action"]
        self.summary["actions"][word] = self.summary["actions"].get(word, 0) + 1
        self.summary["plans"][str(row.get("id") or "")] = {
            "action": word,
            "status": status,
            "detail": decision.get("detail"),
        }
        log.info(
            json.dumps(
                {
                    "event": "doctor.remediation",
                    "cause": "author_gap",
                    "job_id": row.get("id"),
                    "status": status,
                    "detail": word,
                    "reason": decision.get("detail"),
                    "error": error or None,
                    "dry_run": self.dry_run,
                },
                sort_keys=True,
            )
        )

    def _record(self, jid: str, **change: Any) -> None:
        ledger = self.ledger(jid)
        if "attempt" in change:
            ledger["attempts"] = [*(ledger.get("attempts") or []), change.pop("attempt")]
        ledger.update(change)
        ledger["last_action_at"] = self.now
        self.state.set_value(ledger_key(jid), ledger, ttl=dr.MARK_TTL_SEC)

    @staticmethod
    def candidate(row: dict) -> bool:
        """Cheap: a row :func:`plan` can act on (a needs-review work row, or a finished verify row)."""
        from hive.workers import doctor_closure

        if not isinstance(row, dict) or doctor_closure.is_lane_b(row):
            return False
        kind, status = str(row.get("kind") or ""), str(row.get("status") or "")
        if kind.startswith("verify:"):
            return status in ("needs-review", "failed") and bool(row.get("parent_job_id"))
        return status == "needs-review" and not doctor_closure.is_report(row)

    def pre(self, row: dict, *, closure: str = "") -> dict | None:
        """Before the review: adoption, a superseded marker, a verify settle. Returns the decision acted on."""
        if not ENABLED or not self.candidate(row):
            return None
        decision = plan(row, self.facts(row, closure=closure, nxt=None), now=self.now)
        if decision["action"] not in (ADOPT, SUPERSEDE, MARKER_INVALID, SETTLE_VERIFY):
            return None
        return self._execute(row, decision)

    def post(self, row: dict, *, closure: str, nxt: dict | None) -> dict | None:
        """After the closure's decision: the request-changes and too_large paths.

        Returns the doctor_next to write (``nxt`` unchanged when nothing applies;
        the caller stamps ``since`` and then applies :meth:`age`)."""
        if not ENABLED or str(row.get("kind") or "").startswith("verify:") or not self.candidate(row):
            return nxt
        decision = plan(row, self.facts(row, closure=closure, nxt=nxt), now=self.now)
        if decision["action"] in (ADOPT, SUPERSEDE, MARKER_INVALID, SETTLE_VERIFY, NONE):
            return nxt
        new = {"reason": decision["reason"], "action": decision["detail"], "owner": decision["owner"]}
        self._note_no_fixer(row, decision)
        if decision["action"] != DISPATCH:
            # A standing decision (grace, in flight, capped, split_required, ...)
            # is logged once, when it first differs from what the row says.
            stored = dr.result_dict(row).get("doctor_next")
            if not (isinstance(stored, dict) and all(stored.get(k) == new[k] for k in new)):
                self._event(row, decision, "noted")
            return new
        acted = self._execute(row, decision)
        return nxt if acted is None else new

    def _note_no_fixer(self, row: dict, decision: dict) -> None:
        """Stamp the first sweep that found no fixer (kept until a fix is dispatched); never in a dry run."""
        if self.dry_run:
            return
        jid = str(row.get("id") or "")
        ledger = self.ledger(jid)
        if decision["action"] == NO_FIXER and not isinstance(ledger.get("no_fixer_since"), (int, float)):
            ledger["no_fixer_since"] = self.now
            self.state.set_value(ledger_key(jid), ledger, ttl=dr.MARK_TTL_SEC)
        elif decision["action"] == DISPATCH and "no_fixer_since" in ledger:
            ledger.pop("no_fixer_since")
            self.state.set_value(ledger_key(jid), ledger, ttl=dr.MARK_TTL_SEC)

    def _progress_ledger(self, row: dict) -> dict:
        """The row's ledger with ``progress`` = the head first seen (recorded when it changes; never in a dry run)."""
        jid = str(row.get("id") or "")
        ledger = self.ledger(jid)
        tip = dr.delivered_head(row)
        seen = ledger.get("progress") if isinstance(ledger.get("progress"), dict) else {}
        if tip and not review_verdict.same_sha(str(seen.get("head") or ""), tip):
            ledger["progress"] = {"head": tip, "at": self.now}
            if not self.dry_run:
                self.state.set_value(ledger_key(jid), ledger, ttl=dr.MARK_TTL_SEC)
        return ledger

    def age(self, row: dict, nxt: dict | None) -> dict | None:
        """Part F on the final doctor_next (``since`` already stamped), then the no-progress rule."""
        if not ENABLED or not self.candidate(row) or str(row.get("kind") or "").startswith("verify:"):
            return nxt  # report and failed rows are never written; their age stays the SLO's
        ledger = self._progress_ledger(row)
        out = enforce_age(nxt, row, ledger, now=self.now)
        if out is nxt:
            out = enforce_progress(nxt, row, ledger, now=self.now)
        if out is not nxt:
            self.summary["actions"][DECISION_NEEDED] = self.summary["actions"].get(DECISION_NEEDED, 0) + 1
            self.summary["plans"][str(row.get("id") or "")] = {
                "action": DECISION_NEEDED,
                "status": "noted",
                "detail": out.get("action"),
            }
        return out

    def _execute(self, row: dict, decision: dict) -> dict | None:
        jid = str(row.get("id") or "")
        action = decision["action"]
        try:
            if action == ADOPT:
                return self._adopt(row, decision)
            if action == SUPERSEDE:
                return self._supersede(row, decision)
            if action == SETTLE_VERIFY:
                return self._settle_verify(row, decision)
            if action == DISPATCH:
                return self._dispatch(row, decision)
            self._event(row, decision, "noted")
            return decision
        except Exception as exc:  # noqa: BLE001 -- one row never stops the sweep
            self.summary["errors"] += 1
            log.error("author_gap: %s on %s failed: %s", action, jid[:12], exc)
            self._event(row, decision, "failed", str(exc)[:200])
            return None

    def _adopt(self, row: dict, decision: dict) -> dict | None:
        if not ADOPT_ENABLED:
            return None
        if self.dry_run:
            self._event(row, decision, "would_apply")
            return decision
        updates = adoption_updates(row, decision["adopt"], now=self.now)
        if not self.patch_result(row, updates):
            self._event(row, decision, "refused", "row changed or PATCH refused (compare-and-set)")
            return None
        row["result"] = {**dr.result_dict(row), **updates}
        self._record(str(row.get("id") or ""), adopted=decision["adopt"])
        self._event(row, decision, "applied")
        return decision

    def _supersede(self, row: dict, decision: dict) -> dict | None:
        if not SUPERSEDE_ENABLED:
            return None
        if self.dry_run:
            self._event(row, decision, "would_apply")
            return decision
        res = dr.result_dict(row)
        expected = {
            "head_sha": res.get("head_sha"),
            "commits": res.get("commits"),
            "review_state": res.get("review_state"),
            MARKER_FIELD: res.get(MARKER_FIELD),
        }
        fields = {EVIDENCE_FIELD: {**decision["evidence"], "at": self.now}}
        code, resp = self.cancel(str(row.get("id")), fields, decision["detail"], expected)
        if code not in (200, 201, 204) or dr._refusal(resp, str(row.get("id"))):
            self._event(row, decision, "refused", f"http={code}")
            return None
        self._event(row, decision, "applied")
        return {**decision, "settled": True}

    def _settle_verify(self, row: dict, decision: dict) -> dict | None:
        if not SETTLE_VERIFY_ENABLED:
            return None
        jid = str(row.get("id") or "")
        if self.dry_run:
            self._event(row, decision, "would_apply")
            return decision
        code, resp = self.reclassify(jid, "cancelled", decision["detail"], False, "")
        if code not in (200, 201, 204) or not isinstance(resp, dict) or jid not in (resp.get("ok") or []):
            self._event(row, decision, "refused", f"http={code}")
            return None
        if decision.get("reset_tip") and decision.get("parent"):
            # Ask once more on the fixed verifier: clear the parent's (tip)
            # marker at most ONCE per (parent, tip).
            parent, tip = decision["parent"], decision["reset_tip"]
            flag = f"{KEY_PREFIX}:verify_reset:{parent}:{tip[:12]}"
            if not isinstance(self.state.value(flag, None), dict):
                # A fresh request under a NEW idempotency key (the old keys
                # would hand back the settled jobs), with its own retry budget.
                self.state.set_value(
                    dr.verify_marker_key(parent, tip),
                    {"unreadable": True, "attempt": 1, "status": "reset", "key_suffix": "reset1", "at": self.now},
                    ttl=dr.MARK_TTL_SEC,
                )
                self.state.set_value(flag, {"at": self.now, "verify": jid}, ttl=dr.MARK_TTL_SEC)
        self._event(row, decision, "applied")
        return {**decision, "settled": True}

    def _dispatch(self, row: dict, decision: dict) -> dict | None:
        jid = str(row.get("id") or "")
        if not DISPATCH_ENABLED:
            return None
        if self.dry_run:
            self._event(row, decision, "would_apply")
            return decision
        if not dr.state_durable(self.state):
            self._event(row, decision, "refused", dr.DURABLE_STATE_UNAVAILABLE)
            return None
        valve = self.valve()  # re-read: an earlier row of this sweep may have taken the last slot
        if valve["open"] >= max_open() or valve["today"] >= DAILY_MAX:
            self._event(row, decision, "capped")
            return None
        # Reserve BEFORE the submit: a crash after it still counts the job.
        self.state.set_value(day_key(self.now), {"n": valve["today"] + 1}, ttl=3 * 86400.0)
        code, resp = self.submit(decision["spec"])
        new_id = resp.get("id") if isinstance(resp, dict) else None
        if code not in (200, 201) or not new_id:
            self._event(row, decision, "failed", f"submit http={code}")
            return None
        open_now = self.open_fixes()
        open_now[str(new_id)] = {"row": jid, "at": self.now}
        self.state.set_value(OPEN_KEY, open_now, ttl=dr.MARK_TTL_SEC)
        self._record(
            jid,
            attempt={
                "head": dr.delivered_head(row),
                "model": decision["model"],
                "rung": decision["rung"],
                "job_id": str(new_id),
                "at": self.now,
            },
        )
        self._event(row, decision, "applied")
        return decision

    def release_finished(self) -> int:
        """Free the valve slot of every dispatched fix that is no longer in flight."""
        open_now = self.open_fixes()
        kept = {}
        for job_id, entry in open_now.items():
            try:
                job = self.job_lookup(job_id)
            except Exception:  # noqa: BLE001 -- unreadable: keep holding the slot
                kept[job_id] = entry
                continue
            if isinstance(job, dict) and str(job.get("status") or "") in _IN_FLIGHT:
                kept[job_id] = entry
        if len(kept) != len(open_now) and not self.dry_run:
            self.state.set_value(OPEN_KEY, kept, ttl=dr.MARK_TTL_SEC)
        return len(open_now) - len(kept)


def fixer_models(state: Any, job_id: str) -> list[str]:
    """Every model this module dispatched a fix on for the row (their families never approve it)."""
    raw = state.value(ledger_key(job_id), None) if hasattr(state, "value") else None
    attempts = raw.get("attempts") if isinstance(raw, dict) else None
    return [str(a.get("model")) for a in attempts or [] if isinstance(a, dict) and a.get("model")]


def author_gap_open(state: Any, row: dict[str, Any]) -> bool:
    """Whether this module has a fix in flight for the row's CURRENT head (the grind then waits)."""
    raw = state.value(ledger_key(str(row.get("id") or "")), None) if hasattr(state, "value") else None
    attempts = [a for a in (raw or {}).get("attempts") or [] if isinstance(a, dict)] if isinstance(raw, dict) else []
    if not attempts:
        return False
    last = attempts[-1]
    open_now = state.value(OPEN_KEY, None)
    return (
        isinstance(open_now, dict)
        and str(last.get("job_id") or "") in open_now
        and review_verdict.same_sha(str(last.get("head") or ""), dr.delivered_head(row))
    )
