"""Why each Triage Queue row is there and what happens next (operator 2026-11-03).

The dashboard's Triage Queue lists the needs-review, failed and dead-letter
rows. The doctor already writes ``result.doctor_next = {reason, action, owner,
since}`` onto the rows it handles; this module turns that (plus the row's
``review_state`` and status) into ONE display category per row, so the browser
renders a category instead of re-deriving the doctor's rules in JavaScript.

Categories (``category``; ``state`` refines it):

* ``new`` -- first review pending: the row arrived and nothing has reviewed it.
* ``re_review`` -- a second or later review: the reviewer was rotated, failed,
  truncated, was unavailable or busy, a fix was adopted, or the head moved.
* ``reviewing`` -- a review job for the row is in flight now (2026-11-06).
* ``code_change`` -- a reviewer asked for changes; ``state`` is
  ``fix_in_flight`` (a fixer is working, ``model`` names it),
  ``fix_waiting`` (waiting for a fixer) or ``fix_exhausted`` (fixer attempts
  spent, the change must be split, or no branch to fix: a person decides).
* ``merge_ready`` -- verified; the merge pass merges it next.
* ``verifying`` -- approved; gates / approval record being written.
* ``stale_base`` -- the head no longer merges into its target (rebase).
* ``failed`` -- the job failed; the doctor's remediation requeues it.
* ``owner_wait`` -- lane B, an upstream-PR queue, or an operator decision.
* ``report`` -- a review/verify/triage report row: settles with its parent.
* ``other`` -- the doctor is settling the row (superseded, obsolete, ...).

``needs_human`` is set whenever the doctor names the operator or the
orchestrator as the next owner (or a row is dead-lettered), whatever the
category, so "who acts next" never depends on colour alone.

Flow state (operator 2026-11-07, :mod:`hive.cp.flow_state`): when the caller
passes the row's ``flow`` (waiting | active | stuck | needs_you, with reason,
SLA, due time, owner loop, next action and since), it is added as
``flow_state`` and ``flow``, ``needs_human`` means exactly "the decision logic
escalated it to a named person with a deadline" (lane B keeps its own flag),
and the retired doctor's scenario note (``result.triage``) no longer decides
the category: a resolved note is ignored, and a row the control plane holds in
a lifecycle state takes that state's category (an S1/S6 "needs a person" row
that the reviewer loop owns is a review, not a person's wait).
``HIVE_FLOW_STATE=off`` (no ``flow`` passed) keeps the old classification.

Pure functions over row dicts: no I/O, every string cleaned and bounded with
:func:`hive.core.live_status.clean_text` (control characters out, tokens
redacted).
"""

from __future__ import annotations

import re
from typing import Any

from hive.core.live_status import _result_of, clean_text

SCHEMA_VERSION = 1

NEW = "new"
RE_REVIEW = "re_review"
REVIEWING = "reviewing"
CODE_CHANGE = "code_change"
MERGE_READY = "merge_ready"
VERIFYING = "verifying"
STALE_BASE = "stale_base"
FAILED = "failed"
OWNER_WAIT = "owner_wait"
#: the owner's lane (RiskyEats, etlantis, calliope): its own category, never "waiting on a person" (operator
#: 2026-11-11: graeae-hive lost-push rows showed as lane B under the shared label and icon)
LANE_B = "lane_b"
UPSTREAM = "upstream"
REPORT = "report"
OTHER = "other"

FIX_IN_FLIGHT = "fix_in_flight"
FIX_WAITING = "fix_waiting"
FIX_EXHAUSTED = "fix_exhausted"

#: Display order of the filter chips and the legend; the text the legend shows.
CATEGORIES: tuple[dict[str, str], ...] = (
    {
        "key": NEW,
        "label": "WAITING FOR REVIEW",
        "icon": "+",
        "desc": "no reviewer has looked at this head yet: the reviewer loop submits a review next",
    },
    {
        "key": RE_REVIEW,
        "label": "REVIEW AGAIN",
        "icon": "↻",
        "desc": "an earlier review did not settle it (reviewer failed, was busy or the code changed): the reviewer loop reviews again",
    },
    {
        "key": REVIEWING,
        "label": "REVIEWING",
        "icon": "◔",
        "desc": "a review job is running for this head now; the row settles when its verdict lands",
    },
    {
        "key": CODE_CHANGE,
        "label": "FIX IN PROGRESS",
        "icon": "✎",
        "desc": "reviewer asked for changes: fix in flight (solid), waiting for a fixer (dashed), "
        "fixer attempts exhausted (hatched, needs a person)",
    },
    {
        "key": MERGE_READY,
        "label": "READY TO MERGE",
        "icon": "✓",
        "desc": "approved and verified: the merge train merges it next",
    },
    {
        "key": VERIFYING,
        "label": "CHECKING",
        "icon": "…",
        "desc": "approved: the verifier is checking gates and the approval record",
    },
    {
        "key": STALE_BASE,
        "label": "NEEDS REBASE",
        "icon": "⇅",
        "desc": "does not merge into its target branch: it needs a rebase",
    },
    {
        "key": FAILED,
        "label": "FAILED",
        "icon": "!",
        "desc": "the job failed: the disposition loop requeues it elsewhere or escalates to a person",
    },
    {
        "key": UPSTREAM,
        "label": "UPSTREAM PR",
        "icon": "↗",
        "desc": "filed upstream: out of the queue until upstream asks for rework",
    },
    {
        "key": OWNER_WAIT,
        "label": "WAITING ON A PERSON",
        "icon": "⏸",
        "desc": "an operator decision or the upstream PR queue: no loop moves it",
    },
    {
        "key": LANE_B,
        "label": "LANE B",
        "icon": "‖",
        "desc": "RiskyEats, etlantis and calliope rows: the owner's own lane, no loop acts on it",
    },
    {"key": REPORT, "label": "REPORT", "icon": "≡", "desc": "review/verify/triage report: settles with its parent"},
    {"key": OTHER, "label": "SETTLING", "icon": "·", "desc": "a loop is re-evaluating the row: no action needed yet"},
)
_LABEL = {c["key"]: c["label"] for c in CATEGORIES}

HUMAN_OWNERS = frozenset({"operator", "orchestrator"})

#: Review-path reasons: NEW on the first pass, RE-REVIEW afterwards.
_REVIEW_PENDING = {
    "review_in_flight": "review running",
    "review_queue": "in review queue",
    "awaiting_strong_review": "strong review running",
    "strong_review_capped": "review queued (route capped)",
    "strong_review_submit_failed": "review resubmitting",
    "would_direct_review": "review planned",
    "direct_review_started": "strong review running",
    "waiting": "doctor re-evaluates",
}
#: Review-path reasons that are always a repeat attempt.
_REVIEW_RETRY = {
    "strong_review_failed": "reviewer failed",
    "strong_review_truncated": "reviewer truncated",
    "strong_review_cooldown": "reviewers cooling down",
    "strong_review_waiting": "reviewer route busy",
    "all_reviewers_unavailable": "reviewers unavailable",
    "no_strong_reviewer": "no reviewer route",
    "strong_review_exhausted": "reviewers exhausted",
    "fix_delivered": "fix adopted, re-review",
}
_FIX_WAITING = {
    "request_changes": "waiting for a fixer",
    "gates_failed": "gates failed, waiting for a fixer",
    "grind_grace": "waiting for the grind fix",
    "no_fixer_available": "no fixer available",
    "dispatch_capped": "fix queued (capped)",
}
_FIX_EXHAUSTED = {
    "author_gap_exhausted": "fixer attempts exhausted",
    "split_required": "split required",
    "too_large": "too large: split required",
}
_VERIFYING = {
    "strong_approved": "recording approval",
    "green_recorded": "green recorded, quorum review",
    "verify_base_incomplete": "verify base incomplete",
    "verify_not_applicable": "verify not applicable",
    "verify_unreadable": "verify unreadable",
}
_OWNER_WAIT = {
    "upstream_pr_queue": "upstream PR queue",
    "triage_report": "auto-triage escalation",
    "decision_needed": "operator decision",
    "empty_delivery_exhausted": "author delivered nothing",
    "nothing_delivered": "author delivered nothing",
}

_REPORT_PREFIXES = ("review:", "verify:", "triage:")
_FIXER_PAREN = re.compile(r"\(([^()]*)\)")
_FIXES_LIST = re.compile(r"fix\(es\)\s*\(([^()]*)\)")


def _num(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value)


def _int(value: Any) -> int | None:
    got = _num(value)
    return int(got) if got is not None else None


def row_started_at(row: dict[str, Any]) -> float | None:
    """The row's creation time: the doctor's own rule (UUIDv7 id, else its oldest time field)."""
    from hive.workers.doctor_closure import row_started_at as started

    return started(row)


def _lane_b(row: dict[str, Any]) -> bool:
    from hive.workers.doctor_decline_paths import lane_b_row

    return lane_b_row(row)


def _is_report(row: dict[str, Any]) -> bool:
    return str(row.get("kind") or "").startswith(_REPORT_PREFIXES)


def _tried(sr: dict[str, Any]) -> list[dict[str, str]]:
    out = []
    for t in sr.get("tried") or []:
        if not isinstance(t, dict):
            continue
        model = clean_text(t.get("ran_as") or t.get("model_id") or "", 60)
        if model:
            out.append({"model": model, "failure": clean_text(t.get("failure") or "", 40)})
    return out[-3:]


def _fix_model(action: str) -> str:
    """The fixer named in a fix_in_flight action: ``fix <id> (<status>, <model>)`` / ``doctor fix <id> (<model>)``."""
    m = _FIXER_PAREN.search(action or "")
    if not m:
        return ""
    model = m.group(1).split(",")[-1].strip()
    return "" if model in ("", "unclaimed", "None") else model


def _review_is_repeat(rs: dict[str, Any], sr: dict[str, Any]) -> bool:
    """Whether a pending review is a second or later pass on this row."""
    if (_int(rs.get("attempt")) or 0) >= 2:
        return True
    if rs.get("last_failure") or rs.get("adopted_head") or rs.get("request_changes") or rs.get("rearm_count"):
        return True
    return bool(sr.get("tried"))


def _upstream_pr(res: dict[str, Any]) -> str | None:
    """The PR reference recorded on the row, when it was filed upstream."""
    pr = res.get("upstream_pr")
    if not isinstance(pr, dict):
        return None
    url = str(pr.get("url") or "").strip()
    if url:
        return url
    number = pr.get("number")
    repo = str(pr.get("repo") or "").strip()
    if number is not None and repo:
        return f"{repo}#{number}"
    return None


#: child job statuses that mean "work is happening for the parent now"
LIVE_CHILD_STATUSES = frozenset({"queued", "offered", "claimed", "running"})


def _child_model(child: dict[str, Any]) -> str:
    models = child.get("preferred_models")
    if isinstance(models, list) and models:
        return str(models[0])
    return str(child.get("claimed_model") or "")


#: lifecycle state -> (category, sub) for a row whose only annotation is the retired doctor's scenario note
_STATE_CATEGORY = {
    "awaiting_review": (NEW, "awaiting review (reviewer loop)"),
    "stale_approval": (RE_REVIEW, "re-review at the delivered head (reviewer loop)"),
    "blocked_infra": (RE_REVIEW, "review environment blocked (reviewer loop retries)"),
    "verifying": (VERIFYING, "verifier checks gates"),
    "merge_ready": (MERGE_READY, "waiting for the merge train"),
    "stale_base": (STALE_BASE, "needs a rebase"),
    "review_changes_requested": (CODE_CHANGE, "waiting for a fix round"),
    "empty_delivery_wip": (OTHER, "disposition verifies the WIP delivery"),
    "needs_human": (OWNER_WAIT, "escalated"),
}


def classify(
    row: dict[str, Any],
    *,
    now: float,
    live_child: dict[str, Any] | None = None,
    flow: dict[str, Any] | None = None,
    lifecycle_state: str | None = None,
) -> dict[str, Any]:
    """The display category of ONE triage row (see the module doc).

    ``live_child`` is a review or verify job of this row that is still in flight: the board shows the work
    that is happening (REVIEWING / CHECKING) instead of the legacy doctor's last word. ``flow`` is the row's
    :func:`hive.cp.flow_state.classify_flow` answer and ``lifecycle_state`` its control-plane state (both
    ``None`` with ``HIVE_FLOW_STATE=off``).
    """
    res = _result_of(row)
    status = str(row.get("status") or "")
    nxt = res.get("doctor_next") if isinstance(res.get("doctor_next"), dict) else {}
    reason = str(nxt.get("reason") or "")
    owner = str(nxt.get("owner") or "")
    action = str(nxt.get("action") or "")
    rs = res.get("review_state") if isinstance(res.get("review_state"), dict) else {}
    sr = rs.get("strong_review") if isinstance(rs.get("strong_review"), dict) else {}
    human = owner in HUMAN_OWNERS

    category, state, sub = OTHER, reason or "waiting", ""
    model, model_role = "", ""
    attempt, max_attempts = _int(rs.get("attempt")), _int(rs.get("max_attempts"))

    if _is_report(row):
        category, sub = REPORT, "settles with its parent"
    elif _lane_b(row):
        category, state, sub, human = LANE_B, "lane_b", "lane B owner", True
    elif _upstream_pr(res) is not None and status not in ("failed", "dead-letter"):
        # filed upstream: the queue is done with it until upstream asks for rework
        category, state, sub = UPSTREAM, "submitted_upstream", f"submitted upstream: {_upstream_pr(res)}"
    elif (
        isinstance(live_child, dict)
        and str(live_child.get("status") or "") in LIVE_CHILD_STATUSES
        and str(live_child.get("kind") or "").startswith(("review:", "verify:"))
    ):
        if str(live_child.get("kind") or "").startswith("review:"):
            category, state, sub = REVIEWING, "review_in_flight", "review in flight"
            model, model_role = clean_text(_child_model(live_child), 60), "reviewer"
        else:
            category, state, sub = VERIFYING, "verify_in_flight", "verify in flight: suites on base and head"
            model, model_role = clean_text(_child_model(live_child), 60), "verifier"
    elif status in ("failed", "dead-letter") and (not reason or reason == "failed"):
        category, state = FAILED, status
        attempt, max_attempts = _int(row.get("retry_count")), _int(row.get("max_retries"))
        if status == "dead-letter":
            sub, human = "dead-letter: retries spent", True
        elif attempt is not None and max_attempts is not None and attempt >= max_attempts:
            sub = "retries spent: doctor remediation decides"
        else:
            sub = "doctor remediation requeues"
        model, model_role = clean_text(row.get("claimed_model") or "", 60), "author"
    elif (
        flow is not None
        and not reason
        and isinstance(res.get("triage"), dict)
        and res["triage"].get("scenario")
        and (res["triage"].get("resolved") or lifecycle_state in _STATE_CATEGORY)
    ):
        # 2026-11-07: 31 of 34 'stuck' rows were S1/S6 "needs a person" notes of the retired doctor while the
        # control plane's loops owned them (reviewer, verifier, merge train decisions within the hour), and
        # 11 of them were already resolved. The note is history; the lifecycle state says what happens next.
        tri = res["triage"]
        scen = str(tri.get("scenario") or "")
        category, sub = _STATE_CATEGORY.get(lifecycle_state or "", (NEW, "awaiting review"))
        if category == NEW and _review_is_repeat(rs, sr):
            category = RE_REVIEW
        state = f"scenario_{scen}_resolved" if tri.get("resolved") else str(lifecycle_state or "awaiting_review")
        sub = (f"doctor {scen} resolved; " if tri.get("resolved") else f"doctor {scen} note superseded; ") + sub
        action = str(flow.get("next_action") or tri.get("next_action") or "")
        if category == CODE_CHANGE:
            state = FIX_WAITING
    elif not reason and isinstance(res.get("triage"), dict) and res["triage"].get("scenario"):
        # No doctor_next (the closure that writes it is off: HIVE_DOCTOR_REMEDIATE=0), but the scenario sweep
        # classified the row (2026-11-07: 11 of 20 needs-review rows read "not swept" while carrying this).
        tri = res["triage"]
        t_action, t_owner = str(tri.get("action") or ""), str(tri.get("owner") or "")
        state, action = f"scenario_{tri.get('scenario')}", str(tri.get("next_action") or tri.get("reason") or "")
        sub = f"doctor triage {tri.get('scenario')}: {t_action or 'decided'}"
        if t_action == "escalate" or t_owner in HUMAN_OWNERS:
            category, human = OWNER_WAIT, True
            sub += f" ({t_owner})" if t_owner else ""
        else:
            category = NEW
    elif not reason and str(rs.get("state") or "") == "awaiting_review":
        # The review queue owns the row (its review_state), the closure has not annotated it.
        category, state = NEW, "awaiting_review"
        last = str(rs.get("last_failure") or "")
        sub = "awaiting review" + (f" (last: {last})" if last else "")
        model, model_role = clean_text(rs.get("review_model") or "", 60), "reviewer"
    elif not reason:
        category, state, sub = NEW, "unswept", "doctor has not swept it yet"
    elif reason == "merge_ready":
        category, sub = MERGE_READY, "waiting for the merge pass"
    elif reason == "merge_pass_blocked_conflict":
        category, sub = STALE_BASE, "merge conflict"
    elif reason.startswith("merge_pass_blocked_"):
        category, sub = OWNER_WAIT, "merge pass blocked: " + reason[len("merge_pass_blocked_") :]
    elif reason in _VERIFYING:
        category, sub = VERIFYING, _VERIFYING[reason]
    elif reason in _REVIEW_RETRY or reason in _REVIEW_PENDING:
        repeat = reason in _REVIEW_RETRY or _review_is_repeat(rs, sr)
        category = RE_REVIEW if repeat else NEW
        sub = _REVIEW_RETRY.get(reason) or _REVIEW_PENDING[reason]
        model, model_role = clean_text(sr.get("model") or rs.get("review_model") or "", 60), "reviewer"
    elif reason in ("fix_in_flight", "continuation"):
        category, state = CODE_CHANGE, FIX_IN_FLIGHT
        sub = "fix in flight" if reason == "fix_in_flight" else "continuation running"
        model, model_role = clean_text(_fix_model(action), 60), "fixer"
    elif reason in _FIX_EXHAUSTED or (reason in _FIX_WAITING and human):
        category, state = CODE_CHANGE, FIX_EXHAUSTED
        sub = _FIX_EXHAUSTED.get(reason) or "needs a decision"
        listed = _FIXES_LIST.search(action)
        model, model_role = (clean_text(listed.group(1), 80), "fixers") if listed else ("", "")
    elif reason in _FIX_WAITING:
        category, state, sub = CODE_CHANGE, FIX_WAITING, _FIX_WAITING[reason]
    elif reason == "stale_base":
        category, sub = STALE_BASE, "rebase decision" if human else "rebase continuation"
    elif reason in ("empty_delivery", "not_pushed"):
        # a lost push or an empty delivery is rerun by the loops (disposition redo_same_branch / requeue): a retry,
        # never a person's wait, whoever the retired doctor named (2026-11-11)
        category, human = FAILED, False
        sub = "empty delivery: requeued" if reason == "empty_delivery" else "lost push: rerun on the same branch"
    elif reason in _OWNER_WAIT:
        category = OWNER_WAIT
        sub = _OWNER_WAIT.get(reason) or reason.replace("_", " ")
        human = True
    elif human:
        category, sub = OWNER_WAIT, reason.replace("_", " ")
    elif owner == "merge_pass":
        category, sub = MERGE_READY, reason.replace("_", " ")
    else:
        sub = reason.replace("_", " ")

    if category == OWNER_WAIT and reason in ("upstream_pr_queue", "triage_report"):
        human = False  # informational: the orchestrator's queue, not a decision (doctor_closure.INFORMATIONAL_REASONS)
    if status == "dead-letter":
        human = True
    if category not in (NEW, RE_REVIEW, CODE_CHANGE, FAILED):
        attempt = max_attempts = None  # a counter only where another attempt is what happens next

    if flow is not None:
        # NEEDS YOU is the decision logic's escalation only (a named person and a deadline); lane B keeps its flag
        human = flow.get("flow_state") == "needs_you" or (human and category == OWNER_WAIT and state == "lane_b")
    since = _num(nxt.get("since"))
    started = row_started_at(row)
    out = {
        "v": SCHEMA_VERSION,
        "category": category,
        "label": _LABEL[category],
        "state": clean_text(state, 48),
        "sub": clean_text(sub, 80),
        "reason": clean_text(reason, 48),
        "why": clean_text(action, 400),
        "owner": clean_text(owner, 24),
        "needs_human": bool(human),
        "attempt": attempt,
        "max_attempts": max_attempts,
        "model": model or None,
        "model_role": model_role or None,
        "tried": _tried(sr) if category in (NEW, RE_REVIEW) else [],
        "since": since,
        "in_state_sec": None if since is None else max(0.0, round(now - since, 1)),
        "started_at": started,
        "age_sec": None if started is None else max(0.0, round(now - started, 1)),
    }
    if flow is not None:
        out["flow_state"] = flow.get("flow_state")
        out["flow"] = {
            key: (clean_text(flow.get(key), 300) if isinstance(flow.get(key), str) else flow.get(key))
            for key in FLOW_FIELDS
        }
    return out


#: the flow fields every row carries (hive.cp.flow_state)
FLOW_FIELDS = (
    "flow_state",
    "reason",
    "sla_s",
    "due_at",
    "owner_loop",
    "next_action",
    "since",
    "human",
    "held_by",
    "closed_failure",
)


def triage_rows(
    rows: list[dict[str, Any]],
    *,
    now: float,
    children: dict[str, dict[str, Any]] | None = None,
    flows: dict[str, dict[str, Any]] | None = None,
    states: dict[str, str] | None = None,
) -> list[dict[str, Any]]:
    """Each row with its ``triage`` classification, oldest first.

    ``children``: parent id -> live child; ``flows``: job id -> flow (``None``: the kill switch is off);
    ``states``: job id -> lifecycle state.
    """
    out = []
    for row in rows or []:
        if isinstance(row, dict):
            jid = str(row.get("id") or "")
            child = (children or {}).get(jid)
            flow = (flows or {}).get(jid) or None  # a row the flow map does not name keeps the old classification
            state = (states or {}).get(jid)
            out.append({**row, "triage": classify(row, now=now, live_child=child, flow=flow, lifecycle_state=state)})
    out.sort(key=lambda r: (r["triage"]["started_at"] is None, r["triage"]["started_at"] or 0.0, str(r.get("id"))))
    return out


def counts(rows: list[dict[str, Any]]) -> dict[str, int]:
    """Rows per category, every category present (zero included) in display order."""
    out = {c["key"]: 0 for c in CATEGORIES}
    for row in rows:
        key = (row.get("triage") or {}).get("category")
        if key in out:
            out[key] += 1
    return out


def flow_counts(rows: list[dict[str, Any]]) -> dict[str, Any] | None:
    """Work items per flow state (``repo`` + branch root; reports excluded); ``None`` without flow fields."""
    from hive.cp.flow_state import item_counts

    if not any("flow_state" in (row.get("triage") or {}) for row in rows):
        return None
    return item_counts((row, (row.get("triage") or {}).get("flow")) for row in rows)
