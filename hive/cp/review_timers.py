"""Review timers and report disposition: the reviewer loop unsticks its own reviews.

Operator 2026-11-07: *"We need a timer on reviews to unstick them as part of the
review loop."* and *"why aren't reports being read and cleared?"*. Production
showed review children that went silent for hours: claimed by a worker that
died, parked in ``needs-review`` after the doctor's S1 requeue reached its cap,
or finished with a verdict nobody consumed because the parent had already
settled. Their parents stayed ``awaiting_review`` behind them. The rules here
are pure functions over the tick's bus job rows; the runner turns them into
decision rows and the live executor acts on them.

Three timers (the reviewer loop's):

* ``review_ttl_expired`` -- a ``review:``/``verify:`` child claimed (or parked
  in needs-review without a usable verdict) for longer than
  ``HIVE_REVIEW_TTL_S`` (default 1800 s, from the claim; the worker already
  kills a review at ``REVIEW_DEADLINE_S`` 1500 s plus grace) is closed with the
  evidence (age, model, host). The reviewer then asks for ONE fresh review of
  the parent head, on a route away from the model and host that timed out.
* ``review_attempts_exhausted`` -- once a parent head has
  ``HIVE_REVIEW_HEAD_ATTEMPTS`` (default 0 = off since 2026-11-08, no human is ever needed to get a review)
  dead review children, the reviewer asks a person ONCE (with the evidence) and holds the parent for
  ``HIVE_REVIEW_HOLD_S`` (default 1800 s) instead of deciding it every tick.
* refused review (2026-11-07) -- the bus answered ``review_exists`` to every review the reviewer asked for
  since ``HIVE_REVIEW_REFUSED_MAX_S`` (default 7200 s) ago, with no executed review since (its per-row cap:
  the old children are often outside the tick's listing, so the head budget never sees them): the review
  capacity for the row is gone, so it is treated as the head budget spent -- ONE question, which the
  decision logic decides (live: 01a1af43-6371, 14 h of silent refusals);
* ``awaiting_review_stale`` -- a parent awaiting review for longer than
  ``HIVE_AWAITING_REVIEW_MAX_S`` (default 7200 s) with no live review child gets
  a fresh review now (the reviewer's cooldown does not hold it back).

Report disposition (the disposition loop's, through the existing
``close_with_evidence`` live action): a REPORT row (a review / verify / triage
child, :data:`REPORT_PREFIXES`) that is ``needs-review`` or ``failed`` ends in
exactly one outcome, recorded as a decision with its evidence; the row itself
is kept (closed, never deleted):

1. ``report_consumed`` -- it carries a verdict and the parent no longer needs
   it (the parent is gone, closed, merged, past review, or a newer review child
   of the parent exists) -> closed ``cancelled`` with ``report_consumed``;
2. ``report_dead`` -- no usable verdict and the parent is gone / closed, or the
   row is older than the review TTL -> closed ``cancelled`` with ``report_dead``;
3. ``report_attach`` -- a review verdict, the parent still open and the verdict
   not yet attached -> the child is completed (``done``) so the bus attaches the
   verdict to the parent's review state once; the row is then consumed.

Lane B (the owner's repositories) is never acted on: a decision for one is
recorded as an observation only (``mode_override = dry_run``). Kill switches:
``HIVE_REVIEW_TIMERS`` (all three timers), ``HIVE_REPORT_DISPOSITION`` (the
report outcomes); a timer whose number is 0 is off.
"""

from __future__ import annotations

import os
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from hive import review_queue

RULE_TTL = "review_ttl_expired"
RULE_EXHAUSTED = "review_attempts_exhausted"
RULE_STALE = "awaiting_review_stale"
RULE_REPORT_CONSUMED = "report_consumed"
RULE_REPORT_DEAD = "report_dead"
RULE_REPORT_ATTACH = "report_attach"
#: Every rule this module names, in the order the counts are reported.
RULES = (RULE_TTL, RULE_EXHAUSTED, RULE_STALE, RULE_REPORT_CONSUMED, RULE_REPORT_DEAD, RULE_REPORT_ATTACH)

#: The disposition loop's existing live action (in ``HIVE_CP_LIVE_ACTIONS_DISPOSITION``).
ACT_CLOSE = "close_with_evidence"

TIMERS_ENV = "HIVE_REVIEW_TIMERS"
REPORTS_ENV = "HIVE_REPORT_DISPOSITION"
TTL_ENV = "HIVE_REVIEW_TTL_S"
HEAD_ATTEMPTS_ENV = "HIVE_REVIEW_HEAD_ATTEMPTS"
AWAITING_MAX_ENV = "HIVE_AWAITING_REVIEW_MAX_S"
HOLD_ENV = "HIVE_REVIEW_HOLD_S"
REFUSED_MAX_ENV = "HIVE_REVIEW_REFUSED_MAX_S"

# Worker maximum agent deadline (14400 s), loop allowance (300 s),
# outer grace (60 s), and 540 s for cleanup and scheduling.
DEFAULT_TTL_S = 14400.0 + 300.0 + 60.0 + 540.0
# Bounded recovery before the operator owns a persistent review outage.
DEFAULT_HEAD_ATTEMPTS = 12
DEFAULT_AWAITING_MAX_S = 7200.0
DEFAULT_HOLD_S = 1800.0
DEFAULT_REFUSED_MAX_S = 86400.0
#: the bus's answer when a row's review cap (or a live review) refuses one more review
REFUSED_REVIEW_EXISTS = "review_exists"

#: The REPORT classes (``hive/core/triage_view.py``): evidence about a parent, never work.
REPORT_PREFIXES = ("review:", "verify:", "triage:")
#: The child kinds a review timer watches.
TIMED_PREFIXES = ("review:", "verify:")
#: A child in one of these is running (or about to): the TTL clock runs from its claim.
RUNNING_STATUSES = frozenset({"offered", "claimed", "running"})
#: A child that has not started is not timed: the placer/reroute rules own a queued child.
LIVE_STATUSES = frozenset({"queued"}) | RUNNING_STATUSES
#: The REPORT statuses the report disposition settles.
SETTLE_STATUSES = frozenset({"needs-review", "failed"})
#: A review child that ended without a verdict is not a review (mirrors the bus's DEAD_REVIEW_STATUSES).
DEAD_STATUSES = frozenset({"failed", "cancelled", "dead-letter", "dead_letter", "needs-review"})
#: Parent statuses that no longer want a report attached.
PARENT_CLOSED = frozenset({"cancelled", "failed", "dead-letter", "dead_letter"})
#: The owner's lane, hard-coded as in :data:`hive.cp.disposition.LANE_B_REPOS` (never configurable away).
LANE_B_REPOS = frozenset({"riskyeats", "etlantis", "calliope"})

_HEAD_RE = re.compile(r"\bat HEAD ([0-9a-f]{7,40})\b")
_WORKER_UNAVAILABLE = frozenset(review_queue.REVIEWER_FAILURE_KINDS) | {"reviewer_unavailable"}
_APPROVE = frozenset({"approve", "approved", "lgtm_structured"})
_CHANGES = frozenset({"request_changes", "changes_requested", "blocked", "reject", "rejected"})


@dataclass(frozen=True)
class Config:
    timers: bool = True
    reports: bool = True
    ttl_s: float = DEFAULT_TTL_S
    head_attempts: int = DEFAULT_HEAD_ATTEMPTS
    awaiting_max_s: float = DEFAULT_AWAITING_MAX_S
    hold_s: float = DEFAULT_HOLD_S
    refused_max_s: float = DEFAULT_REFUSED_MAX_S


def _switch(source: Mapping[str, str], name: str) -> bool:
    return str(source.get(name) or "").strip().lower() not in ("0", "off", "false", "no")


def _number(source: Mapping[str, str], name: str, default: float) -> float:
    raw = str(source.get(name) or "").strip()
    if not raw:
        return default
    try:
        value = float(raw)
    except ValueError:
        return default
    return value if value >= 0 else default


def config(env: Mapping[str, str] | None = None) -> Config:
    """The switches and numbers from the environment (unset or unusable keeps the default)."""
    source = os.environ if env is None else env
    return Config(
        timers=_switch(source, TIMERS_ENV),
        reports=_switch(source, REPORTS_ENV),
        ttl_s=_number(source, TTL_ENV, DEFAULT_TTL_S),
        head_attempts=int(_number(source, HEAD_ATTEMPTS_ENV, DEFAULT_HEAD_ATTEMPTS)),
        awaiting_max_s=_number(source, AWAITING_MAX_ENV, DEFAULT_AWAITING_MAX_S),
        hold_s=_number(source, HOLD_ENV, DEFAULT_HOLD_S),
        refused_max_s=_number(source, REFUSED_MAX_ENV, DEFAULT_REFUSED_MAX_S),
    )


# ---------------------------------------------------------------------------
# Small readers over one bus job row.
# ---------------------------------------------------------------------------


def _text(value: Any) -> str:
    return str(value or "").strip()


def _result(row: Mapping[str, Any]) -> dict[str, Any]:
    return review_queue._result_dict(row.get("result")) if isinstance(row, Mapping) else {}


def _number_or_none(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value) if value > 0 else None


def uuid7_time(job_id: Any) -> float | None:
    """The creation clock a UUIDv7 id carries (``None`` for any other id)."""
    hexed = _text(job_id).replace("-", "")
    if len(hexed) != 32 or hexed[12] != "7":
        return None
    try:
        return int(hexed[:12], 16) / 1000.0
    except ValueError:
        return None


def kind_of(row: Mapping[str, Any]) -> str:
    return _text(row.get("kind")).lower() if isinstance(row, Mapping) else ""


def is_report(row: Mapping[str, Any]) -> bool:
    """A review / verify / triage child: evidence about a parent, never work of its own."""
    return kind_of(row).startswith(REPORT_PREFIXES)


def is_review(row: Mapping[str, Any]) -> bool:
    return kind_of(row).startswith("review:")


def started_clock(row: Mapping[str, Any]) -> float | None:
    """When the child's run began: its claim, else its start, else its id's clock."""
    for key in ("claimed_at", "started_at"):
        value = _number_or_none(row.get(key))
        if value is not None:
            return value
    return uuid7_time(row.get("id"))


def age_s(row: Mapping[str, Any], now: float) -> float | None:
    start = started_clock(row)
    return None if start is None else max(0.0, float(now) - start)


def host_of(row: Mapping[str, Any]) -> str:
    """The claiming host from ``claimed_by`` (``urn:agent:<runtime>:<host>:<id>``)."""
    parts = _text(row.get("claimed_by")).split(":")
    return parts[3].lower() if len(parts) >= 5 and parts[0] == "urn" else ""


def model_of(row: Mapping[str, Any]) -> str:
    """The model that ran the child: what the bus recorded, else its pin."""
    claimed = _text(row.get("claimed_model"))
    if claimed:
        return claimed
    pinned = row.get("preferred_models")
    if isinstance(pinned, list) and pinned:
        return _text(pinned[0])
    return ""


def reviewed_head(row: Mapping[str, Any]) -> str:
    """The parent head a review child was asked to review (from its brief), or ``""``."""
    match = _HEAD_RE.search(_text(row.get("description")))
    return match.group(1).lower() if match else ""


def parent_head(parent: Mapping[str, Any]) -> str:
    """The parent's delivered head."""
    result = _result(parent)
    return (review_queue.legacy_effective_head(dict(parent), result) or _text(result.get("head_sha"))).lower()


def lane_b(row: Mapping[str, Any] | None, env: Mapping[str, str] | None = None) -> bool:
    """The owner's lane: the hard-coded repos, or what the live floor excludes."""
    if not isinstance(row, Mapping):
        return False
    from hive.cp import bus_client  # the live floor (HIVE_CP_LIVE_EXCLUDE_REPOS)

    repo = _text(row.get("repo") or row.get("project")).lower().rsplit("/", 1)[-1].removesuffix(".git")
    if repo in LANE_B_REPOS:
        return True
    branch = _text(row.get("head_branch")).lower()
    if any(branch.startswith(f"{name}/") for name in LANE_B_REPOS):
        return True
    return bool(row.get("lane_b_excluded")) or bus_client.exclusion_reason(row, env) == bus_client.LANE_B_REASON


def usable_verdict(row: Mapping[str, Any]) -> dict[str, Any] | None:
    """The report's verdict when it is one (approve / request changes by a named model), else ``None``.

    A worker that recorded the reviewer as unavailable (``reviewer_unavailable``,
    ``review_busy`` ...) left no verdict whatever its partial record says: the
    loop gave up. A verify child's verdict is its recorded ``verdict`` or test
    result.
    """
    result = _result(row)
    if kind_of(row).startswith("verify:"):
        if result.get("verdict") or result.get("tests_head") is not None or result.get("verified") is not None:
            return {"verdict": _text(result.get("verdict")) or "verified", "kind": "verify"}
        return None
    if kind_of(row).startswith("triage:"):
        return {"verdict": "triage", "kind": "triage"} if result.get("action") or result.get("summary") else None
    failure = _text(result.get("failure_reason")).lower()
    teardown = (result.get("loop_result") or {}).get("teardown") if isinstance(result.get("loop_result"), dict) else {}
    final = _text((teardown or {}).get("final_verdict") if isinstance(teardown, dict) else "").lower()
    if failure in _WORKER_UNAVAILABLE or final in _WORKER_UNAVAILABLE:
        return None
    from hive.cp import reviewer  # the loop's own structured-verdict reader

    for source in review_queue.worker_review_sources(result):
        for verdict in reviewer.verdicts_from_evidence(source):
            word = review_queue.verdict_word(verdict.verdict)
            if not verdict.unavailable and verdict.reviewer and (word in _APPROVE or word in _CHANGES):
                return {"verdict": word, "model": verdict.reviewer, "head_sha": verdict.head_sha, "kind": "review"}
    return None


def children_of(jobs: Iterable[Mapping[str, Any]]) -> dict[str, list[Mapping[str, Any]]]:
    out: dict[str, list[Mapping[str, Any]]] = {}
    for job in jobs or ():
        if isinstance(job, Mapping) and _text(job.get("parent_job_id")):
            out.setdefault(_text(job.get("parent_job_id")), []).append(job)
    return out


def dead_reviews_for_head(children: Iterable[Mapping[str, Any]], head: str) -> list[Mapping[str, Any]]:
    """The parent's review children for ``head`` that ended without a review.

    A child whose brief names no head counts against the current head: an
    unattributable dead review is never a free retry.
    """
    out = []
    for child in children or ():
        if not is_review(child) or _text(child.get("status")) not in DEAD_STATUSES:
            continue
        if not dead_review_attempt(child):
            continue
        if _text(child.get("status")) == "needs-review" and usable_verdict(child) is not None:
            continue  # a finished review waiting to be read is not dead
        named = reviewed_head(child)
        if not named or not head or review_queue.same_head(named, head):
            out.append(child)
    return out


def live_review(children: Iterable[Mapping[str, Any]], now: float, cfg: Config) -> Mapping[str, Any] | None:
    """A review child still in flight and inside its TTL, or ``None``."""
    for child in children or ():
        if not is_review(child) or _text(child.get("status")) not in LIVE_STATUSES:
            continue
        if ttl_expired(child, now, cfg) is None:
            return child
    return None


def ttl_expired(child: Mapping[str, Any], now: float, cfg: Config) -> dict[str, Any] | None:
    """The ``review_ttl_expired`` evidence when ``child`` is past its TTL, else ``None``.

    A RUNNING child is timed from its claim. A child parked in ``needs-review``
    is timed the same way, but only when it carries no usable verdict (a
    finished review waiting to be read is a report outcome, not a timeout).
    """
    if not cfg.timers or cfg.ttl_s <= 0 or not kind_of(child).startswith(TIMED_PREFIXES):
        return None
    status = _text(child.get("status"))
    if status not in RUNNING_STATUSES and status != "needs-review":
        return None
    if status == "needs-review" and usable_verdict(child) is not None:
        return None
    age = age_s(child, now)
    if age is None or age <= cfg.ttl_s:
        return None
    return {
        "close_reason": RULE_TTL,
        "status": status,
        "age_s": round(age),
        "ttl_s": round(cfg.ttl_s),
        "model": model_of(child),
        "host": host_of(child),
        "parent_job_id": _text(child.get("parent_job_id")) or None,
        "kind": kind_of(child),
        "repo": _text(child.get("repo") or child.get("project")) or None,
    }


# ---------------------------------------------------------------------------
# The report disposition (one outcome per row).
# ---------------------------------------------------------------------------


def _attached(parent: Mapping[str, Any], child_id: str) -> bool:
    """Whether the parent's review record already names this child."""
    result = _result(parent)
    evidence = result.get("review_evidence")
    if isinstance(evidence, Mapping) and _text(evidence.get("review_job_id")) == child_id:
        return True
    state = result.get("review_state") if isinstance(result.get("review_state"), Mapping) else {}
    for key in ("approved", "request_changes"):
        block = state.get(key)
        if isinstance(block, Mapping) and _text(block.get("review_job_id")) == child_id:
            return True
    return _text(result.get("consumed_auto_review_job_id")) == child_id


def _newer_review(child: Mapping[str, Any], siblings: Iterable[Mapping[str, Any]]) -> str:
    """A newer review child of the same parent (its id), or ``""``."""
    mine = uuid7_time(child.get("id")) or _number_or_none(child.get("started_at")) or 0.0
    for other in siblings or ():
        if other is child or not is_review(other) or _text(other.get("id")) == _text(child.get("id")):
            continue
        theirs = uuid7_time(other.get("id")) or _number_or_none(other.get("started_at")) or 0.0
        if theirs > mine:
            return _text(other.get("id"))
    return ""


def _parent_settled(parent: Mapping[str, Any] | None, *, gone: bool = False) -> str:
    """Why the parent no longer needs a report (``""`` when it still does).

    A parent missing from the tick's listing is only ``parent_gone`` when the
    bus said so (``gone``): a row outside the listing window is not proof.
    """
    if parent is None:
        return "parent_gone" if gone else ""
    status = _text(parent.get("status"))
    if status in PARENT_CLOSED:
        return f"parent_{status}"
    result = _result(parent)
    if isinstance(result.get("closure_evidence"), Mapping) and result["closure_evidence"].get("merged_into"):
        return "parent_merged"
    state = review_queue.review_state(dict(parent))
    if status == "done" and state is None:
        return "parent_done"  # done and not waiting for a review
    if state is not None and review_queue.is_resolved(state):
        return "parent_review_resolved"
    return ""


def report_outcome(
    child: Mapping[str, Any],
    parent: Mapping[str, Any] | None,
    siblings: Iterable[Mapping[str, Any]],
    *,
    now: float,
    cfg: Config,
    parent_gone: bool = False,
) -> tuple[str, dict[str, Any]] | None:
    """``(rule, evidence)`` for one REPORT row in needs-review/failed, or ``None`` (leave it).

    ``parent`` None with ``parent_gone`` False means "not in this listing":
    a verdict is then never consumed (nothing proves the parent read it) and
    a verdict-less row closes only on the TTL.
    """
    if not cfg.reports or not is_report(child) or _text(child.get("status")) not in SETTLE_STATUSES:
        return None
    child_id = _text(child.get("id"))
    verdict = usable_verdict(child)
    settled = _parent_settled(parent, gone=parent_gone)
    age = age_s(child, now)
    evidence: dict[str, Any] = {
        "status": _text(child.get("status")),
        "kind": kind_of(child),
        "parent_job_id": _text(child.get("parent_job_id")) or None,
        "parent_status": _text(parent.get("status")) if parent is not None else None,
        "age_s": None if age is None else round(age),
        "model": model_of(child),
        "host": host_of(child),
        "repo": _text(child.get("repo") or child.get("project")) or None,
        "verdict": verdict,
    }
    if verdict is None:
        if settled:
            return RULE_REPORT_DEAD, {**evidence, "close_reason": RULE_REPORT_DEAD, "why": settled}
        if cfg.ttl_s > 0 and age is not None and age > cfg.ttl_s:
            # a timed child is the review timer's (same close, its rule name)
            if kind_of(child).startswith(TIMED_PREFIXES) and cfg.timers:
                return RULE_TTL, {**evidence, "close_reason": RULE_TTL, "ttl_s": round(cfg.ttl_s)}
            return RULE_REPORT_DEAD, {**evidence, "close_reason": RULE_REPORT_DEAD, "why": "older_than_review_ttl"}
        return None
    newer = _newer_review(child, siblings) if is_review(child) else ""
    if parent is None and not settled:
        return None  # an unlisted parent: nothing proves the verdict was read
    if settled or newer or _attached(parent, child_id):
        why = settled or ("newer_review" if newer else "verdict_attached")
        return RULE_REPORT_CONSUMED, {
            **evidence,
            "close_reason": RULE_REPORT_CONSUMED,
            "why": why,
            "newer_review": newer or None,
        }
    if is_review(child) and _text(child.get("status")) == "needs-review":
        # the parent is open and has not read it: hand the verdict over once (the bus attaches it on done)
        return RULE_REPORT_ATTACH, {**evidence, "close_reason": RULE_REPORT_ATTACH, "why": "verdict_not_attached"}
    return None  # a verify/triage report for an open parent is its own loop's to read


def _entry(job: Mapping[str, Any], rule: str, evidence: Mapping[str, Any], *, blocked: bool) -> dict[str, Any]:
    entry: dict[str, Any] = {
        "job_id": _text(job.get("id")),
        "rule": rule,
        "action": ACT_CLOSE,
        "tier": "automatic",
        "inputs": {
            "kind": kind_of(job),
            "parent_job_id": _text(job.get("parent_job_id")) or None,
            "repo": _text(job.get("repo") or job.get("project")) or None,
            "status": _text(job.get("status")),
        },
        "outcome": {"evidence": dict(evidence)},
    }
    if blocked:
        entry["mode_override"] = "dry_run"
        entry["outcome"]["lane_b_excluded"] = True
        entry["outcome"]["blocked_reason"] = "lane_b_excluded"
    return entry


def report_decisions(
    jobs: Iterable[Mapping[str, Any]],
    *,
    now: float,
    cfg: Config | None = None,
    env: Mapping[str, str] | None = None,
    gone: Iterable[str] = (),
) -> list[dict[str, Any]]:
    """The disposition loop's close decisions over the tick's bus job rows.

    ``gone`` names parent ids the bus answered 404 for (proof the parent is
    gone); any other parent missing from ``jobs`` is unknown.

    One decision per child at most: the TTL of a running child, else the report
    outcome of a settled one. ``report_attach`` is a close too (``done`` for a
    review the parent has not read); the live handler picks the status.
    """
    cfg = cfg or config(env)
    rows = [job for job in jobs or () if isinstance(job, Mapping) and _text(job.get("id"))]
    by_id = {_text(job.get("id")): job for job in rows}
    kids = children_of(rows)
    gone_ids = {_text(g) for g in gone or () if _text(g)}
    out: list[dict[str, Any]] = []
    if not (cfg.timers or cfg.reports):
        return out
    for job in rows:
        if not is_report(job):
            continue
        parent_id = _text(job.get("parent_job_id"))
        parent = by_id.get(parent_id) if parent_id else None
        blocked = lane_b(job, env) or lane_b(parent, env)
        expired = ttl_expired(job, now, cfg) if _text(job.get("status")) in RUNNING_STATUSES else None
        if expired is not None:
            out.append(_entry(job, RULE_TTL, expired, blocked=blocked))
            continue
        if not parent_id and kind_of(job).startswith("triage:"):
            continue  # a triage row with no parent is the doctor's own work order
        outcome = report_outcome(
            job, parent, kids.get(parent_id, ()), now=now, cfg=cfg, parent_gone=parent_id in gone_ids
        )
        if outcome is not None:
            out.append(_entry(job, outcome[0], outcome[1], blocked=blocked))
    return out


# ---------------------------------------------------------------------------
# The reviewer half: route avoidance, the head budget, the stale parent.
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ParentTimers:
    """What the review timers say about one parent awaiting review."""

    head: str
    dead: tuple[str, ...] = ()
    avoid_models: frozenset[str] = frozenset()
    avoid_hosts: frozenset[str] = frozenset()
    #: families whose review child finished with a verdict of its own AT this head (2026-11-14): asked once per head
    avoid_families: frozenset[str] = frozenset()
    exhausted: bool = False
    stale: bool = False
    awaiting_s: float | None = None
    live_child: str = ""
    #: the first ``review_exists`` refusal since the last executed review, when that is what spent the budget
    refused_since: float | None = None

    def evidence(self) -> dict[str, Any]:
        out = {
            "head": self.head or None,
            "dead_reviews": list(self.dead),
            "avoid_models": sorted(self.avoid_models),
            "avoid_hosts": sorted(self.avoid_hosts),
            "answered_families": sorted(self.avoid_families),
            "awaiting_s": None if self.awaiting_s is None else round(self.awaiting_s),
        }
        if self.refused_since is not None:
            out["review_refused_since"] = self.refused_since
        return out


def awaiting_since(parent: Mapping[str, Any], entered_at: float | None = None) -> float | None:
    """When the parent began waiting for its review: the lifecycle entry, else its review record."""
    if _number_or_none(entered_at) is not None:
        return float(entered_at)
    state = _result(parent).get("review_state")
    stamps = []
    if isinstance(state, Mapping):
        for entry in state.get("tried") or []:
            if isinstance(entry, Mapping) and _number_or_none(entry.get("at")) is not None:
                stamps.append(float(entry["at"]))
    ended = _number_or_none(parent.get("ended_at"))
    if ended is not None:
        stamps.append(ended)
    return min(stamps) if stamps else None


def parent_timers(
    parent: Mapping[str, Any],
    children: Iterable[Mapping[str, Any]],
    *,
    now: float,
    cfg: Config,
    head: str = "",
    entered_at: float | None = None,
) -> ParentTimers:
    """The head budget, the routes to avoid and the stale flag for one parent awaiting review.

    The children this tick's TTL rule is closing count as dead already: their
    close and the fresh review are decided in the same tick. Every dead child
    spends the head budget; only one whose route failed it (:func:`route_faulted`)
    puts its model and host on the avoid lists.
    """
    head = (head or parent_head(parent)).lower()
    kids = [c for c in children or () if isinstance(c, Mapping)]
    expiring = [c for c in kids if is_review(c) and ttl_expired(c, now, cfg) is not None]
    dead = dead_reviews_for_head(kids, head)
    dead_ids = [_text(c.get("id")) for c in dead]
    for child in expiring:
        if _text(child.get("id")) not in dead_ids and (
            not reviewed_head(child) or not head or review_queue.same_head(reviewed_head(child), head)
        ):
            dead_ids.append(_text(child.get("id")))
            dead.append(child)
    faulted = [c for c in dead if route_faulted(c)]
    models = frozenset(model_of(c).lower() for c in faulted if model_of(c))
    hosts = frozenset(host_of(c) for c in faulted if host_of(c))
    live = live_review(kids, now, cfg)
    since = awaiting_since(parent, entered_at)
    waited = None if since is None else max(0.0, float(now) - since)
    exhausted = bool(cfg.timers and cfg.head_attempts > 0 and len(dead_ids) >= cfg.head_attempts)
    stale = bool(
        cfg.timers and cfg.awaiting_max_s > 0 and live is None and waited is not None and waited > cfg.awaiting_max_s
    )
    return ParentTimers(
        head=head,
        dead=tuple(dead_ids),
        avoid_models=models,
        avoid_hosts=hosts,
        avoid_families=answered_families(kids, head),
        exhausted=exhausted,
        stale=stale,
        awaiting_s=waited,
        live_child=_text(live.get("id")) if live is not None else "",
    )


#: The ``failure_reason`` a CANCELLED review child carries when the control plane's own bookkeeping closed it:
#: the report disposition (``report_consumed``: the report WAS read; ``report_dead``, ``report_attach``), the
#: failed-row stage, a decided or superseded close, the S15 over-limit cleanup. None of them says anything
#: about the route that ran the child. Every other end (``failed``, dead-letter, a TTL or deadline cancel, a
#: reviewer-failure kind, a cancel with no reason at all) still counts as the route failing the review.
BOOKKEEPING_CANCEL_REASONS = frozenset(
    {
        RULE_REPORT_CONSUMED,
        RULE_REPORT_DEAD,
        RULE_REPORT_ATTACH,
        "failed_row_report",
        "review_unverified",
        "failed_row_empty_diff",
        "failed_row_nothing_to_commit",
        "decided_superseded",
        "decided_abandon",
        "superseded",
        "superseded_on_branch",
        "empty_diff",
        "review_children_over_limit",
    }
)


def route_faulted(child: Mapping[str, Any]) -> bool:
    """Whether a dead review child's route (model / host) is what failed it.

    Only a ``cancelled`` child whose ``failure_reason`` is one of :data:`BOOKKEEPING_CANCEL_REASONS` is NOT a
    route fault. Live 2026-11-12: a critical row's deepseek-flash reviews had been closed ``report_consumed`` /
    ``report_dead`` by the report disposition; the avoid list then stripped the one non-author route at the
    row's floor and the pick answered ``reviewer_unavailable`` on every tick while the fleet idled.
    """
    if _text(child.get("status")) != "cancelled":
        return True
    reason = _text(_result(child).get("failure_reason") or child.get("failure_reason")).lower()
    return reason not in BOOKKEEPING_CANCEL_REASONS


def dead_review_attempt(child: Mapping[str, Any]) -> bool:
    """Exclude bookkeeping and unattributed cancellations from the dead-review budget."""
    if _text(child.get("status")) != "cancelled":
        return True
    reason = _text(_result(child).get("failure_reason") or child.get("failure_reason"))
    return bool(reason) and route_faulted(child)


def answered_families(children: Iterable[Mapping[str, Any]], head: str) -> frozenset[str]:
    """The families that already answered at ``head`` (2026-11-14): a ``done`` review child with a verdict of its own.

    Live 2026-11-14: deepseek-flash answered one head 7 times; the pick only avoided routes whose review DIED, so a
    finished verdict was asked for again until the row hit the review cap. The head is the one the child's own verdict
    names (the head its artifact reviewed), else the one its brief names; a verdict for another head, a child with no
    named model and a child with no verdict are no answer.
    """
    from hive import review_verdict

    wanted = _text(head).lower()
    out: set[str] = set()
    if not wanted:
        return frozenset()
    for child in children or ():
        if not isinstance(child, Mapping) or not is_review(child) or _text(child.get("status")) != "done":
            continue
        result = _result(child)
        verdict = review_verdict.child_verdict(result)
        if not verdict:
            continue
        named = (
            review_verdict.reviewed_head_of_artifact_child(result)
            or _text(verdict.get("head") or verdict.get("head_sha"))
            or reviewed_head(child)
        ).lower()
        if not named or not review_verdict.same_sha(named, wanted):
            continue
        model = model_of(child)
        if model:
            out.add(review_queue.family_of(model))
    out.discard("")
    return frozenset(out)


def avoid_routes(routes: list[Any], timers: ParentTimers, host_by_route: Mapping[str, str]) -> list[Any]:
    """The routes away from the models and hosts whose reviews of this head died.

    Never empties the pool: with no other route the full list is kept (the
    head budget, not the route filter, is what stops a hopeless row).
    """
    if not timers.avoid_models and not timers.avoid_hosts:
        return routes
    kept = [
        route
        for route in routes
        if str(getattr(route, "model", "")).lower() not in timers.avoid_models
        and str(host_by_route.get(str(getattr(route, "id", "")), "")).lower() not in timers.avoid_hosts
    ]
    return kept or routes


def avoid_answered_families(routes: list[Any], timers: ParentTimers) -> list[Any]:
    """``routes`` without the families that already answered at this head (2026-11-14); never empties the pool.

    A PREFERENCE, not a filter: the caller decides over this pool first and falls back to the full pool when it
    yields no review (a critical row whose only route at the floor is the family that answered still gets asked,
    bounded by the per-head review cap).
    """
    if not timers.avoid_families:
        return routes
    kept = [r for r in routes if str(getattr(r, "family", "")).lower() not in timers.avoid_families]
    return kept or routes


def refused_since(decisions: Iterable[Mapping[str, Any]]) -> dict[str, float]:
    """``job_id -> first review_exists refusal`` since that job's last EXECUTED review (reviewer decisions).

    ``decisions`` are the reviewer loop's ``submit_review`` rows (``outcome`` a dict or JSON text). A job whose
    newest such row is an executed review is not in the answer: a review was created after the refusals.
    """
    import json

    by_job: dict[str, list[tuple[float, dict[str, Any]]]] = {}
    for row in decisions or ():
        if not isinstance(row, Mapping):
            continue
        outcome = row.get("outcome", row.get("outcome_json"))
        if isinstance(outcome, str):
            try:
                outcome = json.loads(outcome or "{}")
            except (TypeError, ValueError):
                outcome = {}
        at = _number_or_none(row.get("created_at"))
        if not isinstance(outcome, Mapping) or at is None:
            continue
        by_job.setdefault(_text(row.get("job_id")), []).append((at, dict(outcome)))
    out: dict[str, float] = {}
    for job_id, rows in by_job.items():
        first = None
        for at, outcome in sorted(rows, key=lambda r: r[0]):
            if outcome.get("executed") is True:
                first = None  # a review was created: the refusals before it are history
            elif outcome.get("live_refused") == REFUSED_REVIEW_EXISTS and first is None:
                first = at
        if first is not None and job_id:
            out[job_id] = first
    return out


def refused_stalled(since: float | None, now: float, cfg: Config) -> bool:
    """Whether the bus has refused this row's reviews for longer than ``cfg.refused_max_s`` (0: off)."""
    return since is not None and cfg.refused_max_s > 0 and now - since > cfg.refused_max_s


def ask_human_question(job_id: str, timers: ParentTimers) -> str:
    if timers.refused_since is not None and not timers.dead:
        return (
            f"{job_id}: head {timers.head[:12] or '(unknown)'}: the bus has refused every review since "
            f"{timers.refused_since:.0f} ({REFUSED_REVIEW_EXISTS}: the row's review cap); no review can be added. "
            "Pick a reviewer route, fix the reviewer, or close the row."
        )
    return (
        f"{job_id}: head {timers.head[:12] or '(unknown)'} has {len(timers.dead)} dead review children "
        f"({', '.join(d[:13] for d in timers.dead)}); no reviewer finished a review of it. "
        "Pick a reviewer route, fix the reviewer, or close the row."
    )


def counts(decisions: Iterable[Mapping[str, Any]]) -> dict[str, int]:
    """Per-rule counts of this module's decisions (the tick report and the board)."""
    out = {rule: 0 for rule in RULES}
    for decision in decisions or ():
        rule = _text(decision.get("rule")) if isinstance(decision, Mapping) else ""
        if rule in out:
            out[rule] += 1
    return out
