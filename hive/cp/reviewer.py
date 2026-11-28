"""Reviewer loop: route pick, quorum, head match, delta review, convergence.

WORK-BREAKDOWN ranks 9 and 10. The loop observes ``awaiting_review`` rows and
the route ledger (:mod:`hive.cp.routes`) and emits one decision per row:

* **route pick** (:func:`pick_route`): a route whose family is not the
  author's (nor any co-author's), never Anthropic, never a MiMo route, not
  burned, not saturated, with headroom; ordered by headroom, then the
  registry price, then in-flight count, then id. ``None`` means
  *reviewer unavailable* and the row waits (the disposition engine asks the
  operator after the 180 min ``awaiting_review`` timeout; this loop never
  self-reviews and never asks a human for a route);
* **quorum** (:func:`quorum`): one strong-family approve of the exact
  delivered head, or two approves from two different families of that head.
  A reviewer that could not answer (``review_busy``, ``review_timeout``, a
  prose-only, empty or truncated reply, a 503) never counts as an approve,
  and one ``request_changes`` on the head blocks quorum whatever else says;
* **head match** (:func:`head_decision`): a verdict attaches to a head sha.
  When the delivered head moved past the verdict, the delta between them
  decides: verdict artifacts, docs and tests only carry the verdict; code
  gets a delta review, never a full re-review; an unprovable delta gets a
  full review because nothing can be carried on faith;
* **convergence** (:func:`review_convergence`): fix rounds happen on the
  same branch (never a ``-rN`` sibling), capped at ``HIVE_REVIEW_MAX_ROUNDS``
  (default 2). At the cap, findings at or below medium merge with a
  follow-up item; a high, blocker or critical finding becomes one named
  question to the repo owner.

The loop object follows the runner contract: ``name``, ``mode`` in
``off | dry_run | live`` (``HIVE_LOOP_REVIEWER_MODE``, default ``off``),
``decide()`` (pure) and ``act()`` (records a decision; ``live`` also submits
through an injected action). The runner itself (rank 4) is built elsewhere;
``tests/cp/conftest.py`` carries a test double of it.

Legacy behaviour is wrapped, not re-implemented: families, failure kinds,
verdict words and head comparison come from :mod:`hive.review_queue`; the
verdict-artifact rule and the git delta come from
:mod:`hive.workers.doctor_head_match`. Action names mirror the prototype
disposition vocabulary (``docs/control-plane/prototype/disposition.py.txt``)
by value so decision rows read the same across loops.
"""

from __future__ import annotations

import json
import os
import re
import sqlite3
import time
import uuid
from collections.abc import Callable, Iterable, Mapping
from dataclasses import asdict, dataclass, field
from typing import Any

from hive import review_policy, review_queue, review_verdict
from hive.cp import bus_client
from hive.cp.disposition import State
from hive.cp.reviewer_exclusions import legacy_headroom_reason
from hive.cp.routes import Route
from hive.workers import doctor_head_match

LOOP_NAME = "reviewer"
MODES = ("off", "dry_run", "live")
MODE_ENV = "HIVE_LOOP_REVIEWER_MODE"
MAX_ROUNDS_ENV = "HIVE_REVIEW_MAX_ROUNDS"
DEFAULT_MAX_ROUNDS = 2
#: ``awaiting_review`` timeout (ARCHITECTURE lifecycle table): the disposition
#: engine asks after this; the reviewer loop only reports it on a wait.
AWAITING_REVIEW_TIMEOUT_MIN = 180.0

#: Families whose single approve is quorum on its own (RISKS assumptions).
#: Anthropic is listed by the brief as ``opus`` but never reviews here:
#: :data:`hive.review_queue.FORBIDDEN_FAMILIES` removes it before any pick.
STRONG_FAMILIES = frozenset({"deepseek", "openai", "meta"})

REVIEWER_FAILURE_KINDS = review_queue.REVIEWER_FAILURE_KINDS
APPROVE_WORDS = frozenset({"approve", "approved", "lgtm_structured"})
CHANGES_WORDS = frozenset({"request_changes", "changes_requested", "blocked", "reject", "rejected"})

#: Severity scale (RISKS): only the top three block.
SEVERITY_ORDER = ("low", "medium", "high", "blocker", "critical")
BLOCKING_SEVERITIES = frozenset({"high", "blocker", "critical"})
NON_BLOCKING_SEVERITIES = frozenset({"low", "medium"})

# Actions. Values shared with the prototype disposition engine where one exists.
ACT_WAIT = "wait"
ACT_SUBMIT_REVIEW = "submit_review"
ACT_DELTA_REVIEW = "submit_delta_review"
ACT_CARRY_VERDICT = "carry_verdict_to_descendant"
ACT_ACCEPT_LOW_FINDINGS = "merge_with_follow_up_issue"
ACT_ASK_HUMAN = "ask_human"
ACT_MERGE_READY = "mark_merge_ready"
ACT_FIX_ROUND = "fix_round_same_branch"
ACT_CHANGES_REQUESTED = "review_changes_requested"
#: Actions that send work to a route (and therefore need one).
ROUTE_ACTIONS = frozenset({ACT_SUBMIT_REVIEW, ACT_DELTA_REVIEW})

TIER_AUTO = "automatic"
TIER_APPROVAL = "needs_approval"

RULE_REVIEWER_UNAVAILABLE = "reviewer_unavailable"
RULE_HEAD_MATCH = "head_match"
RULE_QUORUM = "quorum"
RULE_CONVERGENCE = "review_convergence"

REASON_NO_VERDICT = "no_verdict"
REASON_WEAK_APPROVAL = "weak_approval_no_quorum"

QUORUM_STRONG = "one_strong_approve"
QUORUM_TWO_INDEPENDENT = "two_independent_approves"

DELTA_EXACT = "exact"
DELTA_UNKNOWN = "unknown"
DELTA_VERDICT_ONLY = doctor_head_match.VERDICT_ONLY
DELTA_DOC_ONLY = "doc_only"
DELTA_TEST_ONLY = "test_only"
DELTA_DOC_AND_TEST = "doc_and_test"
DELTA_CODE = "code"
#: Delta classes whose verdict carries to the delivered head.
CARRY_CLASSES = frozenset({DELTA_VERDICT_ONLY, DELTA_DOC_ONLY, DELTA_TEST_ONLY, DELTA_DOC_AND_TEST})

_SIBLING_RE = re.compile(r"-r\d+$")
_DOC_SUFFIXES = (".md", ".rst", ".txt", ".adoc")
_DOC_BASENAMES = frozenset({"license", "changelog", "authors", "contributors", "readme", "notice"})
_TEST_FILE_RE = re.compile(r"^(test_.*|.*_test)\.py$")


# ---------------------------------------------------------------------------
# Knobs.
# ---------------------------------------------------------------------------


def loop_mode(env: Mapping[str, str] | None = None) -> str:
    """``off | dry_run | live`` from ``HIVE_LOOP_REVIEWER_MODE``; anything else is ``off``."""
    source = os.environ if env is None else env
    raw = str(source.get(MODE_ENV) or "").strip().lower()
    return raw if raw in MODES else "off"


def max_rounds(env: Mapping[str, str] | None = None) -> int:
    """``HIVE_REVIEW_MAX_ROUNDS`` as an int of at least one; the default (2) otherwise."""
    source = os.environ if env is None else env
    raw = str(source.get(MAX_ROUNDS_ENV) or "").strip()
    try:
        value = int(raw)
    except ValueError:
        return DEFAULT_MAX_ROUNDS
    return value if value >= 1 else DEFAULT_MAX_ROUNDS


# ---------------------------------------------------------------------------
# Verdicts and quorum.
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Verdict:
    """One reviewer's answer about one head."""

    family: str
    verdict: str
    head_sha: str
    reviewer: str = ""
    #: A structured failure kind (``review_busy`` ...) when the reviewer could not answer.
    failure: str | None = None

    @property
    def unavailable(self) -> bool:
        """The reviewer did not review: never an approve, never a block."""
        word = review_queue.verdict_word(self.verdict)
        return bool(self.failure) or word in REVIEWER_FAILURE_KINDS

    def is_approve_of(self, head: str) -> bool:
        if self.unavailable:
            return False
        if review_queue.verdict_word(self.verdict) not in APPROVE_WORDS:
            return False
        return review_queue.same_head(self.head_sha, head)

    def requests_changes_on(self, head: str) -> bool:
        if self.unavailable:
            return False
        if review_queue.verdict_word(self.verdict) not in CHANGES_WORDS:
            return False
        return review_queue.same_head(self.head_sha, head)


def verdicts_from_evidence(evidence: Any) -> list[Verdict]:
    """Verdicts from one worker ``review_evidence`` block (``reviewers[]`` + ``head_sha``).

    Wraps the legacy structured-verdict rule: a 503, an empty reviewer list or a
    reviewer without a model is no verdict at all; a block-level ``failure``
    marks every reviewer in it unavailable.
    """
    payload = evidence
    if isinstance(payload, Mapping) and isinstance(payload.get("result"), Mapping):
        payload = payload["result"]
    if not isinstance(payload, Mapping):
        return []
    if not review_queue.has_structured_verdict(payload):
        return []
    head = ""
    for key in ("head_sha", "head", "reviewed_head"):
        if isinstance(payload.get(key), str) and payload[key].strip():
            head = payload[key].strip()
            break
    failure = None
    for key in ("failure", "failure_reason"):
        if isinstance(payload.get(key), str) and payload[key].strip():
            failure = review_queue.verdict_word(payload[key])
            break
    out = []
    for entry in payload.get("reviewers") or []:
        model = str(entry.get("model") or entry.get("model_id") or "").strip()
        word = review_queue.verdict_word(entry.get("verdict") or payload.get("verdict"))
        if word == "comment" and review_verdict.comment_as_approve_enabled():
            # HIVE_CP_COMMENT_AS_APPROVE (default off): the engine's reading of a comment, from the same evidence
            word = (
                review_verdict.resolve_comment(
                    {
                        "reviewer": {"verdict": "comment", "model": model},
                        "review_verdict": payload.get("review_verdict"),
                        "review_evidence": payload,
                    }
                )
                or word
            )
        entry_failure = failure
        if entry_failure is None and isinstance(entry.get("failure"), str) and entry["failure"].strip():
            entry_failure = review_queue.verdict_word(entry["failure"])
        out.append(
            Verdict(
                family=review_queue.family_of(model),
                verdict=word,
                head_sha=str(entry.get("head_sha") or head).strip(),
                reviewer=model,
                failure=entry_failure,
            )
        )
    return out


@dataclass(frozen=True)
class Quorum:
    met: bool
    basis: str | None
    approvals: tuple[Verdict, ...] = ()
    changes_requested: bool = False
    weak_approvals: int = 0


#: The doctor review queue is the review producer under the strength-floor policy (operator 2026-11-09: fewest
#: reviews; two producers asked twice). This loop applies the floors only when HIVE_CP_REVIEW_POLICY is on.
CP_POLICY_ENV = "HIVE_CP_REVIEW_POLICY"


def _cp_policy() -> bool:
    return review_policy.enabled() and os.environ.get(CP_POLICY_ENV, "off").strip().lower() in (
        "1",
        "on",
        "true",
        "yes",
    )


def is_strong_verdict(
    verdict: Verdict, strong_families: frozenset[str] = STRONG_FAMILIES, *, tier: str | None = None
) -> bool:
    """Whether one approve is enough on its own.

    ``openai`` is strong only for the Codex ladder (``gpt-6*`` / ``codex*``): the LOCAL gpt-oss-20b route is family
    openai too, and counting it strong let a single local approve close a row (2026-11-09; the doctor already rules
    "gpt-oss reviews, it never greens"). An openai verdict that does not name its model is not strong (fail closed).
    A local approve still counts toward the two-family quorum. ``tier`` (2026-11-11) is the row's tier: under the
    strength policy the strong floor is the tier's, not the standard one.
    """
    if _cp_policy():
        # strength floors (operator 2026-11-09): the row's tier when known (2026-11-11), else standard
        return review_policy.reviewer_eligible(verdict.reviewer, tier or review_policy.STANDARD)
    if verdict.family not in strong_families:
        return False
    if verdict.family == "openai":
        return str(verdict.reviewer or "").strip().lower().startswith(("gpt-6", "codex"))
    return True


def quorum(
    verdicts: Iterable[Verdict],
    head: str,
    *,
    strong_families: frozenset[str] = STRONG_FAMILIES,
    tier: str | None = None,
    author_families: Iterable[str] = (),
) -> Quorum:
    """Quorum on ``head``: one strong approve or two approves from distinct families.

    Approves of other heads do not count. One request_changes on ``head``
    blocks. Reviewers that could not answer are invisible to both counts.
    With ``tier`` (2026-11-11) an ADVISORY approve (below the row's tier review floor) is invisible too: it
    never closes a row and never counts toward approvals -- the row waits for a reviewer at or above the floor.
    With ``tier`` and scored approvals (2026-11-11 12:12Z) the tier's own rule decides -- ONE rule with the
    merge gate (``review_policy.approvals_meet`` over the approvals): a CRITICAL row (``reviews`` 2) is met
    only by two distinct non-author families at the review floor with one at the top floor, so one strong
    approve never closes it and the weak-approval fall-through asks the second family. An approval with no
    score proves no floor and never decides on its own; when every approval is score-less the documented
    bases above stand unchanged.
    """
    verdicts = list(verdicts)
    if any(v.requests_changes_on(head) for v in verdicts):
        return Quorum(False, None, changes_requested=True)
    approvals = [v for v in verdicts if v.is_approve_of(head)]
    if tier is not None:
        approvals = [v for v in approvals if not review_policy.advisory(v.reviewer, tier)]
    approvals = tuple(approvals)
    scored = [v for v in approvals if review_policy.strength(v.reviewer) is not None]
    if tier is not None and scored:
        if review_policy.approvals_meet(
            [v.reviewer for v in scored],
            tier,
            family_of=review_queue.family_of,
            author_families=[str(a or "") for a in author_families if str(a or "").strip()],
        ):
            strong = [v for v in scored if is_strong_verdict(v, strong_families, tier=tier)]
            return Quorum(True, QUORUM_STRONG if strong else QUORUM_TWO_INDEPENDENT, approvals=approvals)
        by_family: dict[str, Verdict] = {}
        for v in approvals:
            by_family.setdefault(v.family, v)
        return Quorum(False, None, approvals=approvals, weak_approvals=len(by_family))
    strong = [v for v in approvals if is_strong_verdict(v, strong_families, tier=tier)]
    if strong:
        return Quorum(True, QUORUM_STRONG, approvals=tuple(strong[:1]))
    by_family: dict[str, Verdict] = {}
    for v in approvals:
        by_family.setdefault(v.family, v)
    if len(by_family) >= 2:
        return Quorum(True, QUORUM_TWO_INDEPENDENT, approvals=tuple(by_family.values()))
    return Quorum(False, None, approvals=approvals, weak_approvals=len(by_family))


# ---------------------------------------------------------------------------
# Head match: the delta between the verdict's head and the delivered head.
# ---------------------------------------------------------------------------


def _is_doc(path: str) -> bool:
    directory, _, base = path.rpartition("/")
    lower = base.lower()
    if directory.split("/", 1)[0] in ("docs", "doc"):
        return True
    if lower.rsplit(".", 1)[0] in _DOC_BASENAMES and (lower.count(".") <= 1):
        return True
    return lower.endswith(_DOC_SUFFIXES)


def _is_test(path: str) -> bool:
    directory, _, base = path.rpartition("/")
    top = directory.split("/", 1)[0]
    if top in ("tests", "test"):
        return True
    return base == "conftest.py" or bool(_TEST_FILE_RE.match(base))


def delta_class(files: Iterable[str] | None) -> str:
    """What a head-to-head delta contains, from its paths alone.

    ``None`` is *unknown* (git could not answer: never carried). An empty list
    is the exact head. Verdict artifacts (the legacy rule) are ignored; the
    rest is doc-only, test-only, both, or code. A path that is neither doc
    nor test is code, so a CI file, a config or a schema always counts.
    """
    if files is None:
        return DELTA_UNKNOWN
    paths = [doctor_head_match.normalize_path(p) for p in files if str(p or "").strip()]
    if not paths:
        return DELTA_EXACT
    rest = doctor_head_match.non_artifact_files(paths)
    if not rest:
        return DELTA_VERDICT_ONLY
    docs = all(_is_doc(p) for p in rest)
    tests = all(_is_test(p) for p in rest)
    if docs:
        return DELTA_DOC_ONLY
    if tests:
        return DELTA_TEST_ONLY
    if all(_is_doc(p) or _is_test(p) for p in rest):
        return DELTA_DOC_AND_TEST
    return DELTA_CODE


def delta_from_git(repo: str, verdict_head: str, delivered_head: str) -> list[str] | None:
    """The paths ``verdict_head..delivered_head`` touches, by git; ``None`` when unprovable.

    Wraps the doctor's hardened, read-only git plumbing: hooks disabled, the
    workspace's own config never consulted.
    """
    if not repo or not verdict_head or not delivered_head:
        return None
    if not doctor_head_match.has_commit(repo, verdict_head) or not doctor_head_match.has_commit(repo, delivered_head):
        return None
    return doctor_head_match.changed_files(repo, verdict_head, delivered_head)


@dataclass(frozen=True)
class HeadDecision:
    action: str
    reason: str
    verdict_head: str | None = None
    delta: str = DELTA_EXACT
    basis: str | None = None


def head_decision(
    delivered_head: str,
    verdicts: Iterable[Verdict],
    *,
    delta_files: Iterable[str] | None = None,
    tier: str | None = None,
    author_families: Iterable[str] = (),
) -> HeadDecision:
    """What the verdicts say about ``delivered_head``.

    Exact-head quorum: merge ready. Changes requested on the exact head: the
    convergence rule takes over. Quorum on an older head: the delta decides
    (carry, delta review, or a full review when the delta is not proven).
    Otherwise a review is submitted (a weak approval asks for a second
    family; no verdict asks for the first). ``tier`` (2026-11-11): advisory
    approves (below the tier review floor) are invisible to the quorums.
    ``author_families`` (2026-11-11 12:12Z) feeds the tier's family count.
    """
    verdicts = list(verdicts)
    head = str(delivered_head or "").strip()
    exact = quorum(verdicts, head, tier=tier, author_families=author_families)
    if exact.met:
        return HeadDecision(
            ACT_MERGE_READY, f"quorum on delivered head ({exact.basis})", head, DELTA_EXACT, exact.basis
        )
    if exact.changes_requested:
        return HeadDecision(ACT_CHANGES_REQUESTED, "changes requested on the delivered head", head, DELTA_EXACT)
    other_heads = []
    for v in verdicts:
        sha = str(v.head_sha or "").strip()
        if sha and not review_queue.same_head(sha, head) and sha not in other_heads:
            other_heads.append(sha)
    for older in other_heads:
        stale = quorum(verdicts, older, tier=tier, author_families=author_families)
        if not stale.met:
            continue
        files = None if delta_files is None else list(delta_files)
        kind = delta_class(files)
        if kind in CARRY_CLASSES:
            return HeadDecision(
                ACT_CARRY_VERDICT, f"verdict at {older[:12]} carries: delta is {kind}", older, kind, stale.basis
            )
        if kind == DELTA_CODE:
            return HeadDecision(
                ACT_DELTA_REVIEW,
                f"head moved after verdict at {older[:12]}; review only the delta",
                older,
                kind,
                stale.basis,
            )
        return HeadDecision(
            ACT_SUBMIT_REVIEW, f"delta {older[:12]}..{head[:12]} not proven; full review", older, kind, stale.basis
        )
    if exact.weak_approvals:
        return HeadDecision(ACT_SUBMIT_REVIEW, REASON_WEAK_APPROVAL, head, DELTA_EXACT)
    return HeadDecision(ACT_SUBMIT_REVIEW, REASON_NO_VERDICT, head, DELTA_EXACT)


# ---------------------------------------------------------------------------
# Route pick.
# ---------------------------------------------------------------------------


def blocked_families(authors: Iterable[str]) -> frozenset[str]:
    """Families no reviewer may belong to for these authors (plus the fleet's never-review set)."""
    out = {review_queue.family_of(a) for a in authors if str(a or "").strip()}
    out.discard("")
    return frozenset(out | review_queue.FORBIDDEN_FAMILIES | review_queue.NEVER_REVIEW_FAMILIES)


#: Review escalation tiers: ONE table, ``review_queue.REVIEW_ORDER`` (operator 2026-11-09: local first, then the
#: APIs). It replaces the 2026-11-06 "fast hosted routes first" table, which sent the bulk of reviews to Muse and
#: DeepSeek while the 12-slot local gpt-oss route sat idle. A lower tier is tried first; a tier only yields to the
#: next when it has no headroom, so the load spreads down the ladder.
ROUTE_TIERS: tuple[tuple[str, int], ...] = review_queue.REVIEW_ORDER
DEFAULT_ROUTE_TIER = review_queue.DEFAULT_REVIEW_RANK

#: The rung gated on the local engine's load: qwen38 is shared with authoring.
ENGINE_GATED_NEEDLES: tuple[str, ...] = ("qwen",)


def engine_gated(route: Route) -> bool:
    """Whether this route's rung is gated on the local engine having room.

    Only a LOCAL route shares the engine with authoring. A hosted route that serves the same weights (the AMD TokenLab
    Qwen3.8-27B overflow, 2026-11-12) is the relief for a full engine, never gated on it.
    """
    if str(route.location or "local").strip().lower() != "local":
        return False
    name = f"{route.model} {route.id}".lower()
    return any(needle in name for needle in ENGINE_GATED_NEEDLES)


def _is_minimax_route(route: Route) -> bool:
    """Whether ``route`` is a MiniMax rung (minimax-m3 / minimax-m3-1-flash, any spelling)."""
    from hive.core import minimax_budget

    return minimax_budget.is_minimax_model(route.model) or minimax_budget.is_minimax_model(route.id)


def _minimax_spent(now: float) -> bool:
    """Whether the MiniMax Token Plan is spent: the quota gate grants it no review slots.

    The pick skips the minimax rungs while the plan is spent (operator 2026-11-10
    20:28Z: three reviews failed ``reviewer_route_unavailable`` on
    MiniMax-M3.1-Flash while the plan was banned/429 until the weekly reset),
    like the route circuit skips a 429-burned route. An unreadable gate changes
    nothing: the circuit and the worker gate still cover a walled plan.
    """
    try:
        from hive.core import minimax_budget

        verdict = minimax_budget.read_log_verdict(now=now)
    except Exception:  # noqa: BLE001 - an unreadable gate is not a spent plan
        return False
    return bool(verdict) and not verdict.get("review_slots", 1)


def route_tier(route: Route) -> int:
    return review_queue.review_rank(route.model, route.id)


def _pick_key(route: Route, now: float, tier: str | None = None) -> tuple:
    price = route.price_total()
    return (
        # 2026-11-11: the cheap first-pass rung (flags.first_pass names the tier) sorts before the paid ladder
        0 if tier is not None and review_policy.is_first_pass(route.flags, tier) else 1,
        review_policy.route_order_key(route.id, route.model or route.id) if _cp_policy() else (route_tier(route),),
        -route.headroom(now),
        float("inf") if price is None else price,
        int(route.in_flight),
        route.id,
    )


def _routes_mod():
    from hive.cp import routes as routes_module

    return routes_module


#: Why a route was left out of :func:`candidate_routes` (D6): the codes a ``reviewer_unavailable`` decision carries.
ROUTE_AUTHOR_FAMILY = "author_family"
ROUTE_PLAN_SPENT = "plan_spent"
ROUTE_ENGINE_BUSY = "engine_busy"
ROUTE_OPT_IN = "opt_in_no_seat"
ROUTE_BELOW_FLOOR = "below_review_floor"
ROUTE_BUDGET = "over_budget"
ROUTE_NOT_REVIEWABLE = "not_reviewable_for_repo"
ROUTE_SATURATED = "saturated"
ROUTE_BURNED = "burned"
ROUTE_NO_SLOTS = "no_free_slot"
REJECTED_ROUTE_LIMIT = 12


def rejected_route_details(
    reasons: Mapping[str, str], routes: Iterable[Route], limit: int = REJECTED_ROUTE_LIMIT
) -> tuple[list[dict[str, Any]], int]:
    """Return bounded, JSON-safe typed diagnostics for routes excluded by the picker."""
    by_id = {route.id: route for route in routes}
    typed: list[dict[str, Any]] = []
    for route_id, raw_reason in sorted(reasons.items()):
        code = str(raw_reason).split(":", 1)[0]
        if code == ROUTE_AUTHOR_FAMILY:
            reason = "family_conflict"
        elif code in {ROUTE_PLAN_SPENT, ROUTE_BUDGET}:
            reason = "quota_exhausted"
        elif code == ROUTE_ENGINE_BUSY:
            reason = "engine_unavailable"
        elif code == ROUTE_BELOW_FLOOR:
            reason = "below_strength_floor"
        elif code in {ROUTE_BURNED, ROUTE_SATURATED}:
            reason = "breaker_open"
        elif code == ROUTE_NO_SLOTS:
            reason = "no_headroom"
        elif code in {ROUTE_OPT_IN, ROUTE_NOT_REVIEWABLE}:
            reason = "seat_unavailable"
        else:
            reason = "seat_unavailable"
        item: dict[str, Any] = {"route": str(route_id), "reason": reason}
        if reason == "no_headroom":
            route = by_id.get(route_id)
            item["configured_concurrency"] = int(route.concurrency) if route is not None else 0
            item["in_flight"] = int(route.in_flight) if route is not None else 0
        typed.append(item)
    return typed[:limit], max(0, len(typed) - limit)


def route_reason_summary(reasons: Mapping[str, str], limit: int = 12) -> str:
    """``id=code`` pairs (stable order, capped) for a decision's one-line reason."""
    pairs = [f"{rid}={why}" for rid, why in sorted(reasons.items())]
    more = len(pairs) - limit
    text = ", ".join(pairs[:limit])
    return f"{text} (+{more} more)" if more > 0 else text


def candidate_routes_excluded(
    routes: Iterable[Route],
    reasons: Mapping[str, str],
    *,
    now: float,
    authors: Iterable[str] = (),
    exclude_families: Iterable[str] = (),
    min_strength: float | None = None,
) -> list[dict[str, Any]]:
    """Explain the routes the picker excluded without affecting its gates or ordering."""
    from hive.cp.reviewer_exclusions import exclusion_reasons_for_route

    blocked = blocked_families(authors) | frozenset(exclude_families)
    result = []
    for route in sorted(routes, key=lambda item: item.id):
        if route.id not in reasons:
            continue
        code = reasons[route.id].split(":", 1)[0]
        details = exclusion_reasons_for_route(
            route,
            now=now,
            blocked_families=blocked,
            minimax_spent=code == ROUTE_PLAN_SPENT,
            is_minimax=code == ROUTE_PLAN_SPENT,
            engine_ok=code != ROUTE_ENGINE_BUSY,
            is_engine_gated=code == ROUTE_ENGINE_BUSY,
            seat_live=_routes_mod().seat_live(route),
            reviewable=code != ROUTE_NOT_REVIEWABLE,
            min_strength=min_strength if code == ROUTE_BELOW_FLOOR else None,
            strength=review_policy.strength(route.model or route.id) if code == ROUTE_BELOW_FLOOR else None,
            budget_blocked=code == ROUTE_BUDGET,
            tier_ineligible=code == ROUTE_BELOW_FLOOR and min_strength is None,
        )
        result.append({"route": route.id, "reasons": details or [reasons[route.id]]})
    return result


def candidate_routes(
    routes: Iterable[Route],
    *,
    authors: Iterable[str],
    now: float,
    repo: str | None = None,
    exclude_families: Iterable[str] = (),
    engine_ok: bool = True,
    tier: str | None = None,
    strong_only: bool = False,
    min_strength: float | None = None,
    reasons: dict[str, str] | None = None,
    job_id: str = "",
    jobs: Iterable[Mapping[str, Any]] = (),
    use_band_selector: bool = True,
    purpose: str = "review",
    automatic: bool = False,
) -> list[Route]:
    """Routes that may review for ``authors`` right now, best first.

    ``reasons`` (D6, 2026-11-15): when a dict is passed it is filled with ``route id -> why it was left out``
    (one of the ``ROUTE_*`` codes below), so a row with no reviewer can say which routes refused it and why
    instead of the one generic line.

    No author means no cross-family guarantee, so no candidate (the legacy
    ``pick_reviewers`` rule). The legacy reviewability check (MiMo, contributor
    tiers per repo) is applied through :func:`hive.review_queue._reviewable`.
    ``engine_ok`` is the qwen38 rung's gate (2026-11-09 18:00Z item 1): when the
    engine has no room after authoring, its rung is not offered. The minimax
    rungs are gated on the Token Plan the same way (2026-11-10 20:28Z): while
    the quota gate grants MiniMax no review slots, they are not offered.
    ``tier`` (2026-11-11) is the row's tier: a route below its review floor is
    offered only as the cheap first pass when its ``flags.first_pass`` names the
    tier (its approve is advisory; the strong review it triggers closes the
    row) -- and never after an advisory approve of the head (``strong_only``).
    ``min_strength`` (2026-11-12, :func:`hive.review_policy.next_review_floor`): only routes whose model scores at
    least this are offered, whatever the loop policy -- a row the merge gate holds for a top-floor approval is
    asked only a reviewer whose approve can close it (an unscored route never qualifies).
    """
    authors = [a for a in authors if str(a or "").strip()]
    jobs = tuple(jobs)
    parent = next((job for job in jobs if job_id and job.get("id") == job_id), None)
    if not authors:
        return []
    exclude_families = frozenset(f for f in exclude_families if f)
    blocked = blocked_families(authors) | exclude_families
    minimax_spent = _minimax_spent(now)
    routes_mod = _routes_mod()
    from hive.core import budget_gate

    billing = review_policy.review_provider_billing() if purpose == "review" and review_policy.paid_review.admission_enabled() else {}
    paid_admission = automatic and review_policy.paid_review.admission_enabled()
    picked = []

    def skip(route: Route, why: str) -> None:
        if reasons is not None:
            reasons[route.id] = why

    for route in routes:
        entry = {
            "id": route.id,
            "family": route.family,
            "model_id": route.model,
            "flags": dict(route.flags),
            "provider_id": route.provider,
            "launch": route.launch,
            "location": route.location,
            "base_url": route.base_url,
        }
        credit = bool(route.flags.get("bounded_credit"))
        if credit:
            contract = review_policy.paid_review.roster_contract(entry)
            if not (
                paid_admission
                and route.bounded_worker
                and contract
                and purpose == "review"
                and review_policy.paid_review.independent(contract.family, authors)
                and contract.family not in exclude_families
                and review_policy.paid_review.eligible_parent(contract, parent)
            ):
                skip(route, "credit_review_ineligible")
                continue
        if not route.family or (route.family in blocked and not credit):
            skip(route, ROUTE_AUTHOR_FAMILY)
            continue
        if minimax_spent and _is_minimax_route(route):
            skip(route, ROUTE_PLAN_SPENT)
            continue  # the plan is spent: no minimax rung, like a burned circuit
        if not engine_ok and engine_gated(route):
            skip(route, ROUTE_ENGINE_BUSY)
            continue
        if route.flags.get("opt_in") and not routes_mod.seat_live(route):
            # Muse / StepFun are explicit opt-in routes: a worker without their provider/key
            # cannot serve the pin, so they are never part of the default review pick. A STUDIO seat route is
            # opt_in too, but the reviewer loop offers it while its seat daemon is live (2026-11-11: the seats
            # are free and took no cp pick, so 28 Muse + 16 DeepSeek reviews ran in one hour while they idled).
            skip(route, ROUTE_OPT_IN)
            continue
        if min_strength is not None:
            score = review_policy.strength(route.model or route.id)
            if score is None or score < min_strength:
                skip(route, ROUTE_BELOW_FLOOR)
                continue
        reserved_deepseek = (
            paid_admission and route.bounded_worker and route.id == "deepseek-flash"
            and review_policy.bounded_review_route(entry)
        )
        if not reserved_deepseek and budget_gate.blocks(route.model or route.id, tier):
            # over its monthly budget (operator 2026-11-11: DeepSeek MTD $256 vs $100): hard lane only
            skip(route, ROUTE_BUDGET)
            continue
        if (
            _cp_policy()
            and not review_policy.reviewer_eligible(route.model or route.id, tier or review_policy.STANDARD)
            and (strong_only or tier is None or not review_policy.is_first_pass(route.flags, tier))
        ):
            # Below the tier floor: only the flagged first pass may take the row (advisory approve), and
            # only before one exists (strong_only: the strong review is what is wanted now).
            skip(route, ROUTE_BELOW_FLOOR)
            continue
        # the legacy rule refuses every seat (the doctor never picks one); a LIVE seat is the cp reviewer's to
        # offer, and the family rules above already hold for it
        reviewable_kw = {} if purpose == "review" else {"purpose": purpose}
        if (
            not credit
            and not routes_mod.seat_live(route)
            and not review_queue._reviewable(entry, repo=repo, author_routes=set(), **reviewable_kw)
        ):
            skip(route, ROUTE_NOT_REVIEWABLE)
            continue
        if route.headroom(now) <= 0:
            skip(route, legacy_headroom_reason(route, now))
            continue
        if automatic and (reason := review_policy.automatic_cp_review_reason(entry, billing, bounded_worker=route.bounded_worker)):
            skip(route, reason)
            continue
        picked.append(route)
    picked.sort(
        key=lambda r: (review_policy.REVIEW_BILLING_RANK.get(billing.get(r.provider), 3), _pick_key(r, now, tier))
    )
    from hive.core import route_select

    if use_band_selector and route_select.enabled() and picked:
        # All existing gates above remain authoritative. Bands only narrow and order that safe pool.
        selector = route_select.runtime_selector(lane="review", now=now, routes=picked, jobs=jobs)
        band = (
            selector.bands.band_for_score(min_strength)
            if min_strength is not None
            else max((selector.bands.band(r.model) for r in picked), key=lambda b: int(b[1:]))
        )
        from hive.core.provider_manifest import complexity_bands, selector_enabled

        needs = complexity_bands(tier) if selector_enabled() else None
        if needs:
            band = min(band, needs[1])
        ranked = selector.select(
            band,
            "review",
            ",".join(sorted({review_queue.family_of(a) for a in authors} | set(exclude_families))),
            (),
            now,
            job_id=job_id,
        )
        if reasons is not None:
            reasons.update({r["id"]: r["reason"] for r in selector.skipped})
        by_id = {r.id: r for r in picked}
        picked = [by_id[r["id"]] for r in ranked]
    return picked


def pick_route(
    routes: Iterable[Route],
    *,
    authors: Iterable[str],
    now: float,
    repo: str | None = None,
    exclude_families: Iterable[str] = (),
    engine_ok: bool = True,
    tier: str | None = None,
    strong_only: bool = False,
    min_strength: float | None = None,
    reasons: dict[str, str] | None = None,
    job_id: str = "",
    jobs: Iterable[Mapping[str, Any]] = (),
    use_band_selector: bool = True,
    automatic: bool = False,
) -> Route | None:
    """The best candidate route, or ``None`` (reviewer unavailable). ``reasons`` as in :func:`candidate_routes`."""
    picked = candidate_routes(
        routes,
        authors=authors,
        now=now,
        repo=repo,
        exclude_families=exclude_families,
        engine_ok=engine_ok,
        tier=tier,
        strong_only=strong_only,
        min_strength=min_strength,
        reasons=reasons,
        job_id=job_id,
        jobs=jobs,
        use_band_selector=use_band_selector,
        automatic=automatic,
    )
    return picked[0] if picked else None


# ---------------------------------------------------------------------------
# Convergence.
# ---------------------------------------------------------------------------


def is_sibling_branch(name: str) -> bool:
    """Whether ``name`` is a legacy ``<branch>-rN`` continuation sibling."""
    return bool(_SIBLING_RE.search(str(name or "")))


def same_branch(head_branch: str) -> str:
    """The branch a fix round runs on: the delivered branch itself, never a sibling."""
    branch = str(head_branch or "").strip()
    if not branch:
        raise ValueError("a fix round needs the delivered branch")
    return branch


RULE_CHILD_OVER_LIMIT = "review_children_over_limit"

#: S6 (2026-11-07): a review child pushed code onto the author's branch. The doctor
#: escalated this once with three options; the reviewer loop now emits the same question.
RULE_REVIEW_OVERREACH = "review_overreach"
_S6_ARTIFACT_PREFIXES = ("REVIEW_VERDICT_", "review-verdict-")
_S6_ARTIFACT_DIRS = ("", ".hive/review")
_S6_OPTIONS = (
    {"id": "ratify", "label": "keep the reviewer's commit; re-review the tip"},
    {"id": "revert", "label": "revert on <branch>-s6-revert; re-review the delivered head"},
    {"id": "superseded", "label": "close the row as superseded, with the proof"},
)


def _s6_artifact(path: Any) -> bool:
    clean = str(path or "").replace("\\", "/")
    while clean.startswith("./"):
        clean = clean[2:]
    directory, _, base = clean.rpartition("/")
    return (
        bool(base)
        and directory in _S6_ARTIFACT_DIRS
        and base.endswith(".json")
        and any(base.startswith(prefix) for prefix in _S6_ARTIFACT_PREFIXES)
    )


def _same_commit(left: Any, right: Any) -> bool:
    """Same commit, accepting an abbreviation only when it is at least 12 hex chars.

    12 is the git default abbreviation floor: shorter prefixes are ambiguous
    enough that equating them could hide a reviewer commit on an unrelated head.
    """
    a = str(left or "").strip().lower()
    b = str(right or "").strip().lower()
    if not a or not b:
        return False
    if a == b:
        return True
    short, full = (a, b) if len(a) <= len(b) else (b, a)
    return len(short) >= 12 and len(full) >= 40 and full.startswith(short)


#: The ref prefix a READ-ONLY review child pushes its verdict artifact to
#: (``review/<head branch>-<job id>``); ``doctor_head_match.REVIEW_REF_PREFIX``.
_REVIEW_REF_PREFIX = "review/"


def _pushed_ref(result: Mapping[str, Any]) -> str:
    """The branch a child's push went to: ``remote_ref`` without ``refs/heads/``, else ``pushed_ref``/``ref``.

    ``result.branch`` is the reviewer's LOCAL workspace branch, never the pushed
    ref (live 2026-11-07, S6-POLICY), so it is not read here.
    """
    return _branch_name(result.get("remote_ref") or result.get("pushed_ref") or result.get("ref"))


def _branch_name(value: Any) -> str:
    """A branch name without a leading ``refs/heads/`` (both sides of the S6 compare use it)."""
    ref = str(value or "").strip()
    return ref[len("refs/heads/") :] if ref.startswith("refs/heads/") else ref


def _pushed_to_own_review_ref(result: Mapping[str, Any], author_branch: Any) -> bool:
    """The child pushed to its OWN ``review/...`` ref, never the author's branch (doctor S6 parity).

    A substring match (``"review/" in ref``) also skipped a push to an AUTHOR
    branch that merely contains ``review/`` (``hv/review/x``) -- exactly the
    overreach S6 exists to catch. The ref must START with ``review/`` and must
    not be the author's own branch; no recorded ref answers False.
    """
    ref = _pushed_ref(result)
    return ref.startswith(_REVIEW_REF_PREFIX) and ref != _branch_name(author_branch)


def _s6_child_head(child: Mapping[str, Any], result: Mapping[str, Any]) -> str:
    """The head the child's push left: the verified remote sha first (doctor ``_child_head``), lower-cased."""
    if result.get("remote_verified") is True and str(result.get("remote_sha") or "").strip():
        return str(result["remote_sha"]).strip().lower()
    return (
        str(result.get("head_sha") or result.get("remote_sha") or result.get("head") or child.get("head_sha") or "")
        .strip()
        .lower()
    )


def _pushed_nothing(result: Mapping[str, Any], child_head: str) -> bool:
    """Whether the child's push moved nothing of its own: the head it left is the base it checked out.

    Proven two ways, either enough: the recorded ``base_sha`` IS the pushed head (the worker's finalizer
    writes the checkout base and the verified remote sha side by side), or the finalizer recorded an
    explicitly EMPTY commit list and an explicitly EMPTY file list. A result that records neither (an older
    finalizer, no ``commits`` key) proves nothing and the S6 question stands.
    """
    base = str(result.get("base_sha") or "").strip().lower()
    if base and _same_commit(child_head, base):
        return True
    commits = result.get("commits")
    files = result.get("files_changed")
    return isinstance(commits, list) and not commits and isinstance(files, list) and not files


def review_overreach_decision(row: Mapping[str, Any], children: Iterable[Mapping[str, Any]]) -> dict[str, Any] | None:
    """S6: a review child pushed CODE onto the author's branch, or None.

    A ``review/`` ref push, a verdict-artifact-only push and a push that left the
    branch at the commit the child checked out (:func:`_pushed_nothing`) are not
    overreach. A code push is one question to the owner with the commit/files and
    the three options (ratify, revert on a sibling, or superseded).
    """
    branch = str(row.get("head_branch") or "").strip()
    row_head = str(row.get("head_sha") or row.get("delivered_head") or "").strip().lower()
    for child in children or ():
        if not isinstance(child, Mapping) or not str(child.get("kind") or "").startswith("review:"):
            continue
        result = _result_dict(child.get("result"))
        if not result.get("pushed") or result.get("read_only") is True:
            continue
        if _pushed_to_own_review_ref(result, branch):
            continue  # the child's own verdict ref; the author's branch never moved
        child_head = _s6_child_head(child, result)
        same_head = _same_commit(child_head, row_head)
        if not child_head or same_head:
            continue
        if _pushed_nothing(result, child_head):
            # 2026-11-12: 25 of 27 live S6 questions were children whose "push" left the branch at the very
            # commit they checked out (``remote_sha == base_sha``, ``commits: []``, ``files_changed: []``):
            # the branch tip had moved past the row's delivered head BEFORE the child ran (a fix round, a
            # refresh), and the empty file list fell through the artifact-only check below as
            # "(no file list recorded)". Nothing of the child's is on the branch: no question.
            continue
        files = [str(f) for f in (result.get("files_changed") or []) if str(f or "").strip()]
        other = sorted({f for f in files if not _s6_artifact(f)})
        if files and not other:
            continue  # verdict artifacts only: nothing for a person to judge
        commits = result.get("commits") if isinstance(result.get("commits"), list) else []
        shown = other or files
        listed = ", ".join(shown[:8]) or "(no file list recorded)"
        if len(shown) > 8:
            listed += f" (+{len(shown) - 8} more)"
        question = (
            f"Review child {child.get('id')} pushed {child_head[:7]} onto {branch or 'the author branch'} "
            f"({len(commits)} commit(s); files: {listed}) on top of the delivered head {row_head[:7]}. "
            "RATIFY (keep it and re-review the tip) | REVERT (a new revert commit on a sibling, never rewrite "
            "the author branch) | SUPERSEDED (close the row with proof)."
        )
        return {
            "rule": RULE_REVIEW_OVERREACH,
            "action": "ask_human",
            "tier": "needs_approval",
            "inputs": {
                "branch": branch or None,
                "child_id": child.get("id"),
                "pushed_head": child_head or None,
                "author_head": row_head or None,
                "files": files,
                "non_artifact_files": other,
                "commit_count": len(commits),
            },
            "outcome": {"question": question, "options": [dict(o) for o in _S6_OPTIONS]},
        }
    return None


ACT_CANCEL_REVIEW_CHILD = "cancel_review_child"
DEFAULT_CHILD_LIMIT = 2

# ---------------------------------------------------------------------------
# A fix-round child is not a work item of its own (2026-11-12).
#
# ``fix_round_same_branch`` submits the round as a build row with
# ``base_branch == head_branch`` (``live_reviewer.fix_round_spec``): its delivery
# IS the parent's branch tip. Reviewing it alone compares the head with itself,
# which is why the submit handler refuses ``review_base_is_head`` -- and live
# (13:30Z) every one of the 15 rows so refused on each tick was such a child:
# ``done`` or ``needs-review``, ``awaiting_review`` for up to 61 h, re-picked
# every tick (a route slot spent, then the refusal) while its parent sat held
# ``superseded_on_branch`` behind it. The child is settled instead: cancelled
# with the superseded proof the bus takes for a done row (``superseded_by`` the
# parent, ``branch_tip`` the worker-verified tip the child delivered), so the
# lifecycle closes it and the parent is the branch's one open row again.
# ---------------------------------------------------------------------------

RULE_BASE_IS_HEAD = "review_base_is_head"
ACT_CLOSE_FIX_ROUND = "close_fix_round_child"
#: the bus's one accepted ``done -> cancelled`` shape (``hive.bus.routers.admin._superseded_done_close``)
SUPERSEDED_ON_BRANCH = "superseded_on_branch"
PROVEN_HEAD_IN_TIP = "head is ancestor of branch tip"
_FIX_ROUND_STATUSES = frozenset({"done", "needs-review"})
_AUTHORING_KIND_PREFIXES = ("build:", "fix:")
_FIX_ROUND_DESCRIPTION = "FIX ROUND"


def _is_fix_round_child(job: Mapping[str, Any], parent: Mapping[str, Any] | None) -> bool:
    """A build row whose base IS its head branch, filed under a parent authoring row of that branch."""
    branch = str(job.get("head_branch") or "").strip()
    base = str(job.get("base_branch") or "").strip()
    if not branch or base != branch:
        return False
    if not str(job.get("parent_job_id") or "").strip():
        return False
    kind = str(job.get("kind") or "").strip().lower()
    if not kind.startswith(_AUTHORING_KIND_PREFIXES):
        return False
    if parent is None:
        # the tick's listing may not carry the parent: the brief the fix-round handler wrote is the other proof
        return str(job.get("description") or "").lstrip().upper().startswith(_FIX_ROUND_DESCRIPTION)
    if not str(parent.get("kind") or "").strip().lower().startswith(_AUTHORING_KIND_PREFIXES):
        return False
    return str(parent.get("head_branch") or "").strip() == branch


def fix_round_settlement(
    row: Mapping[str, Any], job: Mapping[str, Any], parent: Mapping[str, Any] | None
) -> dict[str, Any] | None:
    """The ``close_fix_round_child`` decision for a delivered fix-round child, or ``None``.

    ``row`` is the lifecycle row, ``job`` its bus row, ``parent`` the bus row its
    ``parent_job_id`` names (``None`` when the listing lacks it). Decided only
    for a delivered child (``done`` / ``needs-review``) whose worker verified
    the remote tip it delivered (``remote_verified`` and ``remote_sha ==
    head_sha``): that record is the proof the close carries -- the head WAS the
    branch tip, so it is an ancestor of whatever the tip is now. Lane B is the
    handler's and the executor's gate, as for every reviewer action.
    """
    if not isinstance(job, Mapping) or not _is_fix_round_child(job, parent):
        return None
    status = str(job.get("status") or row.get("status") or "").strip()
    if status not in _FIX_ROUND_STATUSES:
        return None
    result = _result_dict(job.get("result"))
    head = str(result.get("head_sha") or row.get("head_sha") or "").strip().lower()
    remote = str(result.get("remote_sha") or "").strip().lower()
    if not head or result.get("remote_verified") is not True or not _same_commit(remote, head):
        return None
    branch = str(job.get("head_branch") or "").strip()
    parent_id = str(job.get("parent_job_id") or "").strip()
    parent_status = str(parent.get("status") or "").strip() or None if isinstance(parent, Mapping) else None
    evidence = {
        "reason": SUPERSEDED_ON_BRANCH,
        "git_proven": PROVEN_HEAD_IN_TIP,
        "superseded_by": parent_id,
        "branch_tip": head,
        "head_sha": head,
        "head_branch": branch,
        "fix_round": True,
        "proof_source": "worker remote_verified at delivery: the head was the branch tip",
        "by": f"reviewer/{ACT_CLOSE_FIX_ROUND}",
    }
    return {
        "rule": RULE_BASE_IS_HEAD,
        "action": ACT_CLOSE_FIX_ROUND,
        "tier": TIER_AUTO,
        "inputs": {
            "repo": str(job.get("repo") or row.get("repo") or "") or None,
            "head_branch": branch,
            "base_branch": str(job.get("base_branch") or "").strip(),
            "head_sha": head,
            "status": status,
            "parent_job_id": parent_id,
            "parent_status": parent_status,
            "reason": "base is head: a fix round delivered onto its parent's branch; the parent row carries the review",
        },
        "outcome": {
            "evidence": evidence,
            "reason": (
                f"fix round {_short_id(job.get('id'))} delivered {head[:12]} onto {branch}; "
                f"its parent {_short_id(parent_id)} is the branch's work item and is judged at the tip"
            ),
        },
    }


_LIVE_CHILD_STATUSES = frozenset({"queued", "offered", "claimed", "running"})


def extra_review_children(
    children: Iterable[Mapping[str, Any]], limit: int = DEFAULT_CHILD_LIMIT
) -> list[Mapping[str, Any]]:
    """The live review children past ``limit`` (S15), extras returned oldest-first.

    A row with more live review children than the limit is stuck: the extras
    can only duplicate the verdict. Keep the ``limit`` oldest (they have had the
    most time to produce a verdict) and cancel the newer rest, ordered oldest
    first so the batch is deterministic. The parent and branch are untouched.
    """
    live = [
        child
        for child in children or ()
        if isinstance(child, Mapping)
        and str(child.get("kind") or "").startswith("review:")
        and str(child.get("status") or "") in _LIVE_CHILD_STATUSES
    ]
    limit = max(1, int(limit))
    if len(live) <= limit:
        return []

    def _started(child):
        try:
            return float(child.get("started_at"))
        except (TypeError, ValueError):
            return float("inf")

    live.sort(key=lambda child: (_started(child), str(child.get("id") or "")))
    return live[limit:]


def _severity(finding: Any) -> str:
    if isinstance(finding, Mapping):
        raw = finding.get("severity") or finding.get("level") or ""
    else:
        raw = str(finding or "").split(":", 1)[0]
    return str(raw or "").strip().lower()


def _rank(severity: str) -> int:
    """Position on the scale; an unknown severity ranks as blocking (fail closed)."""
    return SEVERITY_ORDER.index(severity) if severity in SEVERITY_ORDER else len(SEVERITY_ORDER)


def worst_severity(findings: Iterable[Any]) -> str | None:
    worst = None
    for finding in findings:
        severity = _severity(finding)
        if worst is None or _rank(severity) > _rank(worst):
            worst = severity
    return worst


@dataclass(frozen=True)
class ConvergenceAction:
    action: str
    round: int
    next_round: int | None
    branch: str | None
    worst_severity: str | None
    follow_up: tuple[Any, ...] = ()
    question: str | None = None
    human: str | None = None
    reason: str = ""
    max_rounds: int = DEFAULT_MAX_ROUNDS

    def as_dict(self) -> dict[str, Any]:
        out = asdict(self)
        out["follow_up"] = list(self.follow_up)
        return out


def review_convergence(
    round: int,
    findings: Iterable[Any],
    *,
    verdict: str = "",
    max_rounds: int | None = None,
    env: Mapping[str, str] | None = None,
    job_id: str = "",
    head_branch: str | None = None,
    repo_owner: str = "operator",
) -> ConvergenceAction:
    """Pure convergence rule: what happens after ``round`` completed review rounds.

    ``findings`` are the open findings (dicts with ``severity`` or
    ``"<severity>: text"`` strings). ``verdict`` is the reviewer's word; a
    request for changes costs a round even with no listed finding. A finding
    whose severity is not on the scale is treated as blocking.

    * nothing blocking and no request for changes: merge, with a follow-up
      item for every open (low/medium) finding;
    * blocking and below the cap: one more fix round on the SAME branch;
    * at the cap: worst finding at or below medium merges with a follow-up
      item; anything higher is one question to ``repo_owner``.
    """
    cap = int(max_rounds) if max_rounds is not None else globals()["max_rounds"](env)
    cap = cap if cap >= 1 else DEFAULT_MAX_ROUNDS
    done = max(0, int(round))
    items = tuple(findings)
    worst = worst_severity(items)
    word = review_queue.verdict_word(verdict)
    blocking = any(_severity(f) not in NON_BLOCKING_SEVERITIES for f in items)
    requested = word in CHANGES_WORDS or blocking
    branch = same_branch(head_branch) if head_branch else None

    if not requested:
        if items:
            return ConvergenceAction(
                ACT_ACCEPT_LOW_FINDINGS,
                done,
                None,
                branch,
                worst,
                items,
                reason="no blocking finding; merge and file the rest as follow-up",
                max_rounds=cap,
            )
        return ConvergenceAction(ACT_MERGE_READY, done, None, branch, None, reason="no open findings", max_rounds=cap)
    if done < cap:
        return ConvergenceAction(
            ACT_FIX_ROUND,
            done,
            done + 1,
            branch,
            worst,
            reason=f"round {done + 1} of {cap} on the same branch",
            max_rounds=cap,
        )
    if worst is None or worst in NON_BLOCKING_SEVERITIES:
        return ConvergenceAction(
            ACT_ACCEPT_LOW_FINDINGS,
            done,
            None,
            branch,
            worst,
            items,
            reason=f"review cap ({cap}) reached; remaining findings at or below medium",
            max_rounds=cap,
        )
    question = (
        f"{job_id or 'row'}: {done} rounds, {worst} finding still open after the review cap ({cap}); "
        "merge anyway, split, or close?"
    )
    return ConvergenceAction(
        ACT_ASK_HUMAN,
        done,
        None,
        branch,
        worst,
        items,
        question=question,
        human=repo_owner,
        reason=f"review cap ({cap}) reached with a {worst} finding open",
        max_rounds=cap,
    )


# ---------------------------------------------------------------------------
# Legacy review adoption and verdict completion (doctor retirement 2026-11-08).
#
# The retired ``zc-doctor`` did two things no loop did (DOCTOR-RETIREMENT.md
# rows 6 and 7): it gave a legacy needs-review row the ``review_state`` block
# the review queue advances (``adopt_legacy_review_row``), and it completed a
# stuck row whose driver tail already held the verdict JSON
# (``complete_stuck_verdict_jobs``). Both are DECISIONS here -- pure, evidence
# carrying, and inert unless the reviewer loop's allow-list names them -- and
# the handlers that execute them live in :mod:`hive.cp.live_reviewer`.
# ---------------------------------------------------------------------------

ACT_ADOPT_LEGACY_REVIEW = "adopt_legacy_review"
ACT_COMPLETE_VERDICT = "complete_verdict_from_tail"
RULE_LEGACY_REVIEW = "legacy_review_adoption"
RULE_VERDICT_COMPLETION = "verdict_completion"

#: The one failure kind the verdict-completion decision heals: the delivery gate refused a run that
#: produced no edits even though the review (or fix) already answered in its own tail.
VERDICT_COMPLETION_FAILURE = "codex_delivery_failed"
VERDICT_COMPLETION_NO_EDITS = "produced no workspace edits"
#: Kinds the verdict completion never touches: those are the bus's own reconcilers' rows.
_VERDICT_COMPLETION_KIND_PREFIXES = ("review:", "verify:", "triage:")


_TAIL_REPAIR_WINDOW = 32768  # bytes of tail the truncation repair considers per ``{``
_MAX_JSON_DEPTH = 64  # nesting a verdict object could plausibly reach; more is noise
_TAIL_REPAIR_ATTEMPTS = 64  # ``{`` positions the truncation repair tries, from the tail


def verdict_from_tail(tail: Any) -> dict[str, Any] | None:
    """The LAST JSON object carrying a ``verdict`` key in a driver tail, or ``None``.

    A port of the doctor's ``extract_verdict_from_tail``: it tolerates leading
    prose and trailing noise (the driver's token line), and ``raw_decode`` walks
    every ``{`` so a nested findings object inside pretty-printed output is never
    mistaken for the verdict. Never raises.
    """
    text = str(tail or "").strip()
    if not text:
        return None
    try:
        parsed = json.loads(text)
    except (TypeError, ValueError):
        parsed = None
    if isinstance(parsed, dict) and "verdict" in parsed:
        return parsed
    decoder = json.JSONDecoder()
    last: dict[str, Any] | None = None
    idx = text.find("{")
    # Bounded: each ``{`` costs one raw_decode over the remaining suffix, so an
    # adversarial tail of 8000 braces cost 2.1s. A driver tail carries its verdict
    # within the first handful of objects; past the cap the input is noise.
    attempts = 0
    # Every pass advances ``idx`` by at least one, whichever branch runs (a failed
    # ``raw_decode`` scans from ``start + 1``; a success resumes after ``start + end``,
    # and ``raw_decode`` never returns end <= 0 for a ``{``-prefixed string). The
    # ``next_idx <= idx`` belt-and-braces guard below makes that termination a
    # property of the code rather than a property of the JSON library: on any
    # input, including a library that reported a bogus ``end``, this loop ends.
    while idx != -1 and attempts < _TAIL_REPAIR_ATTEMPTS:
        attempts += 1
        start = idx
        try:
            obj, end = decoder.raw_decode(text[start:])
        except ValueError:
            next_idx = text.find("{", start + 1)
        else:
            if isinstance(obj, dict) and "verdict" in obj:
                last = obj
            next_idx = text.find("{", start + max(int(end), 1))
        if next_idx != -1 and next_idx <= idx:
            break  # cannot happen for a conforming decoder; never spin if it does
        idx = next_idx
    if last is not None:
        return last
    # A tail CUT MID-OBJECT (the driver's output buffer fills, a token line lands
    # mid-stream): close every container that is still open, innermost first, and
    # try again from each ``{``. Appending a single ``}`` is not enough -- a cut
    # inside ``{"verdict": {"status": "ok"`` needs ``}}`` -- so the required
    # closers are derived from the text with a small scanner that respects string
    # literals and escapes (a ``}{`` inside a quoted finding is not structure).
    # There is deliberately NO whole-text pre-check for "is this a truncation":
    # any single window reads the wrong end of the text (a balanced prefix of one
    # window, or a depth-garbage one, used to drop a verdict cut off at the tail
    # -- review 2026-11-09). The cost stays bounded by the walk below: at most
    # ``_TAIL_REPAIR_ATTEMPTS`` candidates of ``_TAIL_REPAIR_WINDOW`` bytes each,
    # and ``_unclosed_closers`` aborts any candidate that nests past
    # ``_MAX_JSON_DEPTH`` ('{"a":' * 8000 costs one depth abort per candidate,
    # never the old quadratic per-brace scan).
    start = text.find("{")
    # The LAST verdict wins, so walk from the END: the driver writes its verdict at
    # the tail, and the per-``{`` scan never has to run thousands of times over a
    # pathological prefix ('{"a":' * 8000 took 2s forwards, 0ms backwards).
    starts = []
    while start != -1:
        starts.append(start)
        start = text.find("{", start + 1)
    for start in reversed(starts[-_TAIL_REPAIR_ATTEMPTS:]):
        candidate = text[start : start + _TAIL_REPAIR_WINDOW].rstrip()
        if not candidate.endswith("}"):
            closers = _unclosed_closers(candidate)
            if closers:
                try:
                    obj = json.loads(candidate + closers)
                except (TypeError, ValueError):
                    obj = None
                if isinstance(obj, dict) and "verdict" in obj:
                    return obj
    return None


def _unclosed_closers(fragment: str) -> str:
    """The closing brackets ``fragment`` needs, innermost first (``""`` if balanced or broken).

    A depth counter is not enough: an escaped quote or a bracket inside a string
    would close the wrong container. This walks the fragment character by
    character, skipping string bodies, and returns the closers for whatever is
    still open. Returns ``""`` when the brace/quote nesting is inconsistent (an
    unbalanced string, a stray closer), so a garbage fragment is never "repaired"
    into a plausible-looking object.
    """
    stack: list[str] = []
    in_string = False
    escaped = False
    for char in fragment:
        if len(stack) > _MAX_JSON_DEPTH:
            return ""  # deeper than any real verdict: not a truncation we repair
        if in_string:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == '"':
                in_string = False
            continue
        if char == '"':
            in_string = True
        elif char in "{[":
            stack.append("}" if char == "{" else "]")
        elif char in "}]":
            if not stack or stack[-1] != char:
                return ""  # a closer that matches nothing: not a truncation
            stack.pop()
    if in_string:
        return ""  # an unterminated string cannot be closed unambiguously
    return "".join(reversed(stack))


def _result_dict(value: Any) -> dict[str, Any]:
    """A job ``result`` as a dict (the bus hands some dialects JSON text)."""
    if isinstance(value, Mapping):
        return dict(value)
    if isinstance(value, (str, bytes)):
        try:
            parsed = json.loads(value)
        except (TypeError, ValueError):
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def _not_reviewable_reason(row: Mapping[str, Any], result: Mapping[str, Any]) -> str:
    """Why this row is not work waiting for a review at all (``""`` when it may be adopted)."""
    if row.get("lane_b_excluded") is True:
        return "lane_b_excluded"
    if not str(row.get("head_branch") or "").strip():
        return "no_head_branch"
    if review_queue.is_review_kind(dict(row)):
        return "review_of_review"
    if str(row.get("kind") or "").strip().lower().startswith(("triage:", "verify:")):
        return "not_a_work_row"
    if review_queue.is_empty_delivery(dict(row)):
        return "empty_delivery"
    state = review_queue.review_state(dict(row))
    if state is not None and state.get("review_job_id"):
        return "review_in_flight"
    if state is not None and state.get("approved"):
        return "already_approved"
    # A complete or resolved block is the queue's own; only a partial one is repaired.
    if _result_dict(result).get("review_state") is not None and review_queue.usable_review_state(dict(row)) is not None:
        return "review_state_present"
    return ""


def _short_id(value: Any, width: int = 12) -> str:
    """``value`` cut to ``width`` chars for an evidence line; ``"unnamed"`` when empty.

    Every decision carries a human-readable reason, so a row without a usable id
    must still read as a sentence rather than as a stray double space.
    """
    text = str(value or "").strip()
    return text[:width] if text else "unnamed"


def legacy_adoption_decision(row: Mapping[str, Any], *, now: float) -> dict[str, Any] | None:
    """``{"reason", "action", "tier", "rule", "inputs", "outcome"}`` for a row this loop may ADOPT.

    ``None`` when the row is already the queue's (a complete ``review_state``),
    a review in flight, an approval, an empty delivery, or a review/triage/verify
    row -- exactly the doctor's gates. The decision carries the ``review_state``
    block it would write (``review_queue.adoption_review_state``, which REPAIRS
    a partial block rather than skipping the row) so the handler writes what the
    loop decided, never a second derivation of it.
    """
    if not isinstance(row, Mapping) or str(row.get("state") or "") != State.AWAITING_REVIEW:
        return None
    if row.get("lane_b_excluded") is True or bus_client.exclusion_reason(row):
        return None
    result = _result_dict(row.get("result"))
    if _not_reviewable_reason(row, result):
        # every gate (lane B, no head, a review of a review, an empty delivery, a
        # review in flight, an approval, a complete block) forbids the adoption
        return None
    job = dict(row)
    job.setdefault("id", str(row.get("job_id") or ""))
    if not str(job.get("head_sha") or "").strip():
        job["head_sha"] = result.get("head_sha") or result.get("head") or None
    state = review_queue.adoption_review_state(job, now=now)
    if not isinstance(state, dict):
        return None
    head = str(state.get("adopted_head") or "").strip()
    what = "repair" if state.get("repaired_from") else "adopt"
    return {
        "reason": f"{what} legacy needs-review row {_short_id(job.get('id'))}: {state.get('adopted_from') or 'unknown'}",
        "action": ACT_ADOPT_LEGACY_REVIEW,
        "tier": TIER_AUTO,
        "rule": RULE_LEGACY_REVIEW,
        "inputs": {
            "repo": str(row.get("repo") or ""),
            "head_branch": str(row.get("head_branch") or ""),
            "head_sha": head,
            "review_state": state,
            "adopted_from": state.get("adopted_from"),
            "repair": what == "repair",
            "status": row.get("status"),
            "kind": row.get("kind"),
            "expected_result_fields": {key: result.get(key) for key in ("review_state", "head_sha", "head", "commits")},
        },
        "outcome": {
            "evidence": {
                "adopted_head": head,
                "author": state.get("author"),
                "author_family": state.get("author_family"),
                "adopted_from": state.get("adopted_from"),
                "repaired_from": state.get("repaired_from"),
                "attempt": state.get("attempt"),
                "max_attempts": state.get("max_attempts"),
            }
        },
    }


def verdict_completion_decision(row: Mapping[str, Any], *, now: float) -> dict[str, Any] | None:
    """``{"reason", ...}`` for a stuck row whose own tail already holds the verdict, or ``None``.

    The gates are the doctor's: an ``awaiting_review`` row whose result says
    ``failure_reason == codex_delivery_failed`` (or whose error is the
    "produced no workspace edits" sentence), that carries NO ``result.verdict``
    yet, and whose ``result.tail`` parses to a verdict object. A review/verify/
    triage row is the bus's own reconciler's, and lane B is never touched. The
    parsed verdict is recorded as an observation. Closing the work still requires independent proof.
    """
    if not isinstance(row, Mapping) or str(row.get("state") or "") != State.AWAITING_REVIEW:
        return None
    if row.get("lane_b_excluded") is True or bus_client.exclusion_reason(row):
        return None
    if str(row.get("kind") or "").strip().lower().startswith(_VERDICT_COMPLETION_KIND_PREFIXES):
        return None
    result = _result_dict(row.get("result"))
    if result.get("verdict") is not None:
        return None
    failure = str(result.get("failure_reason") or row.get("failure_reason") or "").strip()
    error = str(result.get("error") or "").strip().lower()
    # TWO triggers, EITHER one enough (the doctor's own pair): the delivery gate's
    # failure kind, or the driver sentence naming the same condition. Written
    # positively first so the polarity cannot be misread; the "neither" case is
    # what declines the row.
    triggered = failure == VERDICT_COMPLETION_FAILURE or VERDICT_COMPLETION_NO_EDITS in error
    if not triggered:
        return None
    verdict = verdict_from_tail(result.get("tail"))
    if verdict is None:
        return None
    job_id = str(row.get("job_id") or row.get("id") or "")
    head = str(verdict.get("head") or verdict.get("head_sha") or "").strip()
    return {
        "reason": (
            f"driver tail of {job_id[:12]} holds verdict {verdict.get('verdict') or 'unknown'}"
            f" for head {head[:12] or 'unnamed'}. Work remains pending delivery verification."
        ),
        "action": "wait",
        "tier": TIER_AUTO,
        "rule": RULE_VERDICT_COMPLETION,
        "inputs": {
            "repo": str(row.get("repo") or ""),
            "head_branch": str(row.get("head_branch") or ""),
            "verdict": verdict,
            "verdict_head": head,
            "failure_reason": failure or VERDICT_COMPLETION_NO_EDITS,
        },
        "outcome": {
            "evidence": {
                "verdict": str(verdict.get("verdict") or ""),
                "verdict_head": head,
                "model": str(verdict.get("model") or ""),
                "confidence": verdict.get("confidence"),
                "failure_reason": failure or VERDICT_COMPLETION_NO_EDITS,
                "source": "result.tail",
            }
        },
    }


# ---------------------------------------------------------------------------
# The loop.
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ReviewRow:
    """What the loop needs to know about one ``awaiting_review`` row."""

    job_id: str
    delivered_head: str
    authors: tuple[str, ...] | list[str] = ()
    head_branch: str | None = None
    repo: str | None = None
    verdicts: tuple[Verdict, ...] | list[Verdict] = ()
    #: Paths between the verdict head and the delivered head; ``None`` = not proven.
    delta_files: tuple[str, ...] | list[str] | None = None
    review_rounds: int = 0
    findings: tuple[Any, ...] | list[Any] = ()
    repo_owner: str = "operator"
    #: The row's tier (complexity x diff, 2026-11-11: the review floor an advisory approve falls below).
    tier: str = ""
    tried: tuple[dict, ...] = ()
    signed_credit_models: frozenset[str] = frozenset()

    @classmethod
    def from_job(cls, job: Mapping[str, Any]) -> ReviewRow:
        """A row from a legacy bus job dict (``result`` JSON or dict)."""
        result = review_queue._result_dict(job.get("result"))
        head = review_queue.legacy_effective_head(dict(job), result)
        author = review_queue.legacy_author_model(dict(job), result)
        verdicts: list[Verdict] = []
        for source in review_queue.worker_review_sources(result):
            verdicts.extend(verdicts_from_evidence(source))
        state = result.get("review_state") if isinstance(result.get("review_state"), Mapping) else {}
        try:
            rounds = int(state.get("rounds") or result.get("review_rounds") or 0)
        except (TypeError, ValueError):
            rounds = 0
        findings = result.get("findings") if isinstance(result.get("findings"), list) else ()
        return cls(
            job_id=str(job.get("id") or ""),
            delivered_head=head,
            authors=[author] if author else [],
            head_branch=str(job.get("head_branch") or "") or None,
            repo=str(job.get("repo") or "") or None,
            verdicts=verdicts,
            review_rounds=rounds,
            findings=tuple(findings),
            tier=review_policy.tier_of(dict(job)),
            tried=tuple(t for t in state.get("tried", []) if isinstance(t, dict)),
        )


@dataclass
class Decision:
    """One replayable decision row (the ``decisions`` table's shape)."""

    job_id: str
    rule: str
    action: str
    tier: str
    mode: str
    inputs: dict[str, Any] = field(default_factory=dict)
    outcome: dict[str, Any] | None = None
    loop: str = LOOP_NAME
    id: str = field(default_factory=lambda: uuid.uuid4().hex)
    created_at: float = field(default_factory=time.time)

    def as_row(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "job_id": self.job_id,
            "loop": self.loop,
            "rule": self.rule,
            "action": self.action,
            "tier": self.tier,
            "mode": self.mode,
            "inputs_json": json.dumps(self.inputs, sort_keys=True, default=str),
            "outcome_json": None if self.outcome is None else json.dumps(self.outcome, sort_keys=True, default=str),
            "created_at": self.created_at,
        }


def sqlite_recorder(connection: sqlite3.Connection) -> Callable[[Decision], None]:
    """A recorder that writes decisions into the lifecycle ``decisions`` table."""

    def record(decision: Decision) -> None:
        row = decision.as_row()
        connection.execute(
            "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                row["id"],
                row["job_id"],
                row["loop"],
                row["rule"],
                row["action"],
                row["tier"],
                row["mode"],
                row["inputs_json"],
                row["outcome_json"],
                row["created_at"],
            ),
        )

    return record


class ReviewerLoop:
    """The reviewer loop object the runner drives.

    ``decide`` is pure. ``act`` records: nothing in ``off``, the decision in
    ``dry_run``, the decision plus the ``submit`` action's outcome in ``live``.
    """

    name = LOOP_NAME

    def __init__(
        self,
        *,
        mode: str | None = None,
        env: Mapping[str, str] | None = None,
        recorder: Callable[[Decision], Any] | None = None,
        submit: Callable[[Decision], Any] | None = None,
        max_rounds: int | None = None,
    ):
        chosen = loop_mode(env) if mode is None else str(mode).strip().lower()
        if chosen not in MODES:
            raise ValueError(f"{MODE_ENV} must be one of {MODES}, not {mode!r}")
        self.mode = chosen
        self.recorder = recorder
        self.submit = submit
        self.max_rounds = max_rounds if max_rounds is not None else globals()["max_rounds"](env)

    # -- decide (pure) -------------------------------------------------------

    def decide(
        self, row: ReviewRow, routes: Iterable[Route], *, now: float, engine_ok: bool = True, jobs=()
    ) -> Decision:
        routes = list(routes)
        # an approval from the author's own family (or a forbidden reviewer) never counts toward a quorum
        blocked = blocked_families(row.authors)
        # A signed, independently verified direct credit verdict may count even
        # when the generic Anthropic transports are barred from automatic work.
        credited = {
            m
            for m in row.signed_credit_models
            if review_policy.paid_review.independent(review_queue.family_of(m), row.authors)
        }
        verdicts = [
            v
            for v in row.verdicts
            if v.reviewer in credited or not (v.family in blocked and v.is_approve_of(v.head_sha))
        ]
        blocked = blocked - {review_queue.family_of(m) for m in credited}
        tier = row.tier or None
        head = head_decision(
            row.delivered_head, verdicts, delta_files=row.delta_files, tier=tier, author_families=sorted(blocked)
        )
        inputs: dict[str, Any] = {
            "delivered_head": row.delivered_head,
            "verdict_head": head.verdict_head,
            "delta": head.delta,
            "basis": head.basis,
            "authors": list(row.authors),
            "route": None,
            "reason": head.reason,
        }
        if head.action == ACT_CHANGES_REQUESTED:
            out = review_convergence(
                row.review_rounds,
                row.findings,
                verdict="request_changes",
                max_rounds=self.max_rounds,
                job_id=row.job_id,
                head_branch=row.head_branch,
                repo_owner=row.repo_owner,
            )
            inputs.update(out.as_dict())
            tier = TIER_APPROVAL if out.action == ACT_ASK_HUMAN else TIER_AUTO
            if out.action == ACT_FIX_ROUND:
                # The fix round itself is authored on a route picked for the fix,
                # not the review; the loop only names the branch it must stay on.
                inputs["branch"] = out.branch
            return Decision(row.job_id, RULE_CONVERGENCE, out.action, tier, self.mode, inputs)
        if head.action in ROUTE_ACTIONS:
            # A weak approval asks for a SECOND family: the families that already approved this head are not asked
            # again (a second gpt-oss approve never makes a quorum, so it was a wasted review), and the next local
            # family is tried before any API (fewest reviews, local first).
            approved = (
                sorted({v.family for v in row.verdicts if v.is_approve_of(row.delivered_head)})
                if head.reason == REASON_WEAK_APPROVAL
                else []
            )
            # 2026-11-12: a row with approvals at the head that do not meet its tier is asked only a reviewer
            # whose approve can complete it -- the top floor while no counted approval reaches it, else the
            # counting floor for the missing family (review_policy.next_review_floor; the merge gate's rule). Only
            # the families whose approvals COUNT are excluded then: an advisory approve of one family (a 0.71
            # Freebuff DeepSeek) never hides that family's strong route (deepseek-flash 0.864).
            approving = [v.reviewer for v in verdicts if v.is_approve_of(row.delivered_head)]
            floor = (
                review_policy.next_review_floor(
                    approving, tier, family_of=review_queue.family_of, author_families=sorted(blocked)
                )
                if tier
                else None
            )
            if floor is not None:
                inputs["review_floor"] = floor
                if approved:
                    approved = sorted(
                        review_policy.counted_families(
                            approving, tier, family_of=review_queue.family_of, author_families=sorted(blocked)
                        )
                    )
            # 2026-11-11: after an advisory approve of the delivered head, no weak review is asked again for it
            # -- the next ask is the reviewer at or above the tier floor that closes the row.
            strong_only = bool(tier) and any(
                v.is_approve_of(row.delivered_head) and review_policy.advisory(v.reviewer, tier) for v in row.verdicts
            )
            route_reasons: dict[str, str] = {}
            attempted = review_queue.tried_route_names({"tried": row.tried}, review_queue.load_roster())
            available_routes = [
                r
                for r in routes
                if not attempted.intersection(
                    {str(r.id or "").lower(), str(r.model or "").lower(), str(r.launch or "").lower()}
                )
            ]
            route = pick_route(
                available_routes,
                automatic=self.mode == "live",
                authors=row.authors,
                now=now,
                repo=row.repo,
                exclude_families=approved,
                engine_ok=engine_ok,
                tier=tier,
                strong_only=strong_only,
                min_strength=floor,
                reasons=route_reasons,
                job_id=row.job_id,
                jobs=jobs,
            )
            if approved:
                inputs["second_family_for"] = approved
            if route is None:
                if not any(str(author or "").strip() for author in row.authors):
                    route_reasons.update({route.id: "author_unknown" for route in routes})
                inputs["escalate_after_min"] = AWAITING_REVIEW_TIMEOUT_MIN
                inputs["reason"] = (
                    "reviewer ladder exhausted: all routes already tried"
                    if routes and not available_routes
                    else "no non-author route with headroom (burned, saturated or excluded)"
                )
                if route_reasons:
                    inputs["route_reasons"] = dict(sorted(route_reasons.items()))
                    inputs["candidate_routes_excluded"] = candidate_routes_excluded(
                        routes,
                        route_reasons,
                        now=now,
                        authors=row.authors,
                        exclude_families=approved,
                        min_strength=floor,
                    )
                    inputs["reason"] += ": " + route_reason_summary(route_reasons)
                    rejected, omitted = rejected_route_details(route_reasons, routes)
                    inputs["rejected_routes"] = rejected
                    if omitted:
                        inputs["rejected_routes_omitted"] = omitted
                return Decision(
                    row.job_id,
                    RULE_REVIEWER_UNAVAILABLE,
                    ACT_WAIT,
                    TIER_AUTO,
                    self.mode,
                    inputs,
                    outcome={"reasons": dict(sorted(route_reasons.items()))},
                )
            inputs["route"] = route.id
            inputs["route_launch"] = route.launch or route.id
            inputs["route_family"] = route.family
            inputs["route_price"] = route.price_total()
            from hive.core import route_select

            if route_select.enabled():
                inputs["route_band"] = route_select.ModelBands().band(route.model)
                inputs["route_reasons"] = dict(sorted(route_reasons.items())[:12])
            return Decision(row.job_id, RULE_HEAD_MATCH, head.action, TIER_AUTO, self.mode, inputs)
        rule = RULE_QUORUM if head.action == ACT_MERGE_READY else RULE_HEAD_MATCH
        return Decision(row.job_id, rule, head.action, TIER_AUTO, self.mode, inputs)

    # -- act -----------------------------------------------------------------

    def act(self, decision: Decision) -> dict[str, Any]:
        """Record ``decision`` under the loop's mode and return the outcome."""
        if self.mode == "off":
            return {"skipped": "off"}
        if self.mode == "dry_run":
            outcome: dict[str, Any] = {"dry_run": True}
        elif decision.action in ROUTE_ACTIONS or decision.action in (
            ACT_CARRY_VERDICT,
            ACT_MERGE_READY,
            ACT_ACCEPT_LOW_FINDINGS,
            ACT_FIX_ROUND,
            ACT_ASK_HUMAN,
        ):
            if self.submit is None:
                outcome = {"refused": "no submit action configured"}
            else:
                try:
                    result = self.submit(decision)
                except Exception as exc:  # noqa: BLE001 - the failure is the outcome
                    outcome = {"error": f"{type(exc).__name__}: {exc}"[:300]}
                else:
                    outcome = result if isinstance(result, dict) else {"result": result}
        else:
            outcome = {"waited": True}
        outcome = {**(decision.outcome or {}), **outcome}
        if decision.inputs.get("candidate_routes_excluded"):
            outcome["candidate_routes_excluded"] = decision.inputs["candidate_routes_excluded"]
        decision.outcome = outcome
        if decision.inputs.get("rejected_routes"):
            outcome = {**outcome, "rejected_routes": decision.inputs["rejected_routes"]}
            if decision.inputs.get("rejected_routes_omitted"):
                outcome["rejected_routes_omitted"] = decision.inputs["rejected_routes_omitted"]
            decision.outcome = outcome
        decision.mode = self.mode
        if self.recorder is not None:
            self.recorder(decision)
        return outcome

    def tick(self, rows: Iterable[ReviewRow], routes: Iterable[Route], *, now: float | None = None) -> list[Decision]:
        """Decide and act on every row (what the runner does per tick)."""
        stamp = time.time() if now is None else float(now)
        routes = list(routes)
        out = []
        for row in rows:
            decision = self.decide(row, routes, now=stamp)
            self.act(decision)
            out.append(decision)
        return out
