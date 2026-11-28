"""Failed rows: the doctor's ``sweep_orphan_failures`` as a disposition rule (retirement row 9).

The legacy doctor resubmitted failed rows nothing else would ever look at: a
``failed`` work row with no parent, classified by WHY its loop failed
(``hive.workers.loop_outcome.classify`` + ``decide``), then requeued, held,
parked for a person, or skipped. In the control plane a failed row derives the
lifecycle state ``closed``, so the disposition engine answered ``terminal,
wait`` for every one of them; the v2 table (``hive.cp.v2_rules``, R1-R10) is
the only stage that ever looked, and a failure it does not match waited for
ever. This module is the stage behind the v2 table: same classifier, same
decision table, every outcome either an EXECUTED remedy, an EXPLICIT close, or
a QUESTION to a person. Nothing it sees is left as a bare park.

Population (2026-11-11, the failed backlog): EVERY bus row in status ``failed``
that is not lane B and not owner-protected (:func:`hive.cp.disposition.dlq_protected`).
The doctor's sweep skipped children (``parent_job_id``) and report rows
(``review:``/``verify:``/``triage:``); 23 of the 64 rows of the 2026-11-11
backlog were children of a fix round and 10 were report rows, and nothing else
owned them. A report row is decided only while its parent is OPEN in the tick's
listing: a report whose parent settled is the review timers'
(:mod:`hive.cp.review_timers`), and a report whose parent is outside the
listing is unknown and left alone.

The class -> outcome map (``loop_outcome.decide`` plus the worker's own
structured ``failure_reason``; pinned by test):

==========================  ============================================================
class                       control-plane decision
==========================  ============================================================
author_failed, timeout,     ``resubmit_orphan_failure`` while under the auto-requeue cap
crash, killed_by_signal,    AND the submitter's retry budget (the failed host excluded;
provider_failed,            ``provider_failed`` and ``provider_credits_exhausted`` also
provider_credits_exhausted, name the model to route around: ``avoid_models`` /
daemon_fault                ``route_change``); then a question
reviewer_unavailable        ``wait`` until the backoff passed, then the resubmit
clone_failed,               ONE resubmit elsewhere, then a question
clone_transport_error,
suite_unmeasurable,
loop_unresolved
review_push_failed          a review child: resubmit it while its budget allows, else
                            close the report with evidence (the reviewer loop re-reviews
                            the parent's head)
empty_diff,                 ``close_with_evidence``: nothing to keep, nothing a retry
nothing_to_commit           would change
ai_attribution_trailer      a question naming the exact commits (never merged as is)
review_overreach            a question with the reason
delivery_integrity_check_   left to the stages before this one: the unpushed-head redo,
failed                      the engine's superseded close, else the v2 table's R3
false_integrity_failure     ``relabel_delivered``: a delivery_integrity row whose only
                            finding is an empty finalizer beside real evidence commits
                            (exit 0), AND the merge port proved the head branch's remote
                            tip IS the evidence commit and descends from the base: the
                            row goes back to ``needs-review`` as delivered (the reviewer
                            loop's); the port unable to answer = not this class
finalizer_error,            a question: work exists (in the workspace, unpushed) or a
push_rejected,              limit needs a person
review_too_large
exhausted_request_changes   a question: the author ladder is spent
approved_unmerged           leave: the merge train owns approved work
local-only commits          a question: rescue the preserved workspace, never requeue
any class at the cap        a question
unknown                     leave, named, with the recorded text (nothing a question
                            could carry; the doctor's blind "default" resubmit is not
                            ported)
==========================  ============================================================

A question is an ``ask_human`` decision whose rule names the class
(``orphan_failure:<class>:needs_human``). The decision logic
(:mod:`hive.cp.decision_logic`) does not close it as ``job_closed`` -- the
failed status is the premise of the question, not its answer -- it escalates it
to the named human with a deadline, after which the default action closes the
row with the evidence. A close is ``close_with_evidence`` with a
``failed_row_*`` close reason (:data:`hive.cp.live_registry.FAILED_ROW_CLOSE_REASONS`):
the row is cancelled with its evidence, the branch is kept. "Leave" is a
``wait`` decision whose rule names the class (``orphan_failure:<class>:leave``).

Bounds: the requeue counter is the bus row's own ``retry_count`` (the doctor
kept a private marker; the bus count is stricter, it counts every retry), the
bus refuses a requeue past ``max_retries`` itself (``skipped_retry_budget``)
and a row whose budget is spent is asked about instead of called for, the
runner caps resubmits per tick (``HIVE_CP_ORPHAN_PER_TICK``, default 2), and
the executor's allow-list, cooldown, lane-B gate and hourly budget apply. The
resubmit is inert until ``resubmit_orphan_failure`` is on
``HIVE_CP_LIVE_ACTIONS``; the close needs ``close_with_evidence`` there (it
is). ``HIVE_CP_ORPHAN_FAILURES=0`` turns the stage off.

The classifier runs on the tick's BUS row (it reads ``result.loop_result``,
which the lifecycle reconstruction does not keep) with no network: the MNEMOS
loop-event fetch the doctor made is replaced by "no events".
"""

from __future__ import annotations

import json
import os
import re
import time
from collections.abc import Callable, Iterable, Mapping
from typing import Any

from hive.cp import bus_client, disposition, failure_classes, live_registry
from hive.workers import loop_outcome

LOOP = "disposition"
ACT_RESUBMIT = "resubmit_orphan_failure"
ACT_RELABEL = live_registry.ACT_RELABEL_DELIVERED
ACT_ASK = disposition.Action.ASK_HUMAN.value
ACT_CLOSE = disposition.Action.CLOSE_WITH_EVIDENCE.value
ACT_WAIT = disposition.Action.WAIT.value
RULE_PREFIX = "orphan_failure:"
ENV = "HIVE_CP_ORPHAN_FAILURES"
PER_TICK_ENV = "HIVE_CP_ORPHAN_PER_TICK"
PER_TICK_DEFAULT = 2
STATUSES = frozenset({"failed"})
REPORT_KIND_PREFIXES = ("review:", "verify:", "triage:")
#: a report row is decided here only while its parent is in one of these (open, awaiting its report)
OPEN_PARENT_STATUSES = frozenset({"needs-review", "done", "queued", "offered", "claimed", "running"})

#: The worker's own structured ``failure_reason`` values that name a cause the
#: loop classifier cannot see (they are written by the worker or the review
#: gate, not by zoder's loop). When one of these is recorded it wins; any other
#: label (``reviewer_unavailable`` above all) is checked against the tail.
REVIEW_PUSH_FAILED = "review_push_failed"
SUITE_UNMEASURABLE = "suite_unmeasurable"
CLONE_TRANSPORT_ERROR = "clone_transport_error"
LOOP_UNRESOLVED = "loop_unresolved"
ATTRIBUTION_TRAILER = "ai_attribution_trailer"
REVIEW_OVERREACH = "review_overreach"
DELIVERY_INTEGRITY = failure_classes.DELIVERY_INTEGRITY_CHECK_FAILED
#: a delivery_integrity row that was a REAL delivery (2026-11-12): claimed only with the branch proof below
FALSE_INTEGRITY = failure_classes.FALSE_INTEGRITY_FAILURE
REASON_CLASSES = frozenset(
    {
        REVIEW_PUSH_FAILED,
        SUITE_UNMEASURABLE,
        CLONE_TRANSPORT_ERROR,
        LOOP_UNRESOLVED,
        ATTRIBUTION_TRAILER,
        REVIEW_OVERREACH,
        DELIVERY_INTEGRITY,
    }
)
#: The worker line's own cause labels (2026-11-11): a worker that can name the cause writes it as the
#: ``failure_reason`` and the proven class is read from the record, never re-derived from the tail.
#: ``no_commits_author`` carries ``result.author_error_kind``; a provider / context-window / rate-limit /
#: provider-rejected kind is the route's fault (``provider_failed``), an insufficient-credits kind is the
#: provider's spent account (``provider_credits_exhausted``), anything else is the author's (``author_failed``).
WORKER_REASON_CLASSES = {
    "finalizer_error": loop_outcome.FINALIZER_ERROR,
    "push_rejected": loop_outcome.PUSH_REJECTED,
    "zoder_daemon_fault": loop_outcome.DAEMON_FAULT,
    "review_diff_too_large": loop_outcome.REVIEW_TOO_LARGE,
    # 2026-11-12: the worker's label for an author turn the provider answered with HTTP 402
    "provider_credits_exhausted": loop_outcome.PROVIDER_CREDITS_EXHAUSTED,
}
NO_COMMITS_AUTHOR = "no_commits_author"
ROUTE_FAULT_KINDS = frozenset({"provider_failed", "context_window", "rate_limited", "provider_rejected"})
CREDIT_FAULT_KINDS = frozenset({"insufficient_credits"})
#: the classes that name the model to route around on the resubmit (``avoid_models``)
ROUTE_FAULT_CLASSES = frozenset({loop_outcome.PROVIDER_FAILED, loop_outcome.PROVIDER_CREDITS_EXHAUSTED})

#: the doctor's ``requeue`` classes (``loop_outcome.decide``), plus the proven route faults
REQUEUE_CLASSES = frozenset(
    {
        loop_outcome.KILLED_BY_SIGNAL,
        loop_outcome.CLONE_FAILED,
        loop_outcome.AUTHOR_FAILED,
        loop_outcome.TIMEOUT,
        loop_outcome.CRASH,
        loop_outcome.REVIEWER_UNAVAILABLE,
        loop_outcome.PROVIDER_FAILED,
        loop_outcome.PROVIDER_CREDITS_EXHAUSTED,
        loop_outcome.DAEMON_FAULT,
    }
)
#: one automatic retry elsewhere, then a person (operator 2026-11-11)
ONE_RETRY_CLASSES = frozenset(
    {loop_outcome.CLONE_FAILED, CLONE_TRANSPORT_ERROR, SUITE_UNMEASURABLE, LOOP_UNRESOLVED, REVIEW_PUSH_FAILED}
)
#: nothing to keep and nothing a retry would change: closed with the evidence
CLOSE_CLASSES = frozenset({loop_outcome.EMPTY_DIFF, loop_outcome.NOTHING_TO_COMMIT})
#: the close reasons this stage hands ``close_with_evidence`` (``live_registry.FAILED_ROW_CLOSE_REASONS``)
CLOSE_REASON_PREFIX = "failed_row_"
CLOSE_REASON_REPORT = "failed_row_report"
#: the doctor's ``_WORKER_KINDS``: the agent kinds that claim work (its ``_online_worker_kinds``)
WORKER_KINDS = ("zeroclaw", "codex", "opencode")


def kinds_claimable(job: Mapping[str, Any], live_kinds: set[str]) -> bool:
    """False when the row names eligible kinds and none has an online worker (the doctor's ``_kinds_claimable``).

    Unset eligibility is claimable by any kind; a corrupt or malformed
    ``eligible_kinds`` is left for a human, never looped.
    """
    kinds = job.get("eligible_kinds")
    if isinstance(kinds, str):
        try:
            kinds = json.loads(kinds)
        except ValueError:
            return False
    if not kinds:
        return True
    if not isinstance(kinds, list):
        return False
    return bool({str(k) for k in kinds} & set(live_kinds))


def live_worker_kinds(agents: Iterable[Mapping[str, Any]] | None) -> set[str] | None:
    """The worker kinds with an ONLINE agent, or ``None`` when the listing cannot say.

    The doctor's ``_online_worker_kinds`` answered ``None`` when the bus could
    not list agents and the sweep then skipped nothing; an empty listing is
    read the same way, so a failed ``GET /v1/agents`` never parks every row
    that names a kind.
    """
    if not agents:
        return None
    out = {
        str(a.get("kind") or "")
        for a in agents
        if isinstance(a, Mapping)
        and str(a.get("kind") or "") in WORKER_KINDS
        and str(a.get("status") or "").lower() != "offline"
    }
    return out or None


def enabled(env: Mapping[str, str] | None = None) -> bool:
    source = os.environ if env is None else env
    return str(source.get(ENV, "1")).strip().lower() not in {"0", "off", "false", "no"}


def per_tick(env: Mapping[str, str] | None = None) -> int:
    source = os.environ if env is None else env
    try:
        return max(0, int(source.get(PER_TICK_ENV, str(PER_TICK_DEFAULT))))
    except (TypeError, ValueError):
        return PER_TICK_DEFAULT


def _number(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _no_events(_job_id: str) -> None:
    """The classifier's event fetch, offline: a decide never makes a network call."""
    return None


def _result(job: Mapping[str, Any]) -> dict[str, Any]:
    res = loop_outcome._result_dict(dict(job))
    return res if isinstance(res, dict) else {}


def failed_host(job: Mapping[str, Any]) -> str:
    """The host that ran the failed attempt: ``claimed_host``, else the host part of the claim urn.

    Same rule as ``hive.cp.runner.claimed_host``: only ``urn:agent:<kind>:<host>:<session>``
    names a host, and a guess would exclude the wrong machine, so anything else is ``""``.
    """
    host = str(job.get("claimed_host") or "").strip()
    if host:
        return host
    parts = str(job.get("claimed_by") or job.get("claimed_agent") or "").split(":")
    if len(parts) >= 5 and parts[0] == "urn" and parts[1] == "agent":
        return parts[3].strip().lower()
    return ""


def is_report(job: Mapping[str, Any]) -> bool:
    return str(job.get("kind") or "").startswith(REPORT_KIND_PREFIXES)


def in_population(job: Mapping[str, Any]) -> bool:
    """Whether ``job`` (a BUS row) is a failure this stage decides: every failed row that is ours."""
    if not isinstance(job, Mapping):
        return False
    if str(job.get("status") or "") not in STATUSES:
        return False
    if disposition.dlq_protected(job):
        return False
    lane_b = disposition._lane_b_row(job) or job.get("lane_b_excluded") is True
    return not (lane_b or bus_client.exclusion_reason(job))


#: ``(bus row, evidence commit) -> True | False | None``: whether the head branch's tip on the remote IS the
#: evidence commit and descends from the base. ``None`` is "the port could not answer" and never relabels.
BranchProof = Callable[[Mapping[str, Any], str], bool | None]
_FULL_SHA = re.compile(r"^[0-9a-f]{40}$")
#: a definite proof is reused this long (the runner's unmerged-check TTL): the remote is read once per row
PROOF_TTL_S = 300.0
#: the port reads one tick may spend on branch proofs (two git commands each)
PROOF_PER_TICK_ENV = "HIVE_CP_RELABEL_PROOFS_PER_TICK"
PROOF_PER_TICK_DEFAULT = 20
#: (repo, head_branch, base ref, evidence sha) -> (read_at, verdict); only definite verdicts are kept
_PROOF_CACHE: dict[tuple[str, str, str, str], tuple[float, bool]] = {}


def proof_base_ref(job: Mapping[str, Any]) -> str:
    """The ref the evidence commit must descend from: the run's recorded ``base_sha``, else the base branch."""
    res = _result(job)
    base_sha = str(res.get("base_sha") or "").strip().lower()
    if _FULL_SHA.match(base_sha):
        return base_sha
    base = str(job.get("base_branch") or job.get("target_branch") or "").strip()
    return f"refs/heads/{base}" if base else ""


def port_branch_proof(job: Mapping[str, Any], sha: str, *, port: Any = None, now: float | None = None) -> bool | None:
    """Whether the head branch's remote tip IS ``sha`` and ``sha`` descends from the base (the merge port's answer).

    The same port the runner's unmerged check, the obsolete-delivery check and the merge train read
    (``live_mergetrain.get_port()``: ``current`` + ``is_ancestor``). ``True`` only when both facts are read;
    ``False`` when the tip moved or the commit is not on top of the base; ``None`` (fail closed: nothing is
    relabelled) when the port cannot answer -- no host configured, a transport failure, a missing ref
    (``MergeConflict`` from ``rev-parse``) or an evidence sha that is not a full object name. A definite
    answer is cached for :data:`PROOF_TTL_S`; an unknown is never cached.
    """
    from hive.cp import live_mergetrain  # local: the merge train imports the registry this module registers on

    repo = str(job.get("repo") or "").strip()
    branch = str(job.get("head_branch") or "").strip()
    base_ref = proof_base_ref(job)
    sha = str(sha or "").strip().lower()
    if not repo or not branch or not base_ref or not _FULL_SHA.match(sha):
        return None
    at = time.time() if now is None else float(now)
    key = (repo, branch, base_ref, sha)
    cached = _PROOF_CACHE.get(key)
    if cached and at - cached[0] < PROOF_TTL_S:
        return cached[1]
    try:
        port = port if port is not None else live_mergetrain.get_port()
        tip = str(port.current(repo, branch) or "").strip().lower()
        if not tip:
            return None
        verdict = tip == sha and bool(port.is_ancestor(repo, base_ref, sha))
    except Exception:  # noqa: BLE001 - PortUnavailable, MergeConflict (missing ref), anything: unknown, never a relabel
        return None
    _PROOF_CACHE[key] = (at, verdict)
    return verdict


def budgeted_branch_proof(limit: int | None = None, *, port: Any = None, now: float | None = None) -> BranchProof:
    """A :data:`BranchProof` over the merge port that answers at most ``limit`` uncached reads, then unknown.

    One per tick (``HIVE_CP_RELABEL_PROOFS_PER_TICK``, default 20): a cached verdict is free, every read past
    the budget is ``None`` and the row keeps its park until a later tick.
    """
    cap = per_tick_proofs() if limit is None else max(0, int(limit))
    spent = {"n": 0}

    def proof(job: Mapping[str, Any], sha: str) -> bool | None:
        at = time.time() if now is None else float(now)
        key = (
            str(job.get("repo") or "").strip(),
            str(job.get("head_branch") or "").strip(),
            proof_base_ref(job),
            str(sha or "").strip().lower(),
        )
        cached = _PROOF_CACHE.get(key)
        if not (cached and at - cached[0] < PROOF_TTL_S):
            if spent["n"] >= cap:
                return None
            spent["n"] += 1
        return port_branch_proof(job, sha, port=port, now=at)

    return proof


def per_tick_proofs(env: Mapping[str, str] | None = None) -> int:
    source = os.environ if env is None else env
    try:
        return max(0, int(source.get(PROOF_PER_TICK_ENV, str(PROOF_PER_TICK_DEFAULT))))
    except (TypeError, ValueError):
        return PROOF_PER_TICK_DEFAULT


def false_integrity_evidence(job: Mapping[str, Any]) -> str:
    """The evidence commit when the row has the false-failure SHAPE (:func:`hive.cp.failure_classes.false_integrity_evidence`)."""
    row = dict(job)
    row["result"] = _result(job)
    return failure_classes.false_integrity_evidence(row)


def cause_of(job: Mapping[str, Any], *, branch_proof: BranchProof | None = None) -> str:
    """The failure class of one failed row: the worker's structured reason when it names a cause, else the loop's.

    ``reviewer_unavailable`` is NOT a structured cause: it is the loop's label
    for "the loop stopped before a verdict", and the tail says why
    (:func:`hive.workers.loop_outcome.proven_cause`). So it, like every other
    unlisted label, is classified from the result.

    ``delivery_integrity_check_failed`` is ``false_integrity_failure`` only when
    the row has the false-failure shape AND ``branch_proof`` (the merge port)
    answers ``True`` for its evidence commit; no proof callable, an unknown or a
    ``False`` keeps the recorded reason.
    """
    res = _result(job)
    reason = str(res.get("failure_reason") or job.get("failure_reason") or "").strip().lower()
    if reason == DELIVERY_INTEGRITY:
        sha = false_integrity_evidence(job)
        if sha and branch_proof is not None and branch_proof(job, sha) is True:
            return FALSE_INTEGRITY
        return DELIVERY_INTEGRITY
    if reason in REASON_CLASSES:
        return reason
    if reason in WORKER_REASON_CLASSES:
        return WORKER_REASON_CLASSES[reason]
    if reason == NO_COMMITS_AUTHOR:
        kind = str(res.get("author_error_kind") or "").strip().lower()
        if kind in CREDIT_FAULT_KINDS:
            return loop_outcome.PROVIDER_CREDITS_EXHAUSTED
        if kind in ROUTE_FAULT_KINDS:
            return loop_outcome.PROVIDER_FAILED
        # the worker's own author_error names a route fault or the author's; the tail (zoder's cleanup
        # chatter) is never read over a structured record
        author_error = str(res.get("author_error") or "")
        if loop_outcome._PROVIDER_CREDITS_RE.search(author_error):
            return loop_outcome.PROVIDER_CREDITS_EXHAUSTED
        if loop_outcome._PROVIDER_FAILED_RE.search(author_error):
            return loop_outcome.PROVIDER_FAILED
        return loop_outcome.AUTHOR_FAILED
    return loop_outcome.classify(dict(job), events_fetcher=_no_events)


def offending_commits(job: Mapping[str, Any]) -> list[str]:
    """The commits an attribution question must name: the violations first, then every checked commit."""
    res = _result(job)
    attribution = res.get("attribution") if isinstance(res.get("attribution"), Mapping) else {}
    out: list[str] = []
    for item in attribution.get("violations") or ():
        if isinstance(item, Mapping):
            sha = str(item.get("sha") or item.get("commit") or "").strip()
            if sha:
                out.append(sha)
        elif isinstance(item, str) and item.strip():
            out.append(item.strip())
    if not out:
        for key in ("checked_commits", "commits"):
            for item in (attribution.get(key) if key == "checked_commits" else res.get(key)) or ():
                sha = str(item.get("sha") if isinstance(item, Mapping) else item or "").strip()
                if sha:
                    out.append(sha)
    seen: list[str] = []
    for sha in out:
        if sha not in seen:
            seen.append(sha)
    return seen


def _excerpt(job: Mapping[str, Any]) -> str:
    res = _result(job)
    for key in ("error", "tail", "raw", "failure_reason"):
        value = res.get(key)
        if isinstance(value, str) and value.strip():
            text = value.strip().splitlines()[-1] if key == "tail" else value.strip()
            return text[:200]
    return ""


def _parent_open(job: Mapping[str, Any], parent: Mapping[str, Any] | None) -> bool | None:
    """True/False when the parent is in the listing (open / settled), None when it is not known."""
    if not str(job.get("parent_job_id") or "").strip():
        return True  # no parent: nothing settles this row but this stage
    if parent is None:
        return None
    return str(parent.get("status") or "") in OPEN_PARENT_STATUSES


def _ask(job_id: str, cls: str, reason: str, evidence: dict[str, Any], *, who: str = "operator") -> dict[str, Any]:
    return {
        "rule": f"{RULE_PREFIX}{cls}:needs_human",
        "action": ACT_ASK,
        "tier": disposition.Tier.APPROVAL.value,
        "reason": f"orphan failure ({cls}): {reason}",
        "evidence": evidence,
        "question": f"{job_id}: {reason}",
        "human": who,
    }


def _close(cls: str, reason: str, evidence: dict[str, Any], close_reason: str) -> dict[str, Any]:
    return {
        "rule": f"{RULE_PREFIX}{cls}:close",
        "action": ACT_CLOSE,
        "tier": "automatic",
        "reason": f"orphan failure ({cls}): {reason}",
        "evidence": {**evidence, "close_reason": close_reason},
    }


def _leave(cls: str, why: str, evidence: dict[str, Any]) -> dict[str, Any]:
    return {
        "rule": f"{RULE_PREFIX}{cls}:leave",
        "action": ACT_WAIT,
        "tier": "automatic",
        "reason": f"orphan failure ({cls}): {why}",
        "evidence": evidence,
    }


def _resubmit(
    job: Mapping[str, Any],
    cls: str,
    requeues: int,
    cap: int,
    evidence: dict[str, Any],
    live_kinds: set[str] | None = None,
) -> dict[str, Any]:
    if live_kinds is not None and not kinds_claimable(job, live_kinds):
        # the doctor's ``_kinds_claimable`` skip (2026-10-29): a row only some worker KIND can take, with no
        # such worker online, is not requeued into a pool nothing claims from; it resumes when one returns
        kinds = job.get("eligible_kinds")
        return _leave(
            cls,
            f"eligible kinds {kinds!r} have no online worker (online: {sorted(live_kinds)}); "
            "the row resumes when such a worker comes back",
            {**evidence, "eligible_kinds": kinds, "live_worker_kinds": sorted(live_kinds)},
        )
    host = failed_host(job)
    model = str(job.get("claimed_model") or "").strip()
    if cls in ROUTE_FAULT_CLASSES and model:
        # the ROUTE failed the author (its provider failed, or its credit is spent): the next attempt must
        # not be claimed on the same model (``live_registry.avoid_models`` sends it when
        # HIVE_CP_LIVE_ROUTE_CHANGE is on)
        evidence = {**evidence, "avoid_models": [model], "route_change": True}
    return {
        "rule": f"{RULE_PREFIX}{cls}",
        "action": ACT_RESUBMIT,
        "tier": "automatic",
        "reason": f"orphan failure ({cls}): resubmit {requeues + 1} of {cap}, never on the host that failed it",
        "evidence": evidence,
        "failed_hosts": [host] if host else [],
    }


def _relabel(job: Mapping[str, Any], sha: str, evidence: dict[str, Any]) -> dict[str, Any]:
    """The ``relabel_delivered`` decision: the row is a delivered head the integrity check misread."""
    res = _result(job)
    commits = [str(c or "").strip().lower() for c in (res.get("commits") or []) if str(c or "").strip()]
    evidence = {
        **evidence,
        "evidence_commit": sha,
        "evidence_commits": commits or [sha],
        "head_branch": str(job.get("head_branch") or ""),
        "base_ref": proof_base_ref(job),
        "relabelled_from": DELIVERY_INTEGRITY,
        "proof": live_registry.RELABEL_PROOF,
    }
    return {
        "rule": f"{RULE_PREFIX}{FALSE_INTEGRITY}:relabel",
        "action": ACT_RELABEL,
        "tier": "automatic",
        "reason": (
            f"orphan failure ({FALSE_INTEGRITY}): the author committed and pushed {sha[:12]} itself and the finalizer "
            "had nothing to do; the remote tip of the head branch is that commit and it descends from the base: "
            "a real delivery, back to needs-review"
        ),
        "evidence": evidence,
    }


def orphan_failure_decision(
    job: Mapping[str, Any],
    *,
    now: float,
    parent: Mapping[str, Any] | None = None,
    branch_proof: BranchProof | None = None,
    live_kinds: set[str] | None = None,
) -> dict[str, Any] | None:
    """``{"rule", "action", "tier", "reason", "evidence", ...}`` for one failed row, or None.

    ``None`` is a row outside the population, or a report row whose parent is
    settled or unknown (the review timers' row). Every other row gets a
    decision: an executable resubmit, a timed hold, a close with evidence, a
    named leave, a relabel (a delivery the integrity check misread, proven on
    the remote through ``branch_proof``; no callable = no proof), or a question.

    ``live_kinds`` is the set of worker kinds with an online agent
    (:func:`live_worker_kinds` over the tick's listing; ``None`` when the bus
    could not say): a resubmit into a pool with no live worker of the row's
    ``eligible_kinds`` becomes a named leave, as the doctor's sweep skipped it.
    """
    if not in_population(job):
        return None
    report = is_report(job)
    parent_open = _parent_open(job, parent) if report else True
    if report and parent_open is not True:
        return None
    row = dict(job)
    job_id = str(row.get("id") or row.get("job_id") or "")
    cls = cause_of(row, branch_proof=branch_proof)
    retries = _number(row.get("retry_count"))
    requeues = int(retries) if retries is not None and retries >= 0 else 0
    budget_left = disposition._retry_budget_left(row)
    local_only = cls == loop_outcome.KILLED_BY_SIGNAL and loop_outcome.has_local_only_commits(row)
    ended = _number(row.get("ended_at"))
    since = max(0.0, float(now) - ended) if ended and ended > 0 else None
    evidence: dict[str, Any] = {
        "loop_class": cls,
        "requeues_so_far": requeues,
        "max_auto_requeues": loop_outcome.MAX_AUTO_REQUEUES,
        "retry_budget_left": budget_left,
        "local_commits_only": local_only,
        "kind": row.get("kind") or None,
        "parent_job_id": str(row.get("parent_job_id") or "") or None,
    }
    excerpt = _excerpt(row)
    if excerpt:
        evidence["recorded"] = excerpt

    # ---- the worker's structured causes --------------------------------------------
    if cls == FALSE_INTEGRITY:
        # the shape AND the remote proof held (cause_of): one relabel per row; a row the bus already
        # relabelled is no longer failed and never reaches this stage again
        return _relabel(row, false_integrity_evidence(row), evidence)
    if cls == DELIVERY_INTEGRITY:
        return _leave(
            cls,
            "the stages before this one own it: the unpushed-head redo, the engine's superseded close, "
            "else the v2 table's R3",
            evidence,
        )
    if cls == ATTRIBUTION_TRAILER:
        commits = offending_commits(row)
        evidence["commits"] = commits
        named = ", ".join(sha[:12] for sha in commits) or "the branch's commits (none recorded on the row)"
        return _ask(
            job_id,
            cls,
            f"commits carry an AI attribution trailer the worker could not strip: {named}; "
            "rewrite them on the branch (never merge as is) or close",
            evidence,
            who="repo_owner",
        )
    if cls == REVIEW_OVERREACH:
        return _ask(job_id, cls, f"the review child wrote to the author's branch; {excerpt or 'see the row'}", evidence)
    if cls in ONE_RETRY_CLASSES:
        if requeues < 1 and budget_left:
            return _resubmit(row, cls, requeues, 1, evidence, live_kinds)
        if report:
            return _close(
                cls,
                "the report's one retry is spent; its owner loop re-submits a fresh report for the parent",
                evidence,
                CLOSE_REASON_REPORT,
            )
        return _ask(job_id, cls, f"the one retry elsewhere is spent (retries {requeues}); {excerpt or cls}", evidence)

    # ---- the loop's classes (the doctor's table) -------------------------------------
    verdict = loop_outcome.decide(
        cls,
        requeues,
        reviewer_ok=lambda: True,  # route health is the reviewer loop's; the backoff and the cap bound it
        local_commits_only=local_only,
        since_failure=since,
    )
    evidence["doctor_verdict"] = verdict
    if verdict == "requeue" and cls in REQUEUE_CLASSES:
        if budget_left:
            return _resubmit(row, cls, requeues, loop_outcome.MAX_AUTO_REQUEUES, evidence, live_kinds)
        verdict = "needs_review"  # the submitter's budget is spent: calling the bus would only be refused
    if verdict == "hold":
        backoff = loop_outcome.requeue_backoff_sec(requeues)
        retry_at = (ended + backoff) if ended else float(now) + backoff
        evidence["retry_at"] = retry_at
        return {
            "rule": f"{RULE_PREFIX}{cls}:hold",
            "action": ACT_WAIT,
            "tier": "automatic",
            "reason": f"orphan failure ({cls}): held until the backoff passes, then resubmitted",
            "evidence": evidence,
        }
    if cls in CLOSE_CLASSES:
        return _close(
            cls,
            "the author changed nothing; nothing to keep and nothing a retry would change",
            evidence,
            f"{CLOSE_REASON_PREFIX}{cls}",
        )
    if report:
        # a failed report whose class is not a retry: its owner loop (reviewer / verifier) re-submits a
        # fresh report for the parent's head; the dead report is closed with its evidence
        return _close(
            cls, f"report failed ({cls}); the owner loop re-submits for the parent", evidence, CLOSE_REASON_REPORT
        )
    if verdict == "skip":
        return _leave(cls, "approved work waits for the merge train, never a requeue", evidence)
    if verdict == "needs_review":
        if local_only:
            why = "local-only commits: rescue the preserved workspace, a requeue would strand them"
        elif cls in REQUEUE_CLASSES and not budget_left:
            why = f"retry budget spent ({row.get('retry_count')}/{row.get('max_retries')}, the submitter's max_retries)"
        elif cls in REQUEUE_CLASSES:
            why = f"retry budget spent ({requeues}/{loop_outcome.MAX_AUTO_REQUEUES})"
        elif cls == loop_outcome.EXHAUSTED:
            why = "the author ladder is exhausted; re-plan, split or close"
        else:
            why = f"{cls}: a retry meets the same outcome"
        return _ask(
            job_id, cls, f"{why}; {excerpt or cls}" if excerpt and cls not in REQUEUE_CLASSES else why, evidence
        )
    # unknown: nothing in the record names a cause, so there is nothing a question could carry; the
    # named leave says so (the doctor's blind "default" resubmit is not ported)
    return _leave(cls, f"unclassified failure; a person decides; recorded: {excerpt or 'nothing'}", evidence)


def resubmit_orphan_failure(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Mapping[str, Any]:
    """Requeue one orphan failure, never on the host that failed it, or refuse.

    The bus keeps the retry budget (``skipped_retry_budget`` past
    ``max_retries``; no override is ever sent) and the row's own status is
    re-checked: only a row still ``failed`` is requeued. A route fault
    (``provider_failed``, ``provider_credits_exhausted``) names the model to
    route around; it is sent only when ``HIVE_CP_LIVE_ROUTE_CHANGE`` is on
    (``live_registry.avoid_models``).
    """
    from hive.cp import live_executor  # local: the executor imports this module's registry

    if not enabled():
        raise live_registry.Refused("orphan_failures_disabled")
    job_id = str(entry.get("job_id") or (row or {}).get("job_id") or "").strip()
    if not job_id:
        raise live_registry.Refused("no_job_id")
    inputs = entry.get("inputs") if isinstance(entry.get("inputs"), Mapping) else {}
    if (row or {}).get("lane_b_excluded") or bus_client.exclusion_reason(row or {}):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    if bus_client.exclusion_reason({"repo": inputs.get("repo")}):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    status = str((row or {}).get("status") or inputs.get("status") or "")
    if status not in STATUSES:
        raise live_registry.Refused(f"not_failed:{status or 'unknown'}")
    kwargs: dict[str, Any] = {}
    models = live_registry.avoid_models(entry, enabled=live_executor.route_change_enabled())
    if models:
        kwargs["avoid_models"] = models
    return client.requeue(
        job_id, live_registry.reason_text(entry), failed_hosts=live_registry.failed_hosts(entry, row), **kwargs
    )


live_registry.register(LOOP, ACT_RESUBMIT, resubmit_orphan_failure)
