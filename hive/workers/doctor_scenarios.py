"""The stuck-row scenario catalog: one detector, one action, one owner per scenario.

Operator 2026-11-01: *"we need to account for these scenarios better and
automate"*. Twenty scenarios were observed on the production queue on
2026-10-31 (``S1 reviewer_unavailable`` .. ``S20 flaky test``). A row that is
stuck used to be an incident somebody had to read; the catalog turns each one
into a name, a deterministic decision and a bounded automated action.

Shape of the module
-------------------
* :data:`SCENARIOS` -- ONE ordered registry. Each entry names its detector, its
  action, its owner when a person is needed, its cap/backoff (so nothing loops)
  and whether a model is consulted (only ``S4`` arbitration does).
* :data:`DETECTORS` -- pure functions over ``(row, children, facts, context)``.
  No network, no bus, no clock: the doctor hands in the row, its review children
  and the git facts as data. Deterministic first -- evidence shapes decide.
* :func:`detect` -- the FIRST matching scenario in catalog order, with the
  row's attempt history applied (cap, backoff, repeat guard).
* :func:`sweep` -- the bounded executor: per-sweep cap, dry-run, one structured
  log line per decision, per-scenario counters.
* :func:`render_doc` -- ``docs/TRIAGE_SCENARIOS.md``, generated FROM this
  registry so the documentation cannot drift (a test compares the two).

Sibling doctor jobs are not duplicated: where an existing job already implements
a scenario the registry entry NAMES it (``implemented_by``) and the action
delegates to it. ``adopt-legacy-reviews`` (review_state adoption), ``r6``
(review overreach remediation), the head-match gate (approve head), the model
chain (the only model door), the review queue (cross-family submit + backoff)
and the dead-letter protection lane all stay where they are.
"""

from __future__ import annotations

import functools
import json
import logging
import re
import time
from collections import Counter
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from typing import Any

from hive.review_queue import EMPTY_DIFF_MARKERS

log = logging.getLogger("doctor.scenarios")

# Every name the registry and its helpers load at runtime is defined IN this
# file: `re`, `time`, `Counter` (imports above), `log` (just bound),
# `_NO_CAP` / `DEFAULT_CAP` / `DEFAULT_BACKOFF_SEC` (the cap constants below),
# `MUTATING_ACTIONS` / `ACTIONS` / `UNROUTABLE_MODEL` / `REVIEWER_UNAVAILABLE_KINDS`
# (the closed sets below), `OWNER_*` (the named owners below), the `Decision`
# and `Scenario` dataclasses, `attempts_of` / `last_action_at` / `_triage` /
# `_children_for` / `_detect_first` / `_with_history` / `sweep` / `detect` /
# `classify_all` / `note_attempt` / `counters` (the functions below), and the
# `DETECTORS` / `SCENARIOS` / `SCENARIO_BY_ID` registry at the bottom. The
# module has no hidden module-level dependencies beyond the stdlib imports
# and ``hive.review_queue.EMPTY_DIFF_MARKERS`` (the one empty-diff definition).

# ── the closed action set ───────────────────────────────────────────────────
#: The actions a decision may name. A scenario's action is exactly one of these,
#: which is what makes "the automated action per scenario" checkable.
ACTIONS = (
    "requeue",
    "continuation",
    "cancel",
    "submit_review",
    "approve",
    "arbitrate",
    "recover_push",
    "reverify",
    "defer",
    "rerun",
    "no_action",
    "escalate",
)


#: Actions that change the queue. ``escalate``/``no_action``/``approve`` do not
#: submit work for the doctor to chase.
class NoOpAction(RuntimeError):
    """Raised by an executor that decided NOT to act on a row.

    Distinct from a failed action: nothing was attempted, so the row must not
    consume an attempt, advance its backoff, or be counted as acted. The sweep
    records it as ``no_op`` and moves on.
    """


class ActionFailed(RuntimeError):
    """Raised by an executor when the action it attempted did NOT take effect.

    The opposite of :class:`NoOpAction`: the executor tried and the world said
    no (a 409/5xx from the bus, a refused push). Raising is what keeps the
    accounting honest -- an executor that returns normally is, by contract, an
    action that happened, so silently returning on a failure made the sweep
    spend the action budget and advance the attempt/backoff off nothing. The
    sweep counts it as ``errors`` and records no attempt, so the row is retried
    on a later sweep rather than walked to its cap for the wrong reason.
    """


MUTATING_ACTIONS = frozenset(
    {"requeue", "continuation", "cancel", "submit_review", "recover_push", "reverify", "rerun"}
)

#: Evidence marker for "no provider serves this model" (S3).
UNROUTABLE_MODEL = "unroutable_model"

#: The reviewer-could-not-answer kinds (S1). Same set the review queue retries.
REVIEWER_UNAVAILABLE_KINDS = (
    "reviewer_unavailable",
    "review_busy",
    "review_http_503",
    "review_empty",
    "review_prose_only",
    "review_truncated",
)

#: The only action that always names an owner. Other scenarios carry an owner
#: when they route work to one (S5/S6 rework, S10 baseline, S15 over-limit,
#: S17 the provider window); everything else resolves without a person.
HUMAN_ACTIONS = frozenset({"escalate"})

#: Named owners for the scenarios a person must finish.
OWNER_VALIDATION = "validation-owner"
OWNER_REVIEW_PROTOCOL = "review-protocol-owner"
OWNER_MERGE_TRAIN = "merge-train-owner"
OWNER_QUEUE = "queue-owner"
OWNER_TEST_SUITE = "test-suite-owner"
OWNER_AUTHOR_LANE = "author-lane-owner"

DEFAULT_CAP = 3
DEFAULT_BACKOFF_SEC = 900.0
#: S17: how long a deferred row waits before the catalog looks at it again, and how many
#: revisits it gets before it is escalated (operator 2026-11-07: a defer with no revisit
#: time left 01a1b5b3-5c8d parked on attempt 1 for hours).
S17_REVISIT_SEC = 1800.0
S17_MAX_REVISITS = 2
#: A decision with no cap: an unbounded decision never escalates on a limit
#: nobody set, but still acts (the backoff, if any, still applies).
_NO_CAP = float("inf")


# ── small pure readers ──────────────────────────────────────────────────────
def _result(job: Any) -> dict[str, Any]:
    """The row's ``result`` as a dict, tolerating a JSON string column."""
    if not isinstance(job, dict):
        return {}
    value = job.get("result")
    if isinstance(value, dict):
        return value
    if isinstance(value, str) and value.strip():
        try:
            parsed = json.loads(value)
        except (TypeError, ValueError):
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def _text(value: Any) -> str:
    return str(value or "").strip()


def _first_line(value: Any) -> str:
    text = _text(value)
    return text.splitlines()[0] if text else ""


def _evidence_text(row: dict[str, Any], result: dict[str, Any]) -> str:
    """Every failure-ish string on the row, for marker matching only."""
    parts = [_text(row.get("failure_reason")), _text(result.get("failure_reason"))]
    for key in ("error", "worker_error", "reviewer_error", "tail", "stderr", "stdout", "note"):
        parts.append(_text(result.get(key))[:4096])
        parts.append(_text(row.get(key))[:4096])
    return "\n".join(part for part in parts if part)


def _loop_teardown(result: dict[str, Any]) -> str:
    loop_result = result.get("loop_result")
    if not isinstance(loop_result, dict):
        return ""
    teardown = loop_result.get("teardown")
    if isinstance(teardown, dict):
        return _text(teardown.get("reason") or teardown.get("error")).lower()
    return _text(teardown).lower()


def _head(row: dict[str, Any], result: dict[str, Any]) -> str:
    return _text(result.get("head_sha")) or _text(row.get("head_sha"))


def _commits(result: dict[str, Any]) -> list[str]:
    entries = result.get("commits")
    return [_text(c) for c in entries if _text(c)] if isinstance(entries, list) else []


def _review_state(row: dict[str, Any]) -> dict[str, Any] | None:
    state = _result(row).get("review_state")
    if not isinstance(state, dict):
        return None
    return state if _text(state.get("state")) == "awaiting_review" else None


def _triage(row: dict[str, Any]) -> dict[str, Any]:
    block = _result(row).get("triage")
    return block if isinstance(block, dict) else {}


def attempts_of(row: dict[str, Any]) -> int:
    """How many times the catalog already ACTED on this row."""
    value = _triage(row).get("attempt")
    return int(value) if isinstance(value, int) and not isinstance(value, bool) and value > 0 else 0


def last_action_at(row: dict[str, Any]) -> float | None:
    value = _triage(row).get("acted_at")
    return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else None


def _same_sha(left: Any, right: Any) -> bool:
    a, b = _text(left).lower(), _text(right).lower()
    if not a or not b:
        return False
    shorter = min(len(a), len(b))
    return a == b or (shorter >= 7 and a[:shorter] == b[:shorter])


def _children_for(row: dict[str, Any], children: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    jid = _text(row.get("id")) if isinstance(row, dict) else ""
    out = []
    for child in children or []:
        if not isinstance(child, dict) or not child:
            continue
        if jid and _text(child.get("parent_job_id")) and _text(child.get("parent_job_id")) != jid:
            continue
        out.append(child)
    return out


def _child_kind(child: dict[str, Any]) -> str:
    return _text(child.get("kind")).lower() if isinstance(child, dict) else ""


def _review_children(children: Iterable[dict[str, Any]] | None) -> list[dict[str, Any]]:
    # A child listing that failed (None) or a malformed entry reads as "no
    # review children", never as an exception that would abort the sweep.
    return [c for c in children or () if isinstance(c, dict) and _child_kind(c).startswith("review:")]


def _verdict_of(child: dict[str, Any]) -> dict[str, Any]:
    result = _result(child)
    verdict = result.get("verdict")
    if isinstance(verdict, dict):
        return verdict
    reviewer = result.get("reviewer")
    if isinstance(reviewer, dict) and _text(reviewer.get("verdict")):
        head = _text(result.get("remote_sha")) if result.get("remote_verified") is True else ""
        return {
            "reviewers": [{"model": reviewer.get("model"), "verdict": reviewer.get("verdict")}],
            "head_sha": head or _text(result.get("head_sha")),
        }
    return {}


def _verdict_word(child: dict[str, Any]) -> str:
    """The child's verdict, normalised (``request-changes`` == ``request_changes``).

    Producers disagree about where the word lives: a legacy top-level
    ``verdict.verdict``, or a ``reviewers[].verdict`` list (the worker's shape,
    which ``hive/review_verdict.normalize_verdict`` reads too).
    """
    verdict = _verdict_of(child)
    word = _text(verdict.get("verdict"))
    if word:
        return word.lower().replace("-", "_")
    for entry in verdict.get("reviewers") or []:
        if isinstance(entry, dict) and _text(entry.get("verdict")):
            text = _text(entry.get("verdict")).lower().replace("-", "_")
            if text == "request_changes":
                return text
            word = word or text
    return word.lower().replace("-", "_")


def _findings(child: dict[str, Any]) -> list[str]:
    verdict = _verdict_of(child)
    out: list[str] = []
    for key in ("findings", "findings_summary"):
        value = verdict.get(key)
        if isinstance(value, str) and value.strip():
            out.append(value.strip())
        elif isinstance(value, list):
            out.extend(_text(v) for v in value if _text(v))
    reason = _text(verdict.get("reason"))
    if not out and reason:
        out.append(reason)
    return out


def _reviewer_models(child: dict[str, Any]) -> list[str]:
    verdict = _verdict_of(child)
    out = []
    for entry in verdict.get("reviewers") or []:
        if isinstance(entry, dict) and _text(entry.get("model")):
            out.append(_text(entry["model"]))
        elif isinstance(entry, str) and entry.strip():
            out.append(entry.strip())
    return out


def _child_head(child: dict[str, Any]) -> str:
    result = _result(child)
    if result.get("remote_verified") is True and _text(result.get("remote_sha")):
        return _text(result["remote_sha"])
    return _text(result.get("head_sha")) or _text(child.get("head_sha"))


#: The ref prefix a READ-ONLY review child pushes its verdict artifact to: the
#: delivery policy every review job carries (``review/<head branch>-<job id>``).
#: Mirrors ``hive.workers.doctor_head_match.REVIEW_REF_PREFIX``; this module
#: loads nothing at runtime it does not define here (see the note above ``log``).
REVIEW_REF_PREFIX = "review/"


def _pushed_ref(result: dict[str, Any]) -> str:
    """The branch the child's push went to: ``remote_ref`` (no ``refs/heads/``), else ``branch``.

    Mirrors ``hive.workers.doctor_head_match.pushed_ref``: ``result.branch`` is
    the reviewer's LOCAL workspace branch (``review-verdict-ws``), the pushed
    ref is ``result.remote_ref`` (live 2026-11-07, S6-POLICY).
    """
    if not isinstance(result, dict):
        return ""
    remote = _text(result.get("remote_ref"))
    if remote:
        return remote[len("refs/heads/") :] if remote.startswith("refs/heads/") else remote
    return _text(result.get("branch"))


def _pushed_to_own_review_ref(result: dict[str, Any], author_branch: Any) -> bool:
    """The review child pushed to its OWN ``review/...`` ref, never the author's branch.

    Read from the ref the child pushed (:func:`_pushed_ref`): a read-only
    review's head sha IS its verdict artifact's commit, so the shas cannot
    answer which ref moved. No recorded ref, or the author's own ref, answers
    False.
    """
    branch = _pushed_ref(result)
    if not branch.startswith(REVIEW_REF_PREFIX):
        return False
    return branch != _text(author_branch)


def _review_head(row: dict[str, Any]) -> str:
    """The head the row delivered (result.head_sha, else the row's own)."""
    return _head(row, _result(row))


def _normalise(fn: Callable[..., Decision | None]) -> Callable[..., Decision | None]:
    """Make a detector's ``facts``/``context`` None-safe.

    The registry's detectors are called both by ``detect()`` (which already
    normalises) and DIRECTLY by their own tests and by callers that have no
    facts yet. A detector that does ``context.get(...)`` on None raises
    AttributeError and would abort a sweep for a row it merely could not see,
    so "no facts" and "no context" are read here as empty.
    """

    @functools.wraps(fn)
    def wrapper(row, children, facts, context):
        if not isinstance(row, dict):
            return None  # no row, no decision: the same rule detect() applies
        return fn(row, children, facts or {}, context or {})

    return wrapper


def _failing_tests(result: dict[str, Any]) -> dict[str, list[str]]:
    block = result.get("failing_tests")
    if not isinstance(block, dict):
        return {"base": [], "merged": []}
    out = {}
    for key in ("base", "merged"):
        value = block.get(key)
        out[key] = [_text(v) for v in value if _text(v)] if isinstance(value, list) else []
    return out


# ── the decision ────────────────────────────────────────────────────────────
@dataclass(frozen=True)
class Decision:
    """One scenario's verdict on one row.

    ``field_fix`` is the patch the doctor applies to the row (requeue), the
    ``brief`` the continuation's description, ``evidence`` what the structured
    log line carries, and ``next_action`` the human-readable line written to
    ``result.triage.next_action``.
    """

    scenario: str
    action: str
    reason: str
    owner: str | None = None
    brief: str = ""
    field_fix: dict[str, Any] = field(default_factory=dict)
    evidence: dict[str, Any] = field(default_factory=dict)
    needs_model: bool = False
    not_before: float | None = None
    cap: int = DEFAULT_CAP
    backoff_sec: float = DEFAULT_BACKOFF_SEC
    acted_at: float | None = None
    skip_reason: str | None = None

    @property
    def next_action(self) -> str:
        """The one line an operator reads on the row."""
        text = f"{self.scenario} {self.action}: {self.reason}"
        if self.owner:
            text += f" (owner: {self.owner})"
        if self.not_before:
            text += f" (not before {time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(self.not_before))})"
        if self.skip_reason:
            text += f" [waiting: {self.skip_reason}]"
        return text

    def as_dict(self) -> dict[str, Any]:
        """``result.triage`` -- the block the row carries."""
        block: dict[str, Any] = {
            "scenario": self.scenario,
            "action": self.action,
            "next_action": self.next_action,
            "reason": self.reason,
        }
        if self.owner:
            block["owner"] = self.owner
        if self.evidence:
            block["evidence"] = self.evidence
        if self.not_before:
            block["not_before"] = float(self.not_before)
        return block


@dataclass(frozen=True)
class Scenario:
    """One catalog entry: what it is, how it is detected, what happens next."""

    id: str
    title: str
    detector: str
    action: str
    owner: str
    brief: str
    cap: int = DEFAULT_CAP
    backoff_sec: float = DEFAULT_BACKOFF_SEC
    needs_model: bool = False
    implemented_by: str = ""

    def decide(self, **kwargs: Any) -> Decision:
        fields: dict[str, Any] = {
            "scenario": self.id,
            "action": self.action,
            "owner": self.owner or None,
            "cap": self.cap,
            "backoff_sec": self.backoff_sec,
            "needs_model": self.needs_model,
        }
        fields.update(kwargs)
        return Decision(**fields)


S1 = Scenario(
    id="S1",
    title="reviewer_unavailable (endpoint busy/503/empty/prose-only/truncated verdict)",
    detector="reviewer_unavailable",
    action="requeue",
    owner="",
    brief="Hand the row back to the review queue, which retries the cross-family review with backoff.",
    implemented_by="hive/review_queue.py (make_review_state/backoff_seconds) + doctor run_review_queue_sweep",
)
S2 = Scenario(
    id="S2",
    title="review request timeout on a large diff (fixed 120 s budget vs 19 chunks)",
    detector="review_timeout",
    action="requeue",
    owner="",
    brief="Scale the per-chunk review budget and chunk count with the diff size, then re-dispatch the review.",
    implemented_by="deploy/hive_worker.py review_model + this module's review_budget()",
)
S3 = Scenario(
    id="S3",
    title="unroutable reviewer id (no provider serves the model)",
    detector="unroutable_reviewer",
    action="requeue",
    owner="",
    brief="Validate the reviewer id against the zoder config's served models before submitting; record the bad pick.",
    implemented_by="hive/review_queue.py pick_reviewers (roster) + doctor _pick_routes",
)
S4 = Scenario(
    id="S4",
    title="request_changes whose findings are false (needs arbitration)",
    detector="false_findings",
    action="arbitrate",
    owner="",
    brief="A second-family reviewer verifies each finding against source, through the doctor model chain only.",
    needs_model=True,
    implemented_by="doctor invoke_doctor_agent (model chain, slot aware) + hive/review_queue.py pick_reviewers",
)
S5 = Scenario(
    id="S5",
    title="approve on a verdict-only descendant of the tip",
    detector="approve_wrong_head",
    action="escalate",
    owner="review-protocol-owner",
    brief="The approval must name the tip; re-review the exact head with the next roster family.",
    implemented_by="doctor head-match gate (interpret_review_outcome review_head_mismatch)",
)
S6 = Scenario(
    id="S6",
    title="review overreach (review child pushed code or tests onto the author's branch)",
    detector="review_overreach",
    action="escalate",
    owner="review-protocol-owner",
    brief="Reference the r6 remediation: revert is never automatic, the child is reworked read-only.",
    implemented_by="remediation r6 (hive/workers/remediation.py)",
)
S7 = Scenario(
    id="S7",
    title="author commits that never reached the head branch",
    detector="unpushed_head",
    action="recover_push",
    owner="",
    brief="Push the author's commits onto the head branch; no rework is needed.",
    implemented_by="deploy/hive_worker.py push policy + doctor head-match",
)
S8 = Scenario(
    id="S8",
    title="merge conflict with the target branch",
    detector="merge_conflict",
    action="continuation",
    owner="",
    brief="Conflict-resolution continuation: merge the target into the branch and keep both sides.",
    implemented_by="hive/workers/merge_train.py",
)
S9 = Scenario(
    id="S9",
    title="merged-tree test failure the base does not have",
    detector="merged_tree_failure",
    action="continuation",
    owner="",
    brief="Fix continuation naming the exact failing tests.",
    implemented_by="merge train gate (hive/workers/merge_train.py)",
)
S10 = Scenario(
    id="S10",
    title="base suite already failing (only introduced failures block)",
    detector="base_suite_failing",
    action="escalate",
    owner="test-suite-owner",
    brief="Compare to base; record the baseline and gate on introduced failures only.",
    implemented_by="merge train base comparison (hive/workers/merge_train.py)",
)
S11 = Scenario(
    id="S11",
    title="host-dependent test (passes on macOS, fails on Linux)",
    detector="host_dependent_test",
    action="continuation",
    owner="",
    brief="Hermetic-fix continuation: inject the host dependency.",
    implemented_by="docs/TEST_PORTABILITY_INTEGRATE.md + docs/TEST_STABILITY.md",
)
S12 = Scenario(
    id="S12",
    title="superseded row (a continuation or the branch itself is merged)",
    detector="superseded",
    action="cancel",
    owner="",
    brief="Cancel with the merge evidence, once.",
    implemented_by="doctor branch_merged_into_base / needs_review_superseder",
)
S13 = Scenario(
    id="S13",
    title="composite or unresolvable baseline sha in a review job",
    detector="composite_baseline",
    action="requeue",
    owner="",
    brief="Resolve the real head and re-dispatch the review with it.",
    implemented_by="doctor _review_head + hive/review_verdict.delivered_head",
)
S14 = Scenario(
    id="S14",
    title="empty feeder run (nothing_delivered)",
    detector="empty_feeder",
    action="no_action",
    owner="",
    brief="Normal outcome: record it, act on nothing.",
    implemented_by="hive/workers/fanout.py",
)
S15 = Scenario(
    id="S15",
    title="review children claimed past the job limit (stuck)",
    detector="child_over_limit",
    action="cancel",
    owner="",
    brief="Cancel the extra children and keep the oldest review.",
    implemented_by="doctor review-queue per-sweep submit cap",
)
S16 = Scenario(
    id="S16",
    title="host pin that already failed the job",
    detector="failed_host_pin",
    action="requeue",
    owner="",
    brief="Requeue with the pin cleared so another host may claim it.",
    implemented_by="doctor handle_protection_violation (host exclusion)",
)
S17 = Scenario(
    id="S17",
    title="provider quota or price window deferring dispatch (M3 5 h window, DeepSeek peak)",
    detector="provider_window",
    action="defer",
    owner="",
    brief="Defer dispatch until the window closes; do not spend the retry budget.",
    implemented_by="deploy/hive_worker.py cooldown markers + deepseek_peak",
)
S18 = Scenario(
    id="S18",
    title="branch clobbered by a resubmit (head branch equals base while a result head exists)",
    detector="clobbered_branch",
    action="requeue",
    owner="",
    brief="Re-point the branch at the result head; the commits still exist.",
    implemented_by="hive/bus/domain/branch_admission.py",
)
S19 = Scenario(
    id="S19",
    title="review ran on a stale base (approval older than N target commits)",
    detector="stale_base_approval",
    action="reverify",
    owner="",
    brief="Re-verify the merged tree before the merge train consumes the approval.",
    implemented_by="doctor merge_handoff (stale_approval) + merge train",
)
S20 = Scenario(
    id="S20",
    title="flaky test (differs between identical runs)",
    detector="flaky_test",
    action="rerun",
    owner="",
    brief="Rerun x3 before blocking; only a stable failure is evidence.",
    cap=3,
    implemented_by="docs/TEST_STABILITY.md",
)

# ── the detectors (pure: row + children + facts as data, no network) ────────
_Detector = Callable[[dict, list, dict, dict], Decision | None]


def _reviewer_unavailable_kind(row: dict[str, Any], result: dict[str, Any]) -> str:
    """Which reviewer-outage kind the row records ('' when none)."""
    for value in (row.get("failure_reason"), result.get("failure_reason")):
        word = _text(value).lower()
        if word in REVIEWER_UNAVAILABLE_KINDS:
            return word
    teardown = _loop_teardown(result)
    if teardown in REVIEWER_UNAVAILABLE_KINDS or teardown == "reviewer_unavailable":
        return "reviewer_unavailable"
    blob = _evidence_text(row, result).lower()
    for kind in REVIEWER_UNAVAILABLE_KINDS:
        if kind in blob:
            return kind
    return ""


def _empty_delivery_evidence(row: dict[str, Any], result: dict[str, Any]) -> bool:
    """The evidence says there is NOTHING to review, not a reviewer outage.

    zoder's empty-review text and the worker's "no commits on top of base"
    (``hive.review_queue.EMPTY_DIFF_MARKERS``, the one definition): the review
    dispatch closes the row as nothing-to-review; it is never retried as
    ``reviewer_unavailable`` (operator 2026-11-10).
    """
    blob = _evidence_text(row, result).lower()
    return any(marker in blob for marker in EMPTY_DIFF_MARKERS)


@_normalise
def detect_reviewer_unavailable(row, children, facts, context) -> Decision | None:
    """S1: the reviewer could not answer (busy/503/empty/prose-only/truncated)."""
    result = _result(row)
    if _empty_delivery_evidence(row, result):
        return None  # nothing to review (empty diff / head in base): not an outage
    kind = _reviewer_unavailable_kind(row, result)
    if not kind:
        return None
    if retried_out(row, context):
        return None  # the row's retries are spent: S1's (or the catalog's) cap governs
    review = _review_state(row)
    evidence: dict[str, Any] = {"kind": kind}
    field_fix: dict[str, Any] = {"failure_reason": "reviewer_unavailable"}
    if review is not None:
        evidence["review_state"] = "awaiting_review"
        field_fix["review_state"] = review  # the review queue retries, with backoff
    else:
        # Not owned by the review queue: hand it back to it.
        field_fix["review_state"] = {"state": "awaiting_review"}
    last = _text((review or {}).get("last_failure")) or kind
    evidence["last_failure"] = last
    return S1.decide(
        reason=f"reviewer could not answer ({kind}); the delivered work is untouched",
        field_fix=field_fix,
        evidence=evidence,
    )


def review_budget(
    chunks: int, *, base_sec: float = 120.0, per_chunk_sec: float = 30.0, max_sec: float = 1200.0
) -> dict:
    """S2: scale the review budget and chunk count with the diff size.

    The production defect: a FIXED 120 s budget against a diff that needs 19
    chunks, so every large review timed out. The budget is per chunk and capped;
    both numbers are derived here so the continuation brief and the requeue field
    fix cannot disagree.
    """
    count = max(1, int(chunks))
    budget = min(max(float(base_sec), count * float(per_chunk_sec)), float(max_sec))
    return {"chunks": count, "budget_sec": int(budget), "per_chunk_sec": int(per_chunk_sec), "max_sec": int(max_sec)}


def _diff_chunks(row: dict[str, Any], result: dict[str, Any], context: dict) -> int:
    if isinstance(context.get("diff_chunks"), int) and context["diff_chunks"] > 0:
        return int(context["diff_chunks"])
    for key in ("review_chunks", "diff_chunks", "chunks"):
        value = result.get(key)
        if isinstance(value, int) and value > 0:
            return value
        if isinstance(value, list) and value:
            return len(value)
    match = re.search(r"(\d+)\s*chunks?", _evidence_text(row, result), re.IGNORECASE)
    return int(match.group(1)) if match else 1


@_normalise
def detect_review_timeout(row, children, facts, context) -> Decision | None:
    """S2: the review request timed out on a large diff."""
    result = _result(row)
    if _reviewer_unavailable_kind(row, result):
        return None  # S1 owns a reviewer that simply could not answer
    blob = _evidence_text(row, result).lower()
    timed_out = "review_timeout" in blob or bool(
        re.search(r"review .*time(?:d)?d?\s*out|review request timed out", blob)
    )
    if not timed_out:
        return None
    chunks = _diff_chunks(row, result, context)
    scaled = review_budget(chunks)
    return S2.decide(
        reason=f"review timed out on a {chunks}-chunk diff; budget scaled to {scaled['budget_sec']}s",
        field_fix={
            "review_budget_sec": scaled["budget_sec"],
            "review_chunks": scaled["chunks"],
            "failure_reason": "review_timeout",
        },
        evidence={"chunks": chunks, "budget_sec": scaled["budget_sec"], "fixed_budget_sec": 120},
    )


def model_is_served(model: str, *, served_models: Iterable[str] | None = None) -> bool | None:
    """S3: whether a provider serves ``model`` (None = the config could not say).

    ``served_models`` is the zoder config's own model list, read once and passed
    in as data. Matching is exact or by the config's ``provider=model`` spelling.
    """
    if served_models is None:
        return None
    needle = _text(model).lower()
    if not needle:
        return None
    for entry in served_models:
        text = _text(entry).lower()
        if not text:
            continue
        if text == needle or text.rsplit("=", 1)[-1] == needle or text.rsplit("/", 1)[-1] == needle.rsplit("/", 1)[-1]:
            return True
    return False


def _unroutable(row: dict[str, Any], context: dict) -> str:
    """The first reviewer id the zoder config does not serve ('' when all served)."""
    served = context.get("served_models")
    review = _review_state(row)
    candidates: list[str] = []
    for entry in (review or {}).get("tried") or []:
        if isinstance(entry, dict) and _text(entry.get("model_id")):
            if (
                UNROUTABLE_MODEL.replace("_", " ") in _text(entry.get("failure")).lower()
                or _text(entry.get("failure")).lower() == UNROUTABLE_MODEL
            ):
                return _text(entry.get("model_id"))
            candidates.append(_text(entry.get("model_id")))
    for key in ("review_route", "reviewer_model"):
        if _text(context.get(key)):
            candidates.append(_text(context[key]))
    if served is None:
        return ""
    for model in candidates:
        if model_is_served(model, served_models=served) is False:
            return model
    return ""


@_normalise
def detect_unroutable_reviewer(row, children, facts, context) -> Decision | None:
    """S3: the reviewer id names a model no provider serves."""
    model = _unroutable(row, context)
    if not model:
        return None
    review = dict(_review_state(row) or {})
    tried = [t for t in (review.get("tried") or []) if isinstance(t, dict)]
    tried.append({"model_id": model, "failure": UNROUTABLE_MODEL})
    review.update(state="awaiting_review", tried=tried)
    return S3.decide(
        reason=f"reviewer {model} is not served by any provider in the zoder config",
        field_fix={"review_state": review, "failure_reason": UNROUTABLE_MODEL},
        evidence={"model": model, "served": sorted(str(m) for m in (context.get("served_models") or []))[:20]},
    )


#: The child statuses whose verdict was actually DELIVERED and may be read.
#: Mirrors ``doctor._REVIEW_CHILD_VERDICT_STATUSES``: a ``failed`` /
#: ``cancelled`` / ``dead-letter`` child's verdict covers a review the worker
#: never accepted as delivered (a refused delivery), so it must never be
#: arbitrated, approved or counted -- only ``done`` / ``needs-review`` count.
_REVIEW_CHILD_VERDICT_STATUSES = frozenset({"done", "needs-review"})


@_normalise
def detect_false_findings(row, children, facts, context) -> Decision | None:
    """S4: a request_changes verdict whose findings need a second family."""
    children = _review_children(children)
    for child in children:
        # A refused delivery (failed / cancelled / dead-letter) carries no
        # usable verdict: the worker never accepted the review, so whatever it
        # claims is not a request worth arbitrating. Same invariant as
        # ``doctor._review_child_outcome``.
        if _text(child.get("status")) not in _REVIEW_CHILD_VERDICT_STATUSES:
            continue
        if _verdict_word(child) not in ("request_changes", "request-changes"):
            continue
        if _text(_result(child).get("arbitration")) in ("approved", "verified", "disputed"):
            continue  # a second family already ruled
        findings = _findings(child)
        reviewers = _reviewer_models(child)
        return S4.decide(
            reason=f"request_changes from {', '.join(reviewers) or 'a reviewer'}: findings need independent verification",
            evidence={"child_id": _text(child.get("id")), "requested_by": reviewers, "findings": findings},
            brief=_arbitration_brief(row, child, findings),
        )
    return None


def _arbitration_brief(row: dict[str, Any], child: dict[str, Any], findings: list[str]) -> str:
    numbered = "\n".join(f"  {i}. {f}" for i, f in enumerate(findings, 1)) or "  (the verdict named no findings)"
    return (
        "ARBITRATION (read-only). A reviewer requested changes; the author disputes the findings. "
        "Verify EACH finding against the source at the reviewed commit. Do not change any file.\n"
        f"Reviewed job: {_text(row.get('id'))}; branch {_text(row.get('head_branch'))}; "
        f"head {_child_head(child) or _review_head(row)}; base {_text(row.get('base_branch')) or '(default)'}.\n"
        f"Findings:\n{numbered}\n"
        "Answer with a structured verdict JSON: {reviewers: [{model, verdict: approve|request_changes}], "
        "head_sha, findings: [{text, status: verified|false, evidence}]}."
    )


@_normalise
def detect_approve_wrong_head(row, children, facts, context) -> Decision | None:
    """S5: an approve recorded against a verdict-only descendant of the tip."""
    review = _review_state(row) or {}
    approved = review.get("approved")
    if not isinstance(approved, dict) or not approved.get("reviewers"):
        return None
    approved_head = _text(approved.get("head_sha"))
    row_head = _review_head(row)
    if not approved_head:
        return None
    if _same_sha(approved_head, row_head) and _text(facts.get("branch_head") or row_head):
        return None  # the approval names the delivered head: not stuck
    if _same_sha(approved_head, facts.get("branch_head")):
        return None
    return S5.decide(
        reason=f"approval names {approved_head[:7]}, the row's tip is {(row_head or 'unrecorded')[:7]}",
        evidence={"approved_head": approved_head, "row_head": row_head},
        brief=(
            f"Re-run the review on the exact tip {row_head or '(resolve the branch head)'} of "
            f"{_text(row.get('head_branch')) or 'the branch'}: the recorded approval covered {approved_head[:7]}, "
            "a verdict-only descendant. Approve the tip itself or state the difference."
        ),
    )


#: Verdict artifacts a review may leave: the names and directories of
#: ``hive.workers.doctor_head_match`` (VERDICT_ARTIFACT_PATTERNS / _DIRS),
#: mirrored here because this module loads nothing at runtime it does not define.
_S6_VERDICT_PREFIXES = ("REVIEW_VERDICT_", "review-verdict-")
_S6_VERDICT_DIRS = ("", ".hive/review")
#: How many file names the S6 question lists before "(+N more)".
_S6_QUESTION_FILES = 8


def _s6_is_verdict_artifact(path: Any) -> bool:
    clean = _text(path).replace("\\", "/")
    while clean.startswith("./"):
        clean = clean[2:]
    directory, _, base = clean.rpartition("/")
    if not base or directory not in _S6_VERDICT_DIRS:
        return False
    return base.endswith(".json") and any(base.startswith(prefix) for prefix in _S6_VERDICT_PREFIXES)


def _s6_push_class(result: dict[str, Any]) -> tuple[str, dict[str, Any]]:
    """``verdict_only`` or ``code`` for a review push that reached the author's branch.

    Fail closed: no recorded file list is ``code`` (absence proves nothing).
    """
    files = [_text(f) for f in (result.get("files_changed") or []) if _text(f)] if isinstance(result, dict) else []
    commits = _commits(result) if isinstance(result, dict) else []
    other = sorted({f for f in files if not _s6_is_verdict_artifact(f)})
    push_class = "verdict_only" if files and not other else "code"
    return push_class, {
        "push_class": push_class,
        "files": files,
        "non_artifact_files": other,
        "commit_count": len(commits),
    }


def _s6_question(branch: str, child_id: str, child_head: str, row_head: str, evidence: dict[str, Any]) -> str:
    shown = evidence["non_artifact_files"] or evidence["files"]
    listed = ", ".join(shown[:_S6_QUESTION_FILES]) or "(no file list recorded)"
    if len(shown) > _S6_QUESTION_FILES:
        listed += f" (+{len(shown) - _S6_QUESTION_FILES} more)"
    return (
        f"Review child {child_id} pushed {child_head[:7]} onto {branch} "
        f"({evidence['commit_count']} commit(s); files: {listed}) on top of the delivered head {row_head[:7]}. "
        f"Choose one: RATIFY (keep it: it is a coherent fix and the tests pass with it; the review covers the new tip) | "
        f"REVERT (a NEW revert commit on {branch}-s6-revert, the author's branch is never rewritten; "
        f"re-review the delivered head {row_head[:7]}) | "
        f"SUPERSEDED (close the row: the branch was merged, deleted or delivered again)."
    )


_S6_OPTIONS = (
    {"id": "ratify", "label": "keep the reviewer's commit; re-review the tip"},
    {"id": "revert", "label": "revert on <branch>-s6-revert; re-review the delivered head"},
    {"id": "superseded", "label": "close the row as superseded, with the proof"},
)


@_normalise
def detect_review_overreach(row, children, facts, context) -> Decision | None:
    """S6: a review child pushed onto the author's branch (policy 2026-11-07).

    * a push to the child's OWN ``review/...`` ref is not S6 at all;
    * a push of verdict artifacts only is resolved here (``no_action``, with the
      evidence): nothing a person needs to judge;
    * anything else escalates ONCE, with the commit count, the files and the
      three options in the question so the owner decides in one step.
    A code push wins over a verdict-only sibling.
    """
    row_head = _review_head(row)
    branch = _text(row.get("head_branch"))
    verdict_only: Decision | None = None
    for child in _review_children(children):
        result = _result(child)
        if not _text(result.get("pushed")) or result.get("pushed") is False:
            continue
        child_head = _child_head(child)
        if not child_head or _same_sha(child_head, row_head):
            continue
        if result.get("read_only") is True:
            continue
        if _pushed_to_own_review_ref(result, row.get("head_branch")):
            # A READ-ONLY review child commits its verdict artifact and pushes it
            # to its OWN ``review/...`` ref; the author's branch never moved, so
            # this is not overreach (live 2026-11-05 and 2026-11-07).
            continue
        child_id = _text(child.get("id"))
        push_class, evidence = _s6_push_class(result)
        evidence.update(
            {
                "child_id": child_id,
                "pushed_head": child_head,
                "author_head": row_head,
                "pushed_ref": _pushed_ref(result),
            }
        )
        if push_class == "code":
            question = _s6_question(branch or "the author's branch", child_id, child_head, row_head, evidence)
            evidence.update({"question": question, "options": [dict(o) for o in _S6_OPTIONS]})
            return S6.decide(
                reason=f"review child {child_id[:12]} pushed {child_head[:7]} to the author's branch: {question}",
                evidence=evidence,
                brief=question,
            )
        if verdict_only is None:
            verdict_only = S6.decide(
                action="no_action",
                owner=None,
                reason=(
                    f"review child {child_id[:12]} pushed verdict artifacts only ({', '.join(evidence['files'])}) "
                    f"onto {branch or 'the author branch'}: no code or test changed; resolved without a person"
                ),
                evidence=evidence,
                brief=(
                    f"No action: {child_head[:7]} adds only review verdict artifacts on top of {row_head[:7]}. "
                    "The code under review is the delivered head; drop the verdict file when merging."
                ),
            )
    return verdict_only


@_normalise
def detect_unpushed_head(row, children, facts, context) -> Decision | None:
    """S7: the reviewed head is a descendant that never reached the head branch."""
    row_head = _review_head(row)
    # ``result.commits`` is the author's commit LIST (delivery order); the
    # reviewed head is where it must end up. Neither is reordered here.
    unpushed = _commits(_result(row))
    if row_head and not any(_same_sha(sha, row_head) for sha in unpushed):
        unpushed.append(row_head)
    if not unpushed:
        return None
    facts_known = bool(facts) and "head_on_ref" in facts
    if not facts_known:
        return None
    if facts.get("head_on_ref") and facts.get("reviewed_head_on_ref", True):
        return None
    evidence = {"unpushed": unpushed[:10], "head_on_ref": facts.get("head_on_ref")}
    return S7.decide(
        reason=f"{len(unpushed)} author commit(s) not on {_text(facts.get('branch_head'))[:7] or 'the head branch'}",
        field_fix={"head_sha": unpushed[-1], "commits": unpushed},
        evidence=evidence,
        brief=(
            f"Push the author's commits {', '.join(s[:7] for s in unpushed)} onto "
            f"{_text(row.get('head_branch')) or 'the head branch'} (they exist locally but not on the ref), "
            "then leave the branch at the reviewed head. No rework is needed."
        ),
    )


@_normalise
def detect_merge_conflict(row, children, facts, context) -> Decision | None:
    """S8: merging the target branch conflicts with the author's branch."""
    conflict = facts.get("conflict")
    result = _result(row)
    blob = _evidence_text(row, result).lower()
    if conflict is not True and not re.search(r"merge conflict|conflict \(content\)|automatic merge failed", blob):
        return None
    base = _text(row.get("base_branch")) or _text(facts.get("base_branch"))
    return S8.decide(
        reason=f"merge of {base or 'the target branch'} conflicts with {_text(row.get('head_branch'))}",
        brief=(
            f"CONFLICT RESOLUTION continuation. Merge origin/{base or '<target>'} into "
            f"{_text(row.get('head_branch'))} and KEEP BOTH SIDES: resolve every conflict by keeping the "
            "author's change and the target branch's change where they are compatible, never by dropping "
            "either side's intent. Then run the touched tests and report the merge commit."
        ),
        evidence={"base": base, "conflict": True},
        field_fix={"conflict_resolution": True},
    )


def _merged_only(facts: dict, result: dict[str, Any]) -> list[str]:
    """Tests the merged tree fails that the base run does not (facts are the gate).

    The row's own ``failing_tests`` block wins (it is what the failed run wrote);
    the facts' lists are the fallback when the row predates the block.
    """
    failing = _failing_tests(result)
    base = failing["base"] or [_text(t) for t in facts.get("base_tests") or [] if _text(t)]
    merged = failing["merged"] or [_text(t) for t in facts.get("merged_tree_tests") or []]
    base_set = {_text(t) for t in base}
    return [t for t in merged if t and t not in base_set]


@_normalise
def detect_merged_tree_failure(row, children, facts, context) -> Decision | None:
    """S9: the merged tree fails a test the base does not."""
    introduced = _merged_only(facts, _result(row))
    if not introduced:
        return None
    return S9.decide(
        reason=f"merged tree fails {len(introduced)} test(s) the base passes",
        brief=(
            "FIX continuation. The merge of this branch with the target tree fails these tests, and the base "
            "does not: " + ", ".join(introduced) + ". Make exactly those tests pass on the merged tree, "
            "without weakening them. Report the failing names you fixed."
        ),
        evidence={"failing": introduced},
        field_fix={"fix_tests": introduced},
    )


@_normalise
def detect_base_suite_failing(row, children, facts, context) -> Decision | None:
    """S10: the base suite is already failing -- only introduced failures block."""
    failing = _failing_tests(_result(row))
    if not failing["base"]:
        return None  # without the row's own base run there is nothing to compare
    base, merged = failing["base"], failing["merged"]
    if not base:
        return None
    introduced = [t for t in merged if t not in base]
    if not introduced:
        return S10.decide(
            reason=f"every failing test ({len(base)}) already fails on the base; nothing was introduced",
            evidence={"base": base, "merged": merged},
            brief=(
                "Do NOT block this change: all failing tests "
                + ", ".join(base)
                + " fail on the base too. Record the baseline and pass the gate on introduced failures only."
            ),
        )
    return None  # a real introduced failure is S9/S11/S20's caller


@_normalise
def detect_host_dependent_test(row, children, facts, context) -> Decision | None:
    """S11: a test that passes on the author host and fails on the runner."""
    result = _result(row)
    host_os = _text(result.get("host_os")).lower()
    runner_os = _text(result.get("runner_os")).lower()
    introduced = _merged_only(facts, result)
    if not introduced or not host_os or not runner_os or host_os == runner_os:
        return None
    return S11.decide(
        reason=f"{', '.join(introduced)} passes on {host_os} and fails on {runner_os}",
        brief=(
            f"HERMETIC FIX continuation. {', '.join(introduced)} passes on {host_os} and fails on {runner_os}: "
            "the test depends on the host (path case, clock, locale, installed tool, fs ordering). Make it "
            "hermetic by injecting the dependency, and prove it passes unchanged on both."
        ),
        evidence={"host_os": host_os, "runner_os": runner_os, "failing": introduced},
        field_fix={"hermetic": introduced},
    )


@_normalise
def detect_superseded(row, children, facts, context) -> Decision | None:
    """S12: a continuation merged, or the branch itself is merged."""
    if facts.get("branch_merged") is not True:
        return None
    return S12.decide(
        reason=f"{_text(row.get('head_branch')) or 'the branch'} is already merged into the target",
        evidence={"branch_merged": True, "head": _review_head(row)},
        brief="Superseded: the branch this row delivers is merged into the target branch. Cancel with this evidence.",
        field_fix={"superseded": True},
    )


_COMPOSITE_SHA = re.compile(r"^[0-9a-f]{7,40}[^0-9a-f\s][^\s]*[0-9a-f]{7,40}$", re.IGNORECASE)


def composite_baseline(value: Any) -> bool:
    """S13: whether a sha field is a COMPOSITE (``<sha>-<sha>``) or otherwise unresolvable.

    Accepted: a plain hex sha (7+ chars, optionally abbreviated with ``...``).
    Composite: two hex runs joined by anything that is not a plain separator.
    Unresolvable: anything else that names no single commit.
    """
    text = _text(value)
    if not text:
        return False
    if re.fullmatch(r"[0-9a-f]{7,40}\.\.\.[0-9a-f]{7,40}", text, re.IGNORECASE):
        return False
    if re.fullmatch(r"[0-9a-f]{7,40}", text, re.IGNORECASE):
        return False
    return bool(_COMPOSITE_SHA.match(text))


@_normalise
def detect_composite_baseline(row, children, facts, context) -> Decision | None:
    """S13: a review job carries a composite or unresolvable baseline sha."""
    review_job = context.get("review_job") if isinstance(context.get("review_job"), dict) else {}
    candidates = []
    if review_job:
        candidates.append(_text(_result(review_job).get("baseline_sha")))
    candidates.append(_text(_result(row).get("baseline_sha")))
    bad = next((c for c in candidates if composite_baseline(c)), "")
    if not bad:
        return None
    real = _review_head(row) or _text(facts.get("branch_head"))
    if not real:
        return None
    return S13.decide(
        reason=f"baseline sha {bad[:24]} is composite; the real head is {real[:7]}",
        field_fix={"baseline_sha": real},
        evidence={"baseline_sha": bad, "resolved": real},
        brief=f"Re-dispatch with baseline_sha={real} (the row's delivered head), not the composite {bad[:24]}.",
    )


@_normalise
def detect_empty_feeder(row, children, facts, context) -> Decision | None:
    """S14: a feeder run that delivered nothing (not an incident)."""
    result = _result(row)
    if result.get("nothing_delivered") is not True:
        kind = _text(row.get("kind")).lower()
        if not (kind.startswith("feeder:") and result.get("delivered") == 0):
            return None
    return S14.decide(
        reason="feeder run delivered nothing (nothing_delivered)",
        evidence={"delivered": _result(row).get("delivered")},
        brief="Nothing to do: an empty feeder run is a normal outcome, not a stuck row.",
    )


DEFAULT_CHILD_LIMIT = 2


@_normalise
def detect_child_over_limit(row, children, facts, context) -> Decision | None:
    """S15: review children claimed past the job limit (stuck)."""
    limit = int(context.get("child_limit") or DEFAULT_CHILD_LIMIT)
    live = [c for c in _review_children(children) if _text(c.get("status")) in ("queued", "claimed", "running")]
    if len(live) <= limit:
        return None
    extra = sorted(live, key=lambda c: _text(c.get("id")))[limit:]
    return S15.decide(
        reason=f"{len(live)} live review children, the limit is {limit}",
        evidence={"cancel": [_text(c.get("id")) for c in extra], "live": len(live), "limit": limit},
        brief="Cancel the extra review children " + ", ".join(_text(c.get("id")) for c in extra) + ".",
        field_fix={"cancel_children": [_text(c.get("id")) for c in extra]},
    )


def retried_out(row: dict[str, Any], context: dict) -> bool:
    """Whether the loop already exhausted the row's own retry budget.

    The doctor-level retry count only blocks a re-review while it is under
    ``max_retries``; at the limit the row is stuck (S1's cap takes over) rather
    than retried again.
    """
    limit = context.get("max_retries")
    count = context.get("retry_count")
    if count is None:
        count = row.get("retry_count")
    if limit is None:
        limit = row.get("max_retries")
    try:
        return int(count) >= int(limit)
    except (TypeError, ValueError):
        return False


@_normalise
def detect_failed_host_pin(row, children, facts, context) -> Decision | None:
    """S16: the row's host pin already failed the job."""
    result = _result(row)
    pin = result.get("host_pin") if isinstance(result.get("host_pin"), dict) else {}
    pins = context.get("host_pins") if isinstance(context.get("host_pins"), dict) else {}
    failed = pins.get("failed") is True or pin.get("failed") is True
    if not failed:
        return None
    host = _text(pin.get("host") or pins.get("host") or row.get("host_pin"))
    return S16.decide(
        reason=f"host pin {host or '(unnamed)'} already failed this job",
        field_fix={"host_pin": None},
        evidence={"host": host},
        brief=f"Requeue without the host pin: {host or 'the pinned host'} already failed this job.",
    )


@_normalise
def detect_provider_window(row, children, facts, context) -> Decision | None:
    """S17: a provider quota or price window is deferring dispatch."""
    result = _result(row)
    now = float(context.get("now") or time.time())
    not_before = context.get("defer_until")
    blob = (_text(result.get("deferred")) + " " + _evidence_text(row, result)).lower()
    window = bool(
        isinstance(not_before, (int, float)) and not isinstance(not_before, bool) and float(not_before) > now
    ) or bool(re.search(r"quota|price window|usage limit|peak|5 ?h window|429", blob))
    if not window:
        return None
    provider = _text(result.get("provider") or context.get("provider")) or "the provider"
    # A defer always names when it is looked at again: the window's own end when
    # it is known and in the future, else a fixed revisit (never "now", which
    # left the row deferred with no revisit at all).
    known = isinstance(not_before, (int, float)) and not isinstance(not_before, bool) and float(not_before) > now
    until = float(not_before) if known else now + S17_REVISIT_SEC
    return S17.decide(
        reason=f"{provider} is inside a quota or price window; dispatch deferred",
        not_before=until,
        evidence={"provider": provider, "not_before": until},
        brief=f"Defer dispatch of this row until {provider}'s window closes; do not spend the retry budget on it.",
    )


@_normalise
def detect_clobbered_branch(row, children, facts, context) -> Decision | None:
    """S18: a resubmit force-moved the branch to the base, wiping the commits."""
    if facts.get("branch_equals_branch_head") is not False:
        return None
    if facts.get("result_head_exists") is not True:
        return None
    base_head = _text(facts.get("base_head"))
    branch_head = _text(facts.get("branch_head"))
    if not base_head or not branch_head or not _same_sha(base_head, branch_head):
        return None
    result_head = _review_head(row)
    return S18.decide(
        reason=f"{_text(row.get('head_branch'))} equals the base at {branch_head[:7]}; the author's commits are gone",
        field_fix={"head_sha": result_head or None, "commits": _commits(_result(row))},
        evidence={"branch_head": branch_head, "base_head": base_head, "result_head": result_head},
        brief=(
            f"Restore the author's commits: {_text(row.get('head_branch'))} was force-reset to the base "
            f"({branch_head[:7]}) while the result head {result_head[:7] or '(unrecorded)'} still exists. "
            "Re-point the branch at the result head (no force-push of new work) and confirm the diff."
        ),
    )


DEFAULT_MAX_STALE_COMMITS = 25


@_normalise
def detect_stale_base_approval(row, children, facts, context) -> Decision | None:
    """S19: an approval older than N target commits; re-verify the merged tree."""
    review = _review_state(row) or {}
    approved = review.get("approved")
    if not isinstance(approved, dict) or not approved.get("reviewers"):
        return None
    ahead = facts.get("target_commits_ahead")
    if not isinstance(ahead, int) or isinstance(ahead, bool):
        return None
    limit = int(context.get("max_stale_commits") or DEFAULT_MAX_STALE_COMMITS)
    if ahead <= limit:
        return None
    base = _text(row.get("base_branch")) or _text(facts.get("base_branch"))
    return S19.decide(
        reason=f"approval is {ahead} target commits old (limit {limit}); the merged tree is unverified",
        brief=(
            f"RE-VERIFY the merged tree: merge origin/{base or '<target>'} into "
            f"{_text(row.get('head_branch'))} and run the suite. The approval predates {ahead} target commits."
        ),
        evidence={"target_commits_ahead": ahead, "limit": limit},
        field_fix={"reverify_merged_tree": True},
    )


def flaky(runs: Iterable[Iterable[str]]) -> list[str]:
    """S20: tests that FAIL in some identical runs and PASS in others.

    ``runs`` is an iterable of per-run failing-test names. It is materialised
    ONCE up front: a caller may hand in a generator (``flaky_runs`` is often
    built lazily), and iterating a spent iterator a second time made every run
    look empty -- so S20 silently never fired. An empty input has no evidence
    of flakiness and returns ``[]``.
    """
    materialised = [list(run or ()) for run in runs or ()]
    if not materialised:
        return []
    names: set[str] = set()
    failures: Counter[str] = Counter()
    for run in materialised:
        failing = {_text(t) for t in run if _text(t)}
        names.update(failing)
        failures.update(failing)
    total = len(materialised)
    # A test is flaky when it failed in at least one run AND passed in another.
    return [name for name in sorted(names) if 0 < failures[name] < total]


@_normalise
def detect_flaky_test(row, children, facts, context) -> Decision | None:
    """S20: a test that differs between identical runs -- rerun x3 before blocking."""
    # Materialise ONCE: ``flaky_runs`` is often a lazily-built generator, and
    # re-iterating it for the evidence count (``len(list(runs))``) consumed an
    # already-spent iterator, so the log line said ``runs: 0`` for exactly the
    # generator case the detector exists to catch. Count what ``flaky`` saw.
    runs = [list(run or ()) for run in (facts.get("flaky_runs") or context.get("flaky_runs") or [])]
    unstable = flaky(runs)
    if not unstable:
        return None
    return S20.decide(
        reason=f"{', '.join(unstable)} differs between identical runs",
        field_fix={"rerun": 3, "flaky_tests": unstable},
        evidence={"flaky": unstable, "runs": len(runs)},
        brief=(
            "RERUN the suite three times before blocking on "
            + ", ".join(unstable)
            + ": the result differs between identical runs, so a single failure is not evidence."
        ),
        cap=3,
    )


# ── the registry (ONE order; first match wins) ──────────────────────────────
DETECTORS: dict[str, _Detector] = {
    "reviewer_unavailable": detect_reviewer_unavailable,
    "review_timeout": detect_review_timeout,
    "unroutable_reviewer": detect_unroutable_reviewer,
    "false_findings": detect_false_findings,
    "approve_wrong_head": detect_approve_wrong_head,
    "review_overreach": detect_review_overreach,
    "unpushed_head": detect_unpushed_head,
    "merge_conflict": detect_merge_conflict,
    "merged_tree_failure": detect_merged_tree_failure,
    "host_dependent_test": detect_host_dependent_test,
    "base_suite_failing": detect_base_suite_failing,
    "flaky_test": detect_flaky_test,
    "superseded": detect_superseded,
    "composite_baseline": detect_composite_baseline,
    "empty_feeder": detect_empty_feeder,
    "child_over_limit": detect_child_over_limit,
    "failed_host_pin": detect_failed_host_pin,
    "provider_window": detect_provider_window,
    "clobbered_branch": detect_clobbered_branch,
    "stale_base_approval": detect_stale_base_approval,
}


#: THE catalog. Order matters: the first detector that answers wins, so a
#: cancellation (S12) and a baseline outcome (S14) are decided before the
#: evidence-shaped retries they would otherwise shadow.
SCENARIOS: tuple[Scenario, ...] = (
    S12,
    S14,
    S15,
    S1,
    S2,
    S3,
    S13,
    S18,
    S5,
    S19,
    S6,
    S7,
    S8,
    S20,
    S11,
    S9,
    S10,
    S16,
    S17,
    S4,
)

SCENARIO_BY_ID: dict[str, Scenario] = {spec.id: spec for spec in SCENARIOS}


# ── decide, with the row's history applied ─────────────────────────────────
def _detect_first(row, children, facts, context) -> Decision | None:
    for spec in SCENARIOS:
        detector = DETECTORS[spec.detector]
        try:
            decision = detector(row, children, facts, context)
        except Exception:  # noqa: BLE001 -- one detector must never stop the sweep
            log.warning("doctor.scenarios: detector %s raised on job=%s", spec.detector, _text(row.get("id")))
            continue
        if decision is not None:
            return decision
    return None


def _with_history(decision: Decision, row: dict[str, Any], now: float) -> Decision:
    """Apply the cap and the backoff: a decision that already ran waits.

    * at or past the scenario's cap -> ``escalate`` with a named owner (once);
    * a previous action on this row inside ``backoff_sec`` -> ``skip_reason``
      set, so the executor counts it as waiting instead of acting again.
    The decision object is immutable, so this returns a new one.
    """
    attempts = attempts_of(row)
    acting = decision.action
    # A Decision built without a cap or a backoff cannot bound itself, and the
    # catalog's job is to classify every row rather than abort the sweep for one
    # it merely cannot bound. The registry always fills both (the dataclass types
    # them non-optional and every scenario carries 3/900), so this is a backstop:
    # a null cap means "no cap" and a null backoff means "no wait", never a
    # TypeError out of a comparison.
    cap = decision.cap if decision.cap is not None else _NO_CAP
    backoff_sec = 0.0 if decision.backoff_sec is None else decision.backoff_sec
    if acting in MUTATING_ACTIONS and attempts >= cap:
        escalated = Scenario(
            id=decision.scenario,
            title="",
            detector="",
            action="escalate",
            owner=SCENARIO_BY_ID[decision.scenario].owner or OWNER_QUEUE,
            brief="",
            cap=cap,
            backoff_sec=backoff_sec,
        )
        # Escalate ONCE: a row past its cap pages a person a single time, then
        # every later sweep reports it as waiting on the named owner.
        return escalated.decide(
            reason=f"{decision.scenario} attempted {attempts} time(s), cap {cap}: needs a person",
            brief=decision.brief,
            field_fix=decision.field_fix,
            evidence=decision.evidence,
            needs_model=decision.needs_model,
            acted_at=decision.acted_at,
            # Already escalated ONLY when the row's recorded decision IS the escalation.
            # Reading any recorded attempt as "escalated" (the old test, last_action_at)
            # meant the row's last REQUEUE at the cap counted as the page, so the
            # escalation was never recorded and the row went silent (live 2026-11-07:
            # seven S1 review children stuck at attempt 3 for 99-192 min).
            skip_reason=("already escalated; awaiting the named owner" if _already_escalated(row) else None),
        )
    if acting == "defer":
        return _defer_with_history(decision, row, now, attempts)
    skip = None
    last = last_action_at(row)
    previous = _text(_triage(row).get("scenario"))
    if acting in MUTATING_ACTIONS and last is not None and previous == decision.scenario and now - last < backoff_sec:
        skip = f"acted {int(now - last)}s ago, backoff {int(backoff_sec)}s"
    # An escalation happens ONCE: attempts already count the actions that led to
    # it, so a row at or past its cap must not page a person every sweep.
    if skip is None and acting == "escalate" and attempts > 0 and _already_escalated(row):
        skip = "already escalated; awaiting the named owner"
    elif skip is None and acting not in MUTATING_ACTIONS and acting != "escalate" and attempts > 0:
        skip = f"already decided {attempts} time(s); not repeating the {acting} action"
    return Decision(
        scenario=decision.scenario,
        action=acting,
        reason=decision.reason,
        owner=decision.owner,
        brief=decision.brief,
        field_fix=decision.field_fix,
        evidence=decision.evidence,
        needs_model=decision.needs_model,
        not_before=decision.not_before,
        cap=decision.cap,
        backoff_sec=decision.backoff_sec,
        acted_at=decision.acted_at,
        skip_reason=skip,
    )


def _already_escalated(row: dict[str, Any]) -> bool:
    """Whether the row's recorded triage decision is an escalation (the page was delivered)."""
    return _text(_triage(row).get("action")) == "escalate" and last_action_at(row) is not None


def _defer_with_history(decision: Decision, row: dict[str, Any], now: float, attempts: int) -> Decision:
    """S17's revisit: wait until ``not_before``, re-defer at most ``S17_MAX_REVISITS`` times, then escalate once.

    The first defer and each revisit are recorded (an attempt each), so the cap
    reads the row's own history; a row still inside its window is skipped
    without a write.
    """
    block = _triage(row)
    previous = _text(block.get("scenario"))
    revisit = block.get("not_before")
    if previous == decision.scenario and _text(block.get("action")) == "defer":
        if isinstance(revisit, (int, float)) and not isinstance(revisit, bool) and now < float(revisit):
            return _replace(decision, skip_reason=f"deferred until {int(float(revisit))} (revisit)")
        if attempts >= 1 + S17_MAX_REVISITS:
            return _replace(
                decision,
                action="escalate",
                owner=SCENARIO_BY_ID[decision.scenario].owner or OWNER_QUEUE,
                reason=f"{decision.scenario} deferred {attempts} time(s) and the window did not close: needs a person",
                not_before=None,
            )
    elif previous == decision.scenario and _already_escalated(row):
        return _replace(decision, action="escalate", skip_reason="already escalated; awaiting the named owner")
    return decision


def _replace(decision: Decision, **changes: Any) -> Decision:
    from dataclasses import replace

    return replace(decision, **changes)


def _context(ctx: dict | None, now: float | None) -> dict:
    context = dict(ctx or {})
    if now is not None:
        context.setdefault("now", float(now))
    return context


def detect(
    row: dict[str, Any],
    *,
    children: Iterable[dict[str, Any]] = (),
    facts: dict[str, Any] | None = None,
    context: dict[str, Any] | None = None,
    now: float | None = None,
) -> Decision | None:
    """The scenario for ``row``, or None when the catalog does not know it.

    Pure: everything the decision needs -- the row, its review children, the git
    facts and the supporting context (served models, diff size, the review job's
    baseline, the run history) -- is an argument. No network, no bus, no clock
    beyond the injected ``now``.
    """
    if not isinstance(row, dict) or not row:
        return None
    now = time.time() if now is None else float(now)
    kids = _children_for(row, children)
    decision = _detect_first(row, kids, dict(facts or {}), _context(context, now))
    if decision is None:
        return None
    return _with_history(decision, row, now)


def note_attempt(row: dict[str, Any], decision: Decision, *, now: float) -> dict[str, Any]:
    """Record that ``decision`` was (or would be) executed, in ``result.triage``.

    Returns the block it wrote. The executor writes it to the row; a dry run
    keeps it in memory only. The attempt counter is what the cap reads, and
    ``acted_at`` is what the backoff reads.
    """
    block = dict(_triage(row))
    block.update(decision.as_dict())
    if decision.owner:
        block["owner"] = decision.owner
    block["attempt"] = attempts_of(row) + 1
    block["acted_at"] = float(now)
    block.setdefault("first_seen_at", float(now))
    block["updated_at"] = float(now)
    result = _result(row)
    result["triage"] = block
    if isinstance(row, dict):
        row["result"] = result
    return block


def classify_all(rows: Iterable[dict[str, Any]], *, now: float | None = None) -> list[dict[str, Any]]:
    """Decision for each ``{"job", "children", "facts", "context"}`` entry (order kept).

    An entry the catalog does not know is counted as unclassified, never dropped:
    a silently skipped row is a stuck row nobody sees.
    """
    now = time.time() if now is None else float(now)
    out: list[dict[str, Any]] = []
    for entry in rows or []:
        if not isinstance(entry, dict):
            continue
        row = entry.get("job")
        decision = detect(
            row,
            children=entry.get("children") or (),
            facts=entry.get("facts") or {},
            context=entry.get("context"),
            now=now,
        )
        if decision is None:
            continue
        out.append({"job_id": _text(row.get("id")), "decision": decision, "scenario": decision.scenario})
    return out


def counters(decisions: Iterable[Any]) -> dict[str, int]:
    """Per-scenario counters plus ``total`` (and ``acted`` for acting decisions)."""
    counts: Counter[str] = Counter()
    acted = 0
    total = 0
    for item in decisions or []:
        decision = item.get("decision") if isinstance(item, dict) else item
        if not isinstance(decision, Decision):
            continue
        total += 1
        counts[decision.scenario] += 1
        if decision.action in MUTATING_ACTIONS and not decision.skip_reason:
            acted += 1
    summary: dict[str, int] = {spec.id: int(counts.get(spec.id, 0)) for spec in SCENARIOS}
    summary["total"] = total
    summary["acted"] = acted
    return summary


def format_counter_line(counter: dict[str, Any] | None) -> str:
    """One status line: ``triage_scenarios: total=N acted=M S1=x ...`` (nonzero only)."""
    counter = counter or {}
    parts = [f"total={int(counter.get('total') or 0)}", f"acted={int(counter.get('acted') or 0)}"]
    for spec in SCENARIOS:
        value = int(counter.get(spec.id) or 0)
        if value:
            parts.append(f"{spec.id}={value}")
    return "triage_scenarios: " + " ".join(parts)


# ── the bounded executor ───────────────────────────────────────────────────
#: The structured log line's marker: one per decision, JSON after it.
LOG_MARKER = "triage_scenario"


def _log_line(decision: Decision, job_id: str, *, acted: bool, dry_run: bool) -> dict[str, Any]:
    payload = {
        "event": LOG_MARKER,
        "job_id": job_id,
        "scenario": decision.scenario,
        "action": decision.action,
        "acted": bool(acted),
        "dry_run": bool(dry_run),
        "owner": decision.owner,
        "needs_model": decision.needs_model,
        "attempt": None,
    }
    if decision.skip_reason:
        payload["skipped"] = decision.skip_reason
    return payload


def sweep(
    rows: Iterable[dict[str, Any]],
    *,
    act: Callable[[str, Decision, dict[str, Any]], Any] | None = None,
    now: float | None = None,
    dry_run: bool = True,
    cap: int = 5,
    persist: Callable[[Decision, dict[str, Any]], Any] | None = None,
    keep_decisions: bool = False,
    handed_over: Iterable[str] = (),
) -> dict[str, Any]:
    """Classify every row and execute at most ``cap`` actions.

    ``handed_over`` (HCP-02, 2026-11-07) names scenario ids a live control-plane
    loop resolves: their decisions are classified and logged (``wait:
    handed_over``) but neither acted on nor recorded, so the doctor pages no one
    and spends no attempt for work a loop owns.

    ``rows`` are ``{"job", "children", "facts", "context"}`` entries. ``act`` is
    the doctor's executor -- ``act(action, decision, row)`` -- so the module stays
    free of bus calls and the doctor keeps its guards. A dry run logs every
    decision and executes none. One structured log line per decision; per
    scenario counters in the summary.

    ``persist(decision, row)`` is called with the row AFTER ``note_attempt``
    recorded the attempt, and never in a dry run. The block this module writes
    is otherwise in-memory only: a caller that does not persist it re-reads
    attempt 0 / acted_at None on the next pass, so the cap and the backoff never
    advance and the same row is acted on forever. It is a hook (not a bus call)
    so this module keeps its no-network contract.

    TWO counters, deliberately separate:

    * ``acted`` -- the executor CARRIED OUT a mutating action. Only that spends
      the sweep's action budget;
    * ``recorded`` -- the decision was written to the row as an attempt. Every
      decision that RESOLVES a row is recorded, mutating or not, because
      ``_with_history`` reads the attempt counter to stop repeating itself: an
      escalation nobody recorded was an escalation repeated on every sweep,
      and its classification stayed invisible on the bus. A non-mutating
      decision the row ALREADY carries (``skip_reason`` set: "already
      escalated" / "already decided") is nothing new to write -- the attempt it
      waits on is on the row -- so it is not recorded again. Re-recording it
      advanced the attempt on every sweep, persisted every time, and paged the
      owner with it.

    The other branches (``capped``, either ``skip_reason`` wait, ``no_op``,
    ``error``) neither spend the budget nor record. In particular a FAILED
    action must raise out of the executor: an action that returns normally is
    counted as carried out, so a refused cancel that only logged ``code=409``
    advanced the cap and the backoff while nothing had been cancelled.

    ``keep_decisions`` adds the decisions this pass took to the summary under
    ``decisions``, each with ``acted`` and the ``wait`` it landed in (None when
    it was neither skipped, capped, declined nor failed). A caller that needs to
    count or record them must read THIS list rather than classify the entries
    again: after an acting sweep the rows carry their new attempt, so a second
    pass would decide against state the first pass just wrote.
    """
    now = time.time() if now is None else float(now)
    decisions = classify_all(rows, now=now)
    summary: dict[str, Any] = {spec.id: 0 for spec in SCENARIOS}
    summary.update(
        {
            "total": 0,
            "acted": 0,
            "recorded": 0,
            "capped": 0,
            "no_op": 0,
            "errors": 0,
            "dry_run": bool(dry_run),
            "rows": 0,
            "unclassified": 0,
            "handed_over": 0,
        }
    )
    handed = {str(sid or "").strip().upper() for sid in handed_over or ()}
    entries = list(rows or [])
    summary["rows"] = len(entries)
    summary["unclassified"] = max(0, len(entries) - len(decisions))
    budget = max(0, int(cap))
    decided: list[dict[str, Any]] = []
    resolved = {(_text(e.get("job", {}).get("id"))): e for e in entries if isinstance(e, dict)}
    for item in decisions:
        decision: Decision = item["decision"]
        job_id = item["job_id"]
        summary["total"] += 1
        summary[decision.scenario] += 1
        mutating = decision.action in MUTATING_ACTIONS
        skip_reason = decision.skip_reason
        row = resolved.get(job_id, {}).get("job") or {}
        if decision.scenario.upper() in handed:
            # A live loop owns this scenario: the doctor only names it.
            wait, acted, recorded = "handed_over", False, False
            summary["handed_over"] += 1
        elif mutating and skip_reason:
            # Waiting: the cap, the backoff or an escalation already delivered.
            # Not an error, not a budget spend, and nothing new to record -- the
            # attempt it is waiting on is already on the row.
            wait = "skipped"
            acted = recorded = False
        elif mutating and budget <= 0:
            summary["capped"] += 1
            wait, acted, recorded = "capped", False, False
        elif mutating and not dry_run and act is not None:
            try:
                act(decision.action, decision, row)
            except NoOpAction as exc:
                # The executor declined: no attempt is consumed, no backoff
                # advances, and it is not an error.
                log.info("doctor.scenarios: no-op for %s job=%s: %s", decision.scenario, job_id, exc)
                wait, acted, recorded = "no_op", False, False
                summary["no_op"] += 1
            except Exception as exc:  # noqa: BLE001 -- one action must not stop the sweep
                # The action did NOT happen (the executor raises when the bus
                # refuses it): spending the budget here would advance the cap
                # and the backoff off an action that never took place.
                log.error("doctor.scenarios: action %s failed job=%s: %s", decision.action, job_id, exc)
                wait, acted, recorded = "failed", False, False
                summary["errors"] += 1
            else:
                wait, acted, recorded = None, True, True
                budget -= 1
                summary["acted"] += 1
        elif not mutating and skip_reason:
            # Waiting: the row already carries this non-mutating decision.
            # _with_history sets skip_reason for a decision the row has taken
            # before ("already escalated" / "already decided"), and the attempt
            # it is waiting on is already on the row. Recording it again
            # advanced the attempt on every sweep, kept calling persist -- and
            # so paged the owner every few minutes, breaking escalate-once.
            wait = "skipped"
            acted = recorded = False
        else:
            # Not a mutating action, or a dry run. Either way there is no
            # action to carry out; the decision is still recorded in a live
            # sweep, because escalate/require_fix/defer must page a person
            # ONCE and their classification must be visible on the bus.
            #
            # ``act`` is NOT part of this condition. A caller with no executor
            # still classifies (``act`` is only needed to CARRY OUT an action),
            # and gating the record on it meant an escalate from such a sweep
            # was never written: attempts_of stayed 0, _with_history's
            # escalate-once guard could never fire, and the row paged a person
            # on every sweep -- the exact failure this branch exists to stop.
            wait, acted = None, False
            recorded = not dry_run
        if keep_decisions:
            decided.append(
                {
                    "job_id": job_id,
                    "decision": decision,
                    "scenario": decision.scenario,
                    "acted": acted,
                    "recorded": recorded,
                    "wait": wait,
                }
            )
        if recorded and isinstance(row, dict) and row:
            note_attempt(row, decision, now=now)
            summary["recorded"] += 1
            if persist is not None:
                persist(decision, row)
        payload = _log_line(decision, job_id, acted=acted, dry_run=dry_run)
        if wait:
            payload["wait"] = wait
        elif skip_reason:
            # Waiting without having spent a branch above (the escalation the
            # row already carries): still a wait, and the payload must say so.
            payload["wait"] = "skipped"
        if recorded:
            payload["recorded"] = True
        payload["attempt"] = attempts_of(row)
        log.info("%s %s", LOG_MARKER, json.dumps(payload, sort_keys=True, ensure_ascii=True))
    if keep_decisions:
        summary["decisions"] = decided
    return summary


def triage_block(row: dict[str, Any]) -> dict[str, Any]:
    """The row's ``result.triage`` block ({} when absent)."""
    return _triage(row)


# ── the documentation, generated from the registry ─────────────────────────
def render_doc() -> str:
    """``docs/TRIAGE_SCENARIOS.md`` -- the data table, generated.

    Every row comes from :data:`SCENARIOS`; the test that compares this with the
    checked-in file is what keeps the documentation from drifting.
    """
    lines = [
        "# Stuck-row triage scenarios (generated)",
        "",
        "GENERATED by `scripts/gen_triage_scenarios.py` from `hive/workers/doctor_scenarios.py`.",
        "Do not edit this file: edit the registry and regenerate (a test fails on drift).",
        "",
        'Operator 2026-11-01: "we need to account for these scenarios better and automate". Each row',
        "below is one scenario observed on the production queue on 2026-10-31: its deterministic",
        "detector, the automated action, the owner when a person is needed, and the cap/backoff that",
        "stops it looping. A model is consulted only for S4, and only through the doctor model chain.",
        "",
        "| id | scenario | detector | action | owner | cap | backoff | model | implemented by |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    for spec in SCENARIOS:
        lines.append(
            "| "
            + " | ".join(
                [
                    spec.id,
                    spec.title,
                    f"`{spec.detector}`",
                    f"`{spec.action}`",
                    spec.owner or "-",
                    str(spec.cap),
                    f"{int(spec.backoff_sec)}s",
                    "yes" if spec.needs_model else "no",
                    spec.implemented_by or "-",
                ]
            )
            + " |"
        )
    lines += [
        "",
        "## What happens to the row",
        "",
        "* `result.triage.scenario` names the scenario; `result.triage.next_action` is the one line an",
        "  operator reads; `result.triage.attempt` and `result.triage.acted_at` drive the cap and backoff.",
        "* Actions: `requeue` (with a field fix), `continuation` (a job whose brief carries the exact",
        "  findings or failing test names), `cancel` (superseded/over-limit, with evidence),",
        "  `submit_review` (next roster family), `approve` (mark approved_mergeable), `arbitrate`",
        "  (S4 only, model-assisted), `recover_push`, `reverify`, `defer`, `rerun`, `no_action`, or",
        "  `escalate` once with a named owner.",
        "* At the scenario's cap the action becomes `escalate` with an owner: nothing loops.",
        "",
        "## Sibling doctor jobs referenced (not duplicated)",
        "",
        "* `adopt-legacy-reviews` -- review_state adoption (`hive/review_queue.py`).",
        "* `remediation r6` -- review-overreach remediation (`hive/workers/remediation.py`).",
        "* head-match -- the approve-head gate (`doctor.interpret_review_outcome`).",
        "* model-chain -- the only model door, slot aware (`doctor.invoke_doctor_agent`).",
        "* review queue -- cross-family submit and backoff (`doctor.run_review_queue_sweep`).",
        "* merge train -- conflict, merged-tree and stale-base comparison (`hive/workers/merge_train.py`).",
        "",
        "## Switch and counters",
        "",
        "* `HIVE_DOCTOR_SCENARIOS` (default on) enables the sweep; `HIVE_DOCTOR_SCENARIOS_DRY_RUN=1` logs",
        "  decisions without acting; `HIVE_DOCTOR_SCENARIOS_MAX_PER_SWEEP` caps actions per sweep.",
        "* Counters per scenario ride on the doctor status (`triage_scenarios`) and the weekend triage",
        "  line (`scripts/hive_status.py`). They describe the LAST sweep, per stuck row: a row waiting",
        "  out its backoff, capped, declined or already escalated is logged but not counted, and each",
        "  sweep replaces the numbers instead of adding to them, so repeated sweeps over one backlog",
        "  report one backlog.",
        "",
    ]
    return "\n".join(lines)
