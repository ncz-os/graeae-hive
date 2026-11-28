"""Read a review verdict, and the commit it covers, from a job result.

Stdlib only, no bus or worker imports: the bus (``hive/bus/domain/review_dispatch.py``)
and the doctor (``hive/workers/doctor.py``) both read review results and must read
them the same way. Two producer shapes exist for a finished review job:

* legacy: a top-level ``result.verdict`` dict with a string ``verdict`` (and a
  ``head`` or ``head_sha`` naming the reviewed commit);
* worker: ``result.verdict`` is null and the verdict sits at ``result.reviewer.verdict``
  (``hive/review_record.py``), next to the shas of the commit the job left the
  branch at (``remote_sha`` when ``remote_verified`` is true, else ``head_sha``).

A needs-review ROW carries the same facts in a third place, ``result.review_evidence``
(written by the worker's loop, or by the bus when it reconciles a review child), so
the row helpers below look there too.
"""

from __future__ import annotations

import json
import os
import re
from collections.abc import Mapping
from datetime import UTC

SHORT_SHA = 7
_MIN_PREFIX = 7


def text_value(value) -> str | None:
    """``value`` stripped, or None when it is not a non-blank string."""
    return value.strip() if isinstance(value, str) and value.strip() else None


def child_verdict(child_result: dict) -> dict | None:
    """The review child's verdict as ``{"verdict": str, "head": str | None}``, or None.

    Two producer shapes exist. The legacy one is a top-level ``result.verdict``
    dict with a string ``verdict`` (returned unchanged). The real worker result
    has ``result.verdict`` null and the verdict at ``result.reviewer.verdict``
    (``hive/review_record.py``), next to the shas of the commit the review job
    left the branch at: ``    remote_sha`` when ``remote_verified`` is true (what
    the remote really holds), else ``head_sha``. Anything else is unusable.

    Never raises: a non-dict root (prose, a truncated write, a bare list)
    is unusable, not an error.
    """
    if not isinstance(child_result, dict):
        return None
    verdict = child_result.get("verdict")
    if isinstance(verdict, dict) and text_value(verdict.get("verdict")):
        return verdict
    reviewer = child_result.get("reviewer")
    text = text_value(reviewer.get("verdict")) if isinstance(reviewer, dict) else None
    if not text:
        return None
    if text.lower() == "approve" and not named_model(reviewer.get("model")):
        # FB40: a worker approve without a named reviewer is not approval —
        # the reconcile gate must not complete code work on a model-less claim.
        return None
    remote = text_value(child_result.get("remote_sha")) if child_result.get("remote_verified") is True else None
    return {"verdict": text.lower(), "head": remote or text_value(child_result.get("head_sha"))}


COMMENT_AS_APPROVE_ENV = "HIVE_CP_COMMENT_AS_APPROVE"
_BLOCKING_SEVERITIES = frozenset({"critical", "high"})


def comment_as_approve_enabled(env=None) -> bool:
    """Whether the control plane reads a ``comment`` review like the engine does (default OFF; changes merge eligibility)."""
    raw = str((env if env is not None else os.environ).get(COMMENT_AS_APPROVE_ENV, "off")).strip().lower()
    return raw in ("1", "on", "true", "yes")


GATE_CHECK_FIELD = "review_envelope_check"
GATE_ENV = "HIVE_ENGINE_GATE"
GATE_RECORDED_ENV = "HIVE_ENGINE_GATE_RECORDED"
GATE_SINCE_ENV = "HIVE_ENGINE_GATE_ENFORCED_SINCE"
#: ``HIVE_ENGINE_GATE_RECORDED`` values that switch the recorded checks off for a reader (anything else honours them)
_RECORDED_OFF = frozenset({"ignore", "ignored", "off", "no", "false", "0"})


def _env(env):
    return env if env is not None else os.environ


def gate_enforcing(env=None) -> bool:
    """Whether THIS process runs with ``HIVE_ENGINE_GATE=enforce`` (the readers must carry the bus's switch)."""
    return str(_env(env).get(GATE_ENV, "off")).strip().lower() == "enforce"


def gate_recorded_honored(env=None) -> bool:
    """Whether a reader honours recorded engine-gate checks at all (default yes, and only while it is enforcing).

    The readers (the control plane, the doctor) read a check only while their own ``HIVE_ENGINE_GATE`` is ``enforce``: the
    bus writes checks under enforce only, and with the gate off or in dry_run a field on a child is just worker input.
    ``HIVE_ENGINE_GATE_RECORDED=ignore`` (also ``ignored`` / ``off`` / ``no`` / ``false`` / ``0``) switches them off for
    a reader that must read the quorum as if the gate had never enforced.
    """
    if not gate_enforcing(env):
        return False
    return str(_env(env).get(GATE_RECORDED_ENV, "honor")).strip().lower() not in _RECORDED_OFF


#: refusal classes that mean "this review carries no valid signature": the fail-closed read only applies when the enforced
#: class set includes one of them (a stale_head-only stage 1 must not drop children for being unsigned)
_UNSIGNED_CLASSES = frozenset({"no_envelope", "bad_shape", "key_unknown", "bad_signature"})
#: how far ahead of now a cutover may be before it is read as a mistake (clock skew between the units)
_CUTOVER_SKEW_S = 300.0
#: an epoch above this is milliseconds (year 5138 in seconds): invalid, never converted
_MAX_EPOCH_S = 1e11
_cutover_warned = False


def gate_enforced_since(env=None) -> float | None:
    """The enforce cutover as epoch seconds, or None when none is set (the fail-closed read is then off).

    ``HIVE_ENGINE_GATE_ENFORCED_SINCE``: epoch seconds or an ISO-8601 time (``2026-11-15T01:00:00Z``; a time with no zone
    is read as UTC). It is the moment ``HIVE_ENGINE_GATE=enforce`` went live on the bus, taken AFTER the bus restart.
    A value that cannot be trusted is NOT "unset": it reads as 0, so every review child that was not screened is dropped
    (a typo must not silently keep old children counting). Invalid are: garbage, ``nan`` / ``inf`` / negative / zero, a
    millisecond epoch (above 1e11), and a time more than five minutes in the future (every child would predate it).
    """
    raw = str(_env(env).get(GATE_SINCE_ENV, "") or "").strip()
    if not raw:
        return None
    import math
    import time as _time

    try:
        value = float(raw)
    except ValueError:
        from datetime import datetime

        try:
            parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        except ValueError:
            return 0.0
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=UTC)
        value = parsed.timestamp()
    if not math.isfinite(value) or value <= 0 or value > _MAX_EPOCH_S or value > _time.time() + _CUTOVER_SKEW_S:
        return 0.0
    return value


def gate_failclosed_applies(env=None) -> bool:
    """Whether the fail-closed read (:func:`gate_unscreened`) applies to this reader: enforcing, and the enforced class set
    reaches the unsigned classes.

    ``HIVE_ENGINE_GATE_ENFORCE_CLASSES`` (the bus's switch, carried by the readers) narrows enforcement to named classes;
    with a stale_head-only stage 1 a child that was merely never screened is not a refusal, so it keeps counting. Unset,
    ``*``, a class list naming an unsigned class, or a malformed list (which enforces everything) all apply it.
    """
    if not gate_recorded_honored(env):
        return False
    from hive.engine import bus_gate

    classes, _error = bus_gate.parse_enforce_classes(_env(env).get("HIVE_ENGINE_GATE_ENFORCE_CLASSES"))
    return classes is None or bool(classes & _UNSIGNED_CLASSES)


def gate_refusal(child_result, env=None) -> dict | None:
    """The engine gate's recorded refusal of this review child, or None (2026-11-14, lane B HIGH).

    The bus reconcile (``hive.bus.domain.review_dispatch.reconcile_review_parent``) screens every review child and,
    under ``HIVE_ENGINE_GATE=enforce``, writes the check beside the child's own result. A check that was ENFORCED
    (``enforced`` is True: the source and the refusal class were inside the staged scope) and not valid is a refused
    review: its words never reach a quorum, a marker or a doctor write-back. Anything else (no check, a dry_run check,
    a tally-only exempt refusal, a valid one) is None. Read only while the reader itself enforces
    (:func:`gate_recorded_honored`); the bus rewrites the check on every done-PATCH under enforce, so a value a worker
    puts there lives only until the next reconcile of that child.
    """
    if not isinstance(child_result, Mapping) or not gate_recorded_honored(env):
        return None
    check = child_result.get(GATE_CHECK_FIELD)
    if isinstance(check, Mapping) and check.get("enforced") is True and check.get("valid") is False:
        return check
    return None


def _pending_check(check) -> bool:
    """A check the bus granted ``pending``: a correctly signed review, every check but the head passed (``stale_head`` class)."""
    return (
        isinstance(check, Mapping)
        and check.get("pending") is True
        and check.get("class") == "stale_head"
        and check.get("signed") is True
        and check.get("enforced") is False
    )


def gate_pending(child_result, env=None) -> dict | None:
    """The bus-written ``pending`` check of this review child, or None (reader must enforce, like every recorded check)."""
    if not isinstance(child_result, Mapping) or not gate_recorded_honored(env):
        return None
    check = child_result.get(GATE_CHECK_FIELD)
    return check if _bus_written_check(check) and _pending_check(check) else None


def gate_signed_model(child_result, env=None, *, rows=()) -> str:
    """The reviewer model the engine gate VERIFIED for this child ('' when the gate did not verify one).

    The unsigned ``reviewer.model`` is the worker's claim; a quorum of distinct families counted from claims lets one
    signed review fill two seats. An enforced, valid check carries the model the signed envelope names, and that is
    the model the control plane counts.
    """
    if not isinstance(child_result, Mapping) or not gate_recorded_honored(env):
        return ""
    if rows:
        # a lane-B row is never gated, so a check on it is nobody's: it names no verified model
        from hive.core import lane_b

        if any(lane_b.gate_hit(row, env) for row in rows if isinstance(row, Mapping)):
            return ""
    check = child_result.get(GATE_CHECK_FIELD)
    if not _bus_written_check(check):
        return ""
    accepted = (check.get("enforced") is True and check.get("valid") is True) or _pending_check(check)
    return named_model(check.get("model")) if accepted else ""


def gate_signed_head(child_result, env=None, *, rows=()) -> str:
    """The head the signed envelope names for this child ('' when the gate did not verify one).

    Under enforce the control plane binds a review to the head the engine SIGNED, not to the head the worker's unsigned
    result claims: a verified, valid check (the bus accepted the envelope head as the head the row is judged at) or a
    pending one (a correctly signed review that arrived before the control plane's facts caught up with the branch tip,
    ``pending`` on the check) carries ``envelope_head``. A replayed old envelope under an unsigned claim of the delivered
    head then names its OWN head and matches nothing. Same trust rules as :func:`gate_signed_model`.
    """
    if not isinstance(child_result, Mapping) or not gate_recorded_honored(env):
        return ""
    if rows:
        from hive.core import lane_b

        if any(lane_b.gate_hit(row, env) for row in rows if isinstance(row, Mapping)):
            return ""
    check = child_result.get(GATE_CHECK_FIELD)
    if not _bus_written_check(check) or check.get("signed") is not True:
        return ""
    accepted = (check.get("enforced") is True and check.get("valid") is True) or _pending_check(check)
    return text_value(check.get("envelope_head")) or "" if accepted else ""


def _child_time(child) -> float:
    """When a review child last moved: ``ended_at``, else ``last_update_at``, else ``started_at`` (in that order).

    inf when it has no clock at all: nothing then proves it predates the cutover, so it is read as after it.
    """
    for key in ("ended_at", "last_update_at", "started_at"):
        value = child.get(key)
        if isinstance(value, (int, float)) and not isinstance(value, bool) and value > 0:
            return float(value)
    return float("inf")


def _bus_written_check(check) -> bool:
    """Whether ``check`` has the shape ``bus_gate.screen`` writes (mode enforce, boolean enforced and valid, a class)."""
    return (
        isinstance(check, Mapping)
        and check.get("mode") == "enforce"
        and isinstance(check.get("enforced"), bool)
        and isinstance(check.get("valid"), bool)
        and bool(check.get("class"))
    )


def gate_unscreened(child, *, parent=None, env=None) -> bool:
    """Whether a review child must be kept out of every quorum for want of a bus-written gate check (fail-closed read).

    Only while this reader enforces, the enforced class set reaches the unsigned classes (:func:`gate_failclosed_applies`)
    AND a cutover is set (``HIVE_ENGINE_GATE_ENFORCED_SINCE``). Then only a **done** child carrying a bus-written check
    counts; every other child that last moved at or after the cutover is dropped, whatever its status (running, cancelled,
    ``failed_completion``, needs-review, an odd spelling: the status is lower-cased first). Such a child was never reconciled
    (the bus screens a child when it is PATCHed done) or lost the field. The bus strips ``review_envelope_check`` from
    every worker PATCH, so a check on a done child is the bus's. Children that last moved before the cutover keep counting;
    lane-B rows are never gated, so never dropped. With enforce on and no cutover set it logs a warning once per process.
    """
    global _cutover_warned
    if not isinstance(child, Mapping) or not gate_failclosed_applies(env):
        return False
    since = gate_enforced_since(env)
    if since is None:
        if not _cutover_warned:
            _cutover_warned = True
            import logging

            logging.getLogger("hive.review_verdict").warning(
                "HIVE_ENGINE_GATE=enforce on this reader but %s is not set: the fail-closed read is OFF and an "
                "unscreened review child still counts toward a quorum",
                GATE_SINCE_ENV,
            )
        return False
    if _child_time(child) < since:
        return False
    result = child.get("result")
    if (
        str(child.get("status") or "").strip().lower() == "done"
        and isinstance(result, Mapping)
        and _bus_written_check(result.get(GATE_CHECK_FIELD))
    ):
        return False
    from hive.core import lane_b

    return not any(lane_b.gate_hit(row, env) for row in (child, parent) if isinstance(row, Mapping))


def gate_drops_child(child, *, parent=None, env=None) -> bool:
    """Whether the engine gate keeps this review child out of every quorum: refused, or (fail closed) never screened."""
    if not isinstance(child, Mapping):
        return False
    from hive.core import paid_review

    if paid_review.credit_child(child):
        if not isinstance(parent, Mapping):
            return True
        proof = paid_review.verified_credit(child)
        if not proof:
            return True
        from hive import review_queue

        return not paid_review.independent(
            proof[0].family, review_queue.author_models(parent.get("claimed_model"), parent.get("result"))
        )
    result = child.get("result")
    return gate_refusal(result if isinstance(result, Mapping) else {}, env) is not None or gate_unscreened(
        child, parent=parent, env=env
    )


def _finding_sources(child_result: dict) -> list[list]:
    """Every findings list the engine reads, in ``child_result.review_evidence`` (the payload the engine normalised).

    ``hive.engine.verdict._findings_of`` reads ``payload.findings`` plus each ``payload.reviewers[].findings``; the
    confirmation pass keeps its own ``confirm[*].findings``. A source that is absent is not an empty list: only a
    list that is really there proves the reviewer looked for findings.
    """
    evidence = child_result.get("review_evidence")
    if not isinstance(evidence, dict):
        return []
    sources: list[list] = []
    if isinstance(evidence.get("findings"), list):
        sources.append(evidence["findings"])
    for key in ("reviewers", "confirm"):
        for entry in evidence.get(key) or []:
            if isinstance(entry, dict) and isinstance(entry.get("findings"), list):
                sources.append(entry["findings"])
    return sources


def resolve_comment(child_result) -> str | None:
    """``approve`` / ``request_changes`` for a review child whose word is ``comment``, else None (2026-11-14).

    Only a reviewer the engine would accept resolves: ``reviewer.model`` must be a named model (a comment from no
    model or from ``(failed)`` is no review, as ``hive.engine.verdict.normalize`` refuses a model-less verdict), and a
    child that records a ``failure`` (``reviewer_unavailable``...) did not review at all.

    The engine's own reading of the child (``result.review_verdict``) wins; failing that, any critical/high finding in
    any list the engine reads (``review_evidence.findings``, ``review_evidence.reviewers[].findings``, and the
    confirmation pass's ``confirm[*].findings``), or an ``effective_blocking`` confirmation, is request_changes. It is
    approve only when at least one findings list is really present and none blocks; a child with neither an engine
    reading nor a findings list stays unresolved (None).
    """
    if not isinstance(child_result, dict):
        return None
    reviewer = child_result.get("reviewer")
    word = normalize_verdict(reviewer.get("verdict")) if isinstance(reviewer, dict) else ""
    if word != "comment" or not named_model(reviewer.get("model")):
        return None
    if _recorded_failure(child_result):
        return None
    engine = normalize_verdict(child_result.get("review_verdict"))
    if engine in ("approve", "request_changes"):
        return engine
    sources = _finding_sources(child_result)
    evidence = child_result.get("review_evidence")
    for confirm in (evidence.get("confirm") if isinstance(evidence, dict) else None) or []:
        if isinstance(confirm, dict) and confirm.get("effective_blocking") is True:
            return "request_changes"
    for findings in sources:
        for finding in findings:
            if (
                isinstance(finding, dict)
                and (text_value(finding.get("severity")) or "").lower() in _BLOCKING_SEVERITIES
            ):
                return "request_changes"
    return "approve" if sources else None


FAILURE_AS_VERDICT_ENV = "HIVE_CP_REVIEW_FAILURE_AS_VERDICT"
#: failure codes that name a property of the DIFF or the sandbox, not of the reviewer: another route fails the same way
PERMANENT_CODES = frozenset({"diff_truncated"})
#: a review that ran and could not finish (a blocking aggregate verdict): the live class is ``blocked``
BLOCKED_CODES = frozenset({"review_blocked"})
CODE_ALIAS_MISMATCH = "route_alias_mismatch"
_ALIAS_RE = re.compile(r"reviewer provenance mismatch: requested ([^\s,;\"\\]+), response model ([^\s,;\"\\]+)", re.I)


def alias_mismatch(child_result) -> tuple[str, str] | None:
    """``(requested, served)`` when the review died on zoder's provenance check, else None.

    A local vLLM route serves several names for one model and always answers under the first; zoder asks for another
    and refuses the reply (exit 20, 2026-11-15, 45 ledger events in four days). The words are in the
    child's ``error`` / ``tail`` / evidence text, never in a structured field.
    """
    if not isinstance(child_result, dict):
        return None
    blocks = [child_result]
    evidence = child_result.get("review_evidence")
    if isinstance(evidence, dict):
        blocks.append(evidence)
        blocks.extend(x for x in evidence.get("reviewers") or [] if isinstance(x, dict))
    for block in blocks:
        for key in ("error", "tail", "summary", "message", "failure"):
            value = block.get(key)
            if isinstance(value, dict):
                value = json.dumps(value, default=str)
            if isinstance(value, str):
                found = _ALIAS_RE.search(value)
                if found:
                    # a name may carry dots (qwen2.5-coder); the sentence's own full stop is not part of it
                    return found.group(1).rstrip("."), found.group(2).rstrip(".")
    return None


def review_failure(child_result) -> dict | None:
    """``{class, code, message}`` when the child records that NO reviewer produced a verdict, else None.

    The live shape is ``result.review_evidence.failure = {class, code, detail}`` (a dict) with ``ok_models`` 0, next to
    a worker-written ``review_verdict: request_changes`` (``reviewers_unavailable`` / transient,
    ``diff_truncated`` / permanent, ``review_blocked`` / blocked). A review in which at least one model answered is a
    review whatever else failed. An alias mismatch (:func:`alias_mismatch`) is its own code.
    """
    if not isinstance(child_result, dict):
        return None
    evidence = child_result.get("review_evidence")
    evidence = evidence if isinstance(evidence, dict) else {}
    ok_models = evidence.get("ok_models")
    if isinstance(ok_models, int) and not isinstance(ok_models, bool) and ok_models > 0:
        return None
    failure = evidence.get("failure")
    code = cls = message = None
    if isinstance(failure, dict):
        code, cls = text_value(failure.get("code")), text_value(failure.get("class"))
        detail = failure.get("detail")
        message = text_value(detail.get("message")) if isinstance(detail, dict) else text_value(detail)
    elif text_value(failure):
        code = text_value(failure)
    mismatch = alias_mismatch(child_result)
    if mismatch is not None:
        return {
            "class": "route",
            "code": CODE_ALIAS_MISMATCH,
            "message": f"requested {mismatch[0]}, served {mismatch[1]}",
        }
    if not code and not cls:
        return None
    if not cls:
        cls = "permanent" if code in PERMANENT_CODES else "blocked" if code in BLOCKED_CODES else "transient"
    return {"class": cls, "code": code or cls, "message": message or ""}


def failure_as_verdict(env=None) -> bool:
    """The kill switch: ``HIVE_CP_REVIEW_FAILURE_AS_VERDICT=on`` restores the old reading (a failed review is a word)."""
    raw = str((env if env is not None else os.environ).get(FAILURE_AS_VERDICT_ENV, "off")).strip().lower()
    return raw in ("1", "on", "true", "yes")


def _recorded_failure(child_result: dict) -> bool:
    """Whether the child (or its evidence block) records a failure kind: it did not produce a review."""
    blocks = [child_result]
    evidence = child_result.get("review_evidence")
    if isinstance(evidence, dict):
        blocks.append(evidence)
    if any(text_value(block.get(key)) for block in blocks for key in ("failure", "failure_reason")):
        return True
    return review_failure(child_result) is not None


def cp_child_verdict(child_result, env=None) -> dict | None:
    """:func:`child_verdict` as the control plane reads it: a ``comment`` is resolved while the switch is on.

    The bus reconcile gate and the doctor keep :func:`child_verdict` (a comment is no approval there); only the
    control plane's lifecycle/merge reading goes through this, and only with ``HIVE_CP_COMMENT_AS_APPROVE`` on.

    A child whose evidence records that no reviewer answered is not a verdict (W2 drain, 2026-11-15): a transient
    failure (``reviewers_unavailable``, an alias mismatch) reads as NO review, so the row keeps waiting for the
    reviewer loop instead of starting a fix round for a review nobody gave. A review in which a model answered
    (``ok_models`` > 0, e.g. ``review_blocked`` over a real ``request_changes``) is a verdict as before.
    ``HIVE_CP_REVIEW_FAILURE_AS_VERDICT=on`` restores the old reading.
    """
    verdict = child_verdict(child_result)
    if verdict and not failure_as_verdict(env) and review_failure(child_result) is not None:
        return None
    if not verdict or not comment_as_approve_enabled(env):
        return verdict
    resolved = resolve_comment(child_result)
    if resolved is None or normalize_verdict(verdict.get("verdict")) != "comment":
        return verdict
    return {**verdict, "verdict": resolved, "raw_verdict": "comment"}


def reviewed_head_of_artifact_child(child_result: dict) -> str | None:
    """The head a read-only review actually reviewed, when the child's only commit is its own verdict artifact.

    A read-only review commits just ``review-verdict-<id>.json`` onto its OWN ``review/<branch>`` ref; that commit is
    not the code it reviewed -- the reviewed code is the commit the review branch was based on (``base_sha``).
    Control-plane only (2026-11-06): the bus's reconcile gate keeps its stricter rules (an artifact pushed to the
    author branch, or with no recorded ref, still asks a person), so this is NOT folded into :func:`child_verdict`.
    Returns None unless the ref is a ``review/`` ref AND every changed file is a verdict artifact AND base_sha exists.
    """
    if not isinstance(child_result, dict):
        return None
    ref = text_value(child_result.get("remote_ref")) or text_value(child_result.get("branch")) or ""
    if not (ref.startswith("review/") or ref.startswith("refs/heads/review/")):
        return None
    reviewed = text_value(child_result.get("base_sha"))
    files = child_result.get("files_changed")
    if reviewed and isinstance(files, list) and files and all(_is_verdict_artifact(f) for f in files):
        return reviewed
    return None


_VERDICT_ARTIFACT_RE = re.compile(r"^(?:review[-_]verdict)[-_][\w.\-]*\.json$", re.IGNORECASE)


def _is_verdict_artifact(path) -> bool:
    """Whether ``path`` is a review job's own verdict file (``review-verdict-<id>.json`` / ``REVIEW_VERDICT_<x>.json``)."""
    return bool(isinstance(path, str) and _VERDICT_ARTIFACT_RE.match(path.rsplit("/", 1)[-1]))


_PLACEHOLDER_MODELS = frozenset({"", "auto", "unknown", "reviewer", "none", "null"})


def named_model(value) -> str:
    """A reviewer model name, or "" when the value is blank or a placeholder.

    Mirrors ``hive.review_record._named`` (kept local so this module stays
    dependency-free): bare/placeholder names never identify a reviewer.
    """
    text = text_value(value)
    if not text or text.lower() in _PLACEHOLDER_MODELS or text.startswith("("):
        return ""
    return text


def normalize_verdict(value) -> str:
    """Lower-case verdict with ``-`` read as ``_`` (``request-changes`` == ``request_changes``)."""
    return (text_value(value) or "").lower().replace("-", "_")


def short_sha(sha) -> str:
    return (text_value(sha) or "")[:SHORT_SHA]


def same_sha(left, right) -> bool:
    """True when two shas name the same commit (an abbreviation of 7+ chars counts)."""
    a, b = (text_value(left) or "").lower(), (text_value(right) or "").lower()
    if not a or not b:
        return False
    if a == b:
        return True
    shorter = min(len(a), len(b))
    return shorter >= _MIN_PREFIX and a[:shorter] == b[:shorter]


def delivered_head(job: dict, result: dict) -> str | None:
    """The head the row delivered: ``result.head_sha``, else the row's own."""
    res_head = text_value(result.get("head_sha")) if isinstance(result, dict) else None
    job_head = text_value(job.get("head_sha")) if isinstance(job, dict) else None
    return res_head or job_head


def evidence_covers_head(job: dict, result: dict, *, delivered: str | None = None) -> bool:
    """Whether the stored review evidence names the head the row is judged at.

    ``delivered`` is the judged head (``hive.cp.heads``: the facts' delivered
    head, the branch tip when the branch moved); without it the row's own
    ``result.head_sha`` is the judged head.  ``review_evidence.head_matches is
    True`` is the bus's own reconcile proof; a reviewed head equal to the judged
    head is the same statement from the worker side.  False means the row may be
    re-reviewed (INBOX 40).
    """
    if not isinstance(result, dict):
        return False
    delivered = delivered or delivered_head(job, result)
    heads = reviewed_heads(result)
    if delivered and heads:
        # the concrete heads win: ``head_matches`` was computed when the review
        # landed, and a later delivery makes it an old row's claim
        return any(same_sha(head, delivered) for head in heads)
    if not delivered:
        evidence = result.get("review_evidence")
        return isinstance(evidence, dict) and evidence.get("head_matches") is True
    return False


def rereview_key(job_id: str, head: str) -> str:
    """The (row, head) review idempotency key both dispatch paths share.

    The doctor's needs-review sweep builds the same string for a re-review
    (``_submit_review_followup``), so the bus and the doctor cannot create two
    review children for one delivered head.
    """
    return f"needs-review-followup:{job_id}:{str(head or '')[:12] or 'nohead'}"


def reviewed_heads(result: dict) -> list[str]:
    """Every commit the row's review evidence says was reviewed (may be empty).

    Fields read: ``review_evidence.reviewed_head`` / ``head_sha`` / ``head`` (the bus's
    reconcile record and a worker verdict), ``review_evidence.verdict.head`` /
    ``head_sha`` (the normalised child verdict), and ``reviewer.head`` /
    ``head_sha`` / ``reviewed_head``. ``delivered_head`` and ``approved_unmerged_tip``
    are not read: the first is the row's own head and the second is a tip the review
    job pushed, neither is "the commit that was reviewed".

    Never raises: a non-dict root carries no reviewed heads.
    """
    if not isinstance(result, dict):
        return []
    heads: list[str] = []

    def add(value) -> None:
        text = text_value(value)
        if text and text not in heads:
            heads.append(text)

    evidence = result.get("review_evidence")
    if isinstance(evidence, dict):
        for key in ("reviewed_head", "head_sha", "head"):
            add(evidence.get(key))
        verdict = evidence.get("verdict")
        if isinstance(verdict, dict):
            add(verdict.get("head"))
            add(verdict.get("head_sha"))
    reviewer = result.get("reviewer")
    if isinstance(reviewer, dict):
        for key in ("head", "head_sha", "reviewed_head"):
            add(reviewer.get(key))
    return heads


def row_verdict(result: dict) -> str:
    """The reviewer's verdict on the row, normalised ('' when none is recorded).

    Never raises: a non-dict root records no verdict. An ``approve`` surfaces
    only from a slot that also names the approving model (FB40): a bare
    verdict string or a model-less reviewer entry is not approval.
    """
    if not isinstance(result, dict):
        return ""
    reviewer = result.get("reviewer")
    if isinstance(reviewer, dict):
        text = normalize_verdict(reviewer.get("verdict"))
        if text and (text != "approve" or named_model(reviewer.get("model"))):
            return text
    evidence = result.get("review_evidence")
    if isinstance(evidence, dict):
        verdict = evidence.get("verdict")
        if isinstance(verdict, dict):
            text = normalize_verdict(verdict.get("verdict"))
            if text and (text != "approve" or named_model(verdict.get("model"))):
                return text
        else:
            text = normalize_verdict(verdict)
            if text and text != "approve":
                return text
        for entry in (evidence.get("first"), *(evidence.get("reviewers") or [])):
            if not isinstance(entry, dict):
                continue
            text = normalize_verdict(entry.get("verdict"))
            if text and (text != "approve" or named_model(entry.get("model"))):
                return text
    return ""


def evidence_summary(job: dict, result: dict) -> str:
    """One short line of what the row actually carries, ``"none"`` only when nothing.

    ``<failure_reason>, review=<verdict>@<reviewed sha7 or ?> head=<delivered sha7>,
    final_round=reviewer_unavailable``. The review part is printed whenever the row
    has review evidence of any kind, so a line that says ``evidence=none`` is true.

    Never raises: non-dict inputs summarise as ``"none"``.
    """
    if not isinstance(job, dict):
        job = {}
    if not isinstance(result, dict):
        result = {}
    parts: list[str] = []
    reason = text_value(job.get("failure_reason")) or text_value(result.get("failure_reason"))
    if reason:
        parts.append(reason)
    verdict = row_verdict(result)
    heads = reviewed_heads(result)
    evidence = result.get("review_evidence")
    if verdict or heads or evidence:
        review = f"review={verdict or 'unknown'}@{short_sha(heads[0]) if heads else '?'}"
        delivered = delivered_head(job, result)
        if delivered:
            review += f" head={short_sha(delivered)}"
        parts.append(review)
        loop = result.get("loop_result")
        teardown = loop.get("teardown") if isinstance(loop, dict) else None
        final = normalize_verdict(teardown.get("final_verdict")) if isinstance(teardown, dict) else ""
        if final == "reviewer_unavailable":
            parts.append("final_round=reviewer_unavailable")
    return ", ".join(parts) or "none"
