"""The delivery gate: the typed records are enforced at the bus door (2026-11-25).

Three checks, each a pure function the router calls with facts it already has:

* :func:`submit_check`     a job's ``base_branch`` must be a real branch of the
                           repo and not a default/deploy line (unless the kind
                           is explicitly allowed); a code review names its parent.
* :func:`settle_delivery`  a work job cannot become ``done`` without a valid
                           ``result.delivery_record``.
* :func:`settle_review`    a code review cannot become ``done`` without naming
                           the commit it reviewed (``verdict_head``).

``HIVE_DELIVERY_GATE`` picks the mode:

  ``off``      nothing is checked or written.
  ``warn``     (default) every check runs and its outcome is LOGGED
               (``delivery_gate warn ...``). Nothing is refused, and neither the
               stored result nor any response is changed: warn is
               behaviour-neutral.
  ``enforce``  a failed check is refused, and the typed records are written
               onto the row: a result from a worker that predates the contract
               is normalized (the bus derives the record from the fields that
               worker already sends).

``HIVE_PROTECTED_BASE_ALLOW`` lists the kinds that may be based on a default
or deploy line: ``kind-prefix[@repo]``, comma separated (default: none).

The shapes and reason codes are ``hive.delivery_record``'s.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any

from hive import delivery_record as dr

log = logging.getLogger("hive.bus.delivery_gate")

MODE_ENV = "HIVE_DELIVERY_GATE"
ALLOW_ENV = "HIVE_PROTECTED_BASE_ALLOW"
OFF, WARN, ENFORCE = "off", "warn", "enforce"
CHECK_KEY = "delivery_record_check"

#: Statuses a finished work attempt is reported with.
DELIVERY_STATUSES = frozenset({"done", "needs-review"})


def mode(env: Mapping[str, str] | None = None) -> str:
    raw = str((os.environ if env is None else env).get(MODE_ENV, WARN)).strip().lower()
    if raw in ("0", "false", "no", OFF):
        return OFF
    return ENFORCE if raw in ("enforce", "strict", "on", "1", "true", "yes") else WARN


def allow(env: Mapping[str, str] | None = None) -> tuple[tuple[str, str], ...]:
    return dr.parse_allow((os.environ if env is None else env).get(ALLOW_ENV, ""))


def _family_of() -> Callable[[str], str] | None:
    try:
        from hive import review_queue

        return review_queue.family_of
    except Exception:  # noqa: BLE001 -- no family table: the record says so itself
        return None


async def probe_base(repo: Any, base_branch: str) -> str | None:
    """The origin's answer for a base the admission step did not probe, or ``None``.

    Runs ``branch_admission.probe_repo_branch`` (argv-only git, cached per
    ref, its own ``PROBE_TIMEOUT``) in a worker thread, with a hard ceiling on
    top: a probe that does not come back is ``probe_unavailable``, never a
    stalled submit. ``None`` when the repo has no trusted remote.
    """
    from hive.bus.domain import branch_admission as ba

    url = ba.resolve_remote_url(repo) if repo else None
    if not url:
        return None
    try:
        return await asyncio.wait_for(
            asyncio.to_thread(ba.probe_repo_branch, repo, url, base_branch),
            timeout=ba.PROBE_TIMEOUT + 2 * max(0.0, ba.PROBE_TIMEOUT) + 1.0,
        )
    except (TimeoutError, OSError):
        return "probe_unavailable"
    except Exception:  # noqa: BLE001 -- a probe fault is never a 500
        # Not "origin is busy": something is wrong with the probe itself. The caller
        # refuses the submit as unverified (422); it does not ask for a retry.
        log.exception("delivery_gate: base probe failed for repo=%s", dr.safe_text(repo, 120))
        return "probe_error"


@dataclass
class SubmitOutcome:
    refusal: tuple[int, str] | None = None
    #: warn mode: what enforce would refuse. For the log only, never the response.
    notes: list[str] = field(default_factory=list)


def submit_check(
    *,
    kind: Any,
    repo: Any,
    head_branch: Any,
    base_branch: Any,
    base_state: str | None,
    parent_job_id: Any,
    delivers: bool,
    env: Mapping[str, str] | None = None,
) -> SubmitOutcome:
    """Refuse (enforce) or note for the log (warn) a submit the merge pass could never settle."""
    current = mode(env)
    out = SubmitOutcome()
    if current == OFF:
        return out
    problems = dr.submit_problems(
        kind=kind,
        repo=repo,
        head_branch=head_branch,
        base_branch=base_branch,
        base_state=base_state,
        delivers=delivers,
        is_review=str(kind or "").lower().startswith("review:"),
        parent_job_id=parent_job_id,
        allow=allow(env),
    )
    if not problems:
        return out
    if current == WARN:
        out.notes = [f"{code}: {dr.safe_text(detail, 400)}" for code, detail in problems]
        return out
    code, detail = problems[0]
    # Origin not answering is the one retryable refusal: nothing was queued.
    # (a probe that itself failed, ``probe_error``, is a plain 422: retrying would not help).
    retryable = code == dr.BASE_UNVERIFIED and base_state == "probe_unavailable"
    # The detail quotes submitter-supplied names: one bounded line, no control characters.
    out.refusal = (503 if retryable else 422, f"{code}: {dr.safe_text(detail, 400)}")
    return out


@dataclass
class Settled:
    status: str
    result: dict | None
    code: str | None = None
    refused: bool = False
    errors: list[str] = field(default_factory=list)
    #: warn mode: facts worth a log line that are not a refusal (an over-cap list).
    notes: list[str] = field(default_factory=list)


def _row_mismatch(record: dict, job: Mapping[str, Any]) -> list[str]:
    errors = []
    for key in ("repo", "head_branch", "base_branch"):
        asked = str(job.get(key) or "").strip()
        if asked and str(record.get(key) or "").strip() != asked:
            errors.append(f"{key}_mismatch")
    return errors


#: warn mode judges a legacy result on a bounded sample of its file list: enough to
#: say what enforce would do, without sorting a worker-sized list in the request.
WARN_FILES_SAMPLE = 50


def _author_mismatch(
    record: Mapping[str, Any], job: Mapping[str, Any], family_of: Callable[[str], str] | None
) -> list[str]:
    """Why the record's declared author cannot be trusted against the bus row (empty = it can).

    The merge gate bans the AUTHOR's family from approving. The record's
    ``claimed_model`` / ``author_family`` come from the worker, so they are
    checked against what the bus itself holds: the row's ``claimed_model`` and
    the bus's own family table (the same table the reviewer rules use).

    * ``author_family_mismatch``   the declared family is not the table's family
                                   for the declared model
    * ``claimed_model_mismatch``   the declared model is of another family than
                                   the model the row says ran the job
    * ``claimed_model_unverified`` the row names no model, or there is no family
                                   table: nothing to check the declaration against
    """
    declared = dr.named_model(record.get("claimed_model"))
    if not declared:
        return []  # already ``claimed_model`` in validate()
    row_model = dr.named_model(job.get("claimed_model"))
    if family_of is None or not row_model:
        return ["claimed_model_unverified"]
    try:
        declared_family, row_family = str(family_of(declared) or ""), str(family_of(row_model) or "")
    except Exception:  # noqa: BLE001 -- an unreadable table verifies nothing
        return ["claimed_model_unverified"]
    if not declared_family or not row_family:
        return ["claimed_model_unverified"]
    errors = []
    if str(record.get("author_family") or "") != declared_family:
        errors.append("author_family_mismatch")
    if declared_family != row_family:
        errors.append("claimed_model_mismatch")
    return errors


def stored_result(raw: Any) -> dict | None:
    """The result a row already holds, as an object, or ``None`` (absent, empty, not an object).

    The one place the gate decodes a stored result. The router calls it only for
    a result-less ``done`` of a kind that needs a record; nothing else pays for it.
    """
    if isinstance(raw, dict):
        return raw or None
    if not isinstance(raw, (str, bytes, bytearray)) or not raw:
        return None
    try:
        value = json.loads(raw)
    except (ValueError, RecursionError):
        return None
    return value if isinstance(value, dict) and value else None


def _no_result(status: str, result: Any, current: str, code: str, refused_status: str) -> Settled:
    """The outcome for a finished row whose result is absent or not an object.

    Only ``done`` is judged (a needs-review write with no result is an
    annotation). warn: the caller logs it and the value passes through
    untouched. enforce: the row is refused with ``code``, and its result
    becomes an object that says so.
    """
    if status != "done":
        return Settled(status, result)
    errors = ["no_result"]
    if current == WARN:
        return Settled(status, result, code, errors=errors)
    refused = {
        "failure_reason": code,
        CHECK_KEY: {"code": code, "errors": errors, "mode": current},
    }
    if refused_status == "failed":
        refused["error"] = "review finished with no result object"
    return Settled(refused_status, refused, code, refused=True, errors=errors)


def settle_delivery(
    *,
    status: str,
    job: Mapping[str, Any],
    result: dict | None,
    env: Mapping[str, str] | None = None,
    family_of: Callable[[str], str] | None = None,
    usage: Mapping[str, Any] | None = None,
) -> Settled:
    """Check (and, for an older worker, derive) the delivery record of a work job.

    ``job`` carries the row's ``repo``, ``head_branch``, ``base_branch`` and
    ``claimed_model``: what the bus was asked for is the authority, so a record
    naming another repo or branch is invalid. Only ``done`` is ever refused: it
    becomes ``needs-review`` with ``failure_reason`` set to the reason code.
    In warn mode the returned result IS the one passed in: only ``code`` and
    ``errors`` say what enforce would have done.
    """
    current = mode(env)
    if current == OFF or status not in DELIVERY_STATUSES:
        return Settled(status, result)
    if not isinstance(result, dict):
        # No result, or one that is not an object: there is no record in it. Checked
        # before anything reads a field, so this is a refusal and never an error.
        return _no_result(status, result, current, dr.RECORD_MISSING, "needs-review")
    record = result.get("delivery_record")
    has_work = bool(result.get("commits")) or dr.is_sha(result.get("head_sha"))
    if status != "done" and not isinstance(record, dict) and not has_work:
        # A needs-review write that carries no delivery evidence (an annotation, a
        # failed attempt): nothing to judge, and nothing recorded over an earlier check.
        return Settled(status, result)
    derived = None
    errors: list[str]
    code: str | None
    notes: list[str] = []
    table = family_of or _family_of()
    if isinstance(record, dict):
        errors = dr.validate(record) + _row_mismatch(record, job) + _author_mismatch(record, job, table)
        head = str(result.get("head_sha") or "").strip().lower()
        if head and record.get("delivered_head") != head:
            errors.append("delivered_head_mismatch")
        code = dr.RECORD_INVALID if errors else None
    else:
        legacy = result
        files = result.get("files_changed")
        if current == WARN and isinstance(files, list) and len(files) > WARN_FILES_SAMPLE:
            # The sample keeps the cost down; the RAW length is still judged, so an
            # over-cap list is logged now and not first met in enforce.
            if len(files) > dr.MAX_LISTED_FILES:
                notes.append(
                    f"files_changed over cap: {len(files)} entries, enforce reads the first {dr.MAX_LISTED_FILES}"
                )
            legacy = {**result, "files_changed": files[:WARN_FILES_SAMPLE]}
        derived, errors = dr.from_legacy({**dict(job), "result": legacy}, family_of=table)
        if derived is not None:
            errors = _author_mismatch(derived, job, table)
            if errors:
                derived = None
        code = None if derived is not None else (dr.RECORD_INVALID if has_work else dr.RECORD_MISSING)
    if current == WARN:
        # Behaviour-neutral: the caller logs the outcome; the result is not touched.
        return Settled(status, result, code, errors=errors, notes=notes)
    result = dict(result)
    if derived is not None:
        result["delivery_record"] = derived
    if isinstance(result.get("delivery_record"), dict):
        # Tokens and cost ride on the record (cost per approved, landed job); unknown stays null.
        # Token counts the REQUEST reports win; otherwise the record keeps its own,
        # and what it does not know is filled from the result. Unknown stays null.
        filled = dr.with_usage(result["delivery_record"], result)
        reported = dr.usage_fields(usage)
        for key in ("tokens_in", "tokens_out"):
            value = reported.get(key) if isinstance(reported, dict) else None
            if value is not None:
                filled[key] = value
        result["delivery_record"] = filled
    result[CHECK_KEY] = {"code": code, "errors": errors, "mode": current}
    if code and status == "done":
        result["failure_reason"] = code
        return Settled("needs-review", result, code, refused=True, errors=errors)
    return Settled(status, result, code, errors=errors)


def settle_review(
    *,
    status: str,
    job: Mapping[str, Any],
    result: dict | None,
    env: Mapping[str, str] | None = None,
    family_of: Callable[[str], str] | None = None,
) -> Settled:
    """A finished code review names the commit it judged, in ONE place.

    In enforce mode, whatever spelling the reviewer used, ``result.verdict_head``
    and ``result.review_record`` are written here, so no reader looks anywhere
    else, and a ``done`` review with no reviewed commit is refused: it becomes
    ``failed`` (``verdict_head_missing``) and is retried like any failed review.
    In warn mode the result is returned untouched.
    """
    current = mode(env)
    if current == OFF or status != "done":
        return Settled(status, result)
    if not (job.get("repo") and job.get("head_branch")):
        return Settled(status, result)  # not a code review: nothing delivered to compare with
    if not isinstance(result, dict):
        return _no_result(status, result, current, dr.VERDICT_HEAD_MISSING, "failed")
    record = result.get("review_record")
    if not isinstance(record, dict):
        record = dr.build_review(
            result=result, parent_job_id=job.get("parent_job_id"), family_of=family_of or _family_of()
        )
    head = dr.verdict_head({**result, "review_record": record})
    code = None if head else dr.VERDICT_HEAD_MISSING
    errors = [] if head else ["verdict_head"]
    if current == WARN:
        # Behaviour-neutral: the caller logs the outcome; the result is not touched.
        return Settled(status, result, code, errors=errors)
    result = dict(result)
    if head:
        result["verdict_head"] = head
        result["review_record"] = {**record, "verdict_head": head}
    result[CHECK_KEY] = {"code": code, "errors": errors, "mode": current}
    if code:
        result["failure_reason"] = code
        result.setdefault("error", "review result names no reviewed commit (verdict_head)")
        return Settled("failed", result, code, refused=True, errors=errors)
    return Settled(status, result, code, errors=errors)
