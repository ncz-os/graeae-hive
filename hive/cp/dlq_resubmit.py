"""The sanitized resubmit of an ``invalid_head_branch`` dead letter (retirement row 31, 2026-11-11).

The doctor's decline table (:mod:`hive.workers.doctor_decline_paths`) answers an
``invalid_head_branch`` decline with ONE resubmit: the same work on a head branch
git accepts (``sanitize_head_branch``), every stale identity / verdict field of
the dead row absent from the fresh JobCreate (``resubmit_fields_for``). The
control plane's dead-letter rule (``disposition.dead_letter_decision`` and the
``dlq_sweep`` classifier) read the same decline as "permanently unschedulable"
and REMOVED the row, so the work it carried was never retried.

This module is the loop decision and its handler:

* :func:`decision` is pure. For a dead-letter row whose decline reason the
  doctor's table resubmits, it answers ``resubmit_sanitized_dead_letter`` while
  no sanitized child exists, ``remove_dead_letter`` once the sanitized child has
  itself declined (the doctor's "once, then it is the operator's"), and a
  ``wait`` while that child is still queued or running. The children are the
  bus rows whose ``parent_job_id`` is this row and whose idempotency key is
  :func:`resubmit_key`; ``None`` (unknown) still answers the resubmit, and the
  handler is what enforces "once" from the live listing.
* :func:`resubmit_sanitized_dead_letter` re-reads the bus row, re-decides on it,
  lists the children (``GET /v1/jobs?parent_job_id=``) and refuses
  ``already_resubmitted`` when a sanitized child exists -- whatever its state --
  so a second tick can never mint a second generation. The fresh job carries the
  work fields only (:data:`WORK_FIELDS`), the sanitizer's corrections over them,
  the original as ``parent_job_id`` and the resubmit key, so the lineage is on the
  bus and the bus coalesces a duplicate submission.

Lane B is refused at the decision and again at the handler (``disposition._lane_b_row``,
``bus_client.exclusion_reason``), an owner-protected row is never decided
(``disposition.dlq_protected``), and the action is executable, not permitted:
registered for the ``disposition`` and ``dlq_sweep`` loops, inert until
``resubmit_sanitized_dead_letter`` is on ``HIVE_CP_LIVE_ACTIONS_DISPOSITION`` or
``HIVE_CP_LIVE_ACTIONS_DLQ_SWEEP``.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from typing import Any

from hive.cp import bus_client, live_registry
from hive.workers import doctor_decline_paths as decline_paths

ACT_RESUBMIT_SANITIZED = "resubmit_sanitized_dead_letter"
RULE_SANITIZED_RESUBMIT = "dead_letter_sanitized_resubmit"
KEY_PREFIX = "cp-dlq-resubmit:"
#: a sanitized child in one of these declined (or failed) again: the original is removed, as the doctor did
DECLINED_STATUSES = frozenset({"dead-letter", "failed", "failed_completion"})
#: the fields of the dead row that describe the WORK (the doctor's copy kept the scalar ones; the
#: eligibility lists are kept here too, because a resubmit that loses its eligible kinds is a different job)
WORK_FIELDS = (
    "kind",
    "description",
    "priority",
    "project",
    "repo",
    "head_branch",
    "base_branch",
    "branch_created_from",
    "eligible_kinds",
    "eligible_hosts",
    "max_retries",
    "max_cost_tier",
    "required_capabilities",
    "preferred_models",
)
#: how the reason is found on a lifecycle-shaped row (its texts are joined into ``failure_text``)
_REASON_RE = re.compile(r"\binvalid_head_branch(?::\S+)?")
_TEXT_KEYS = ("failure_text", "last_decline_reason", "worker_error", "error", "failure_reason", "note")


def resubmit_key(job_id: str) -> str:
    """The bus idempotency key of the one sanitized resubmit of ``job_id``."""
    return f"{KEY_PREFIX}{job_id}"


def _job_id(row: Mapping[str, Any]) -> str:
    return str(row.get("id") or row.get("job_id") or "").strip()


def decline_reason(row: Mapping[str, Any]) -> str:
    """The decline reason on record: the doctor's reader first, else the token in a lifecycle row's texts."""
    reason = decline_paths._reason(dict(row))
    if reason:
        return reason
    for key in _TEXT_KEYS:
        match = _REASON_RE.search(str(row.get(key) or ""))
        if match:
            return match.group(0)
    return ""


def sanitized_decision(row: Mapping[str, Any]) -> decline_paths.DeclineDecision | None:
    """The doctor's resubmit decision for this row's decline, or None when the table does not resubmit it."""
    reason = decline_reason(row)
    if not reason.startswith(decline_paths.INVALID_HEAD_BRANCH_PREFIX):
        return None
    verdict = decline_paths.classify_decline_reason(reason, dict(row))
    return verdict if verdict.action == "resubmit" else None


def sanitized_fields(row: Mapping[str, Any], verdict: decline_paths.DeclineDecision) -> tuple[dict, list[str]]:
    """``(corrected fields, dropped keys)`` from the doctor's ``resubmit_fields_for``."""
    fields = decline_paths.resubmit_fields_for(dict(row), verdict)
    return {k: v for k, v in fields.items() if v is not None}, sorted(k for k, v in fields.items() if v is None)


def sanitized_children(children: Sequence[Mapping[str, Any]] | None, job_id: str) -> list[Mapping[str, Any]]:
    """The sanitized resubmits of ``job_id`` in a children listing (by parent AND the resubmit key)."""
    wanted = resubmit_key(job_id)
    return [
        child
        for child in children or ()
        if isinstance(child, Mapping)
        and str(child.get("parent_job_id") or "") == job_id
        and str(child.get("idempotency_key") or "") == wanted
    ]


def decision(row: Mapping[str, Any], children: Sequence[Mapping[str, Any]] | None = None) -> dict[str, Any] | None:
    """``{"action", "rule", "reason", "evidence"}`` for an ``invalid_head_branch`` dead letter, or None."""
    from hive.cp import disposition  # local: disposition imports this module's decision

    if str(row.get("status") or "") != "dead-letter":
        return None
    if disposition._lane_b_row(row) or disposition.dlq_protected(row):
        return None
    verdict = sanitized_decision(row)
    if verdict is None:
        return None
    job_id = _job_id(row)
    corrected, drops = sanitized_fields(row, verdict)
    evidence: dict[str, Any] = {
        "decline_reason": decline_reason(row)[:200],
        "sanitized": corrected,
        "dropped": drops,
        "resubmit_key": resubmit_key(job_id),
    }
    existing = sanitized_children(children, job_id)
    if not existing:
        return {
            "action": ACT_RESUBMIT_SANITIZED,
            "rule": RULE_SANITIZED_RESUBMIT,
            "reason": f"invalid_head_branch -> sanitized {corrected.get('head_branch')!r}; resubmit once",
            "evidence": evidence,
        }
    child = existing[-1]
    child_id, status = _job_id(child), str(child.get("status") or "")
    evidence = {**evidence, "resubmitted_as": child_id, "resubmitted_status": status}
    if status in DECLINED_STATUSES:
        return {
            "action": disposition.ACT_REMOVE_DEAD_LETTER,
            "rule": RULE_SANITIZED_RESUBMIT,
            "reason": f"unschedulable:invalid_head_branch; the sanitized resubmit {child_id} declined again ({status})",
            "evidence": evidence,
        }
    return {
        "action": disposition.Action.WAIT.value,
        "rule": f"{RULE_SANITIZED_RESUBMIT}:resubmitted",
        "reason": f"the sanitized resubmit {child_id} is {status or 'open'}; this row is its evidence",
        "evidence": evidence,
    }


def resubmit_body(original: Mapping[str, Any], corrected: Mapping[str, Any], drops: Sequence[str]) -> dict[str, Any]:
    """The fresh JobCreate: the work fields, the corrections over them, a dropped key absent (never null)."""
    body: dict[str, Any] = {}
    for key in WORK_FIELDS:
        if key in drops and key not in corrected:
            continue
        value = original.get(key)
        if value is None or value == "" or value == []:
            continue
        body[key] = value
    body.update(corrected)
    job_id = _job_id(original)
    body["parent_job_id"] = job_id
    body["idempotency_key"] = resubmit_key(job_id)
    return body


def _lookup(client: Any):
    def read(job_id: str) -> Mapping[str, Any] | None:
        reader = getattr(client, "list_jobs", None)
        if not callable(reader):
            return None
        payload = reader(f"/v1/jobs/{job_id}")
        if not isinstance(payload, Mapping):
            return None
        job = payload.get("job") if isinstance(payload.get("job"), Mapping) else payload
        return job if str(job.get("id") or "") == str(job_id) else None

    return read


def _children(client: Any, job_id: str) -> list[Mapping[str, Any]] | None:
    reader = getattr(client, "list_jobs", None)
    if not callable(reader):
        return None
    try:
        payload = reader(f"/v1/jobs?parent_job_id={job_id}&limit=200")
    except Exception:  # noqa: BLE001 - an unread listing is unknown, and unknown refuses
        return None
    jobs = payload.get("jobs") if isinstance(payload, Mapping) else payload
    if not isinstance(jobs, (list, tuple)):
        return None
    return [job for job in jobs if isinstance(job, Mapping)]


def resubmit_sanitized_dead_letter(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Mapping[str, Any]:
    """Submit the one sanitized resubmit of an ``invalid_head_branch`` dead letter, or refuse."""
    from hive.cp import disposition

    row = row or {}
    job_id = str(entry.get("job_id") or row.get("job_id") or "").strip()
    if not job_id:
        raise live_registry.Refused("no_job_id")
    # the tick's lifecycle row when it has one (a dead letter outside the tick window has none: the bus row
    # below is then the only status read); lane B is refused on whichever shape names the repo
    if row.get("status") and str(row.get("status")) != "dead-letter":
        raise live_registry.Refused("not_dead_letter")
    if disposition._lane_b_row(row):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    current = live_registry.bus_row_for(entry, row, _lookup(client))
    if str(current.get("status") or "") != "dead-letter":
        raise live_registry.Refused("not_dead_letter")
    if disposition._lane_b_row(current) or bus_client.exclusion_reason(current):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    if disposition.dlq_protected(current):
        raise live_registry.Refused("owner_protected")
    verdict = sanitized_decision(current)
    if verdict is None:
        raise live_registry.Refused("not_an_invalid_head_branch_decline")
    children = _children(client, job_id)
    if children is None:
        raise live_registry.Refused("no_children_listing")
    if sanitized_children(children, job_id):
        raise live_registry.Refused("already_resubmitted")
    corrected, drops = sanitized_fields(current, verdict)
    body = resubmit_body(current, corrected, drops)
    body["submitter_urn"] = str(getattr(client, "actor_urn", "") or bus_client.actor_urn())
    response = client.submit_job(body)
    return response if isinstance(response, Mapping) else {"result": response}


live_registry.register("disposition", ACT_RESUBMIT_SANITIZED, resubmit_sanitized_dead_letter)
live_registry.register("dlq_sweep", ACT_RESUBMIT_SANITIZED, resubmit_sanitized_dead_letter)
