#!/usr/bin/env python3
"""Undo one supersession close (``docs/control-plane/SUPERSEDE-AND-AGE-LIMITS-20261113.md``, "Undo").

A row the control plane closed as ``superseded:<kind>`` is ``cancelled`` with ``result.closure_evidence`` naming the
proof. This puts it back in the review chain: the row is reclassified to ``needs-review`` and the review children the
close cancelled (the list the close recorded in ``closure_evidence.review_children``) are re-queued.

What it restores and what it does not:

* restores: the row's status as ``needs-review`` (a ``done`` row comes back as ``needs-review``: the bus never
  reopens a row to ``done`` without a merge proof), and each recorded review child as ``queued`` (with a retry-budget
  override, as the cancel spent none of it by itself);
* marks the row undone: ``closure_evidence.undone_at`` / ``undone_by`` / ``undone_head``, which the pass and the bus
  both honour (the row is never auto-superseded again at that head; a new head clears it). The reopen is guarded
  with ``expected_status: cancelled``; only a row whose close this control plane recorded (``failure_reason:
  superseded`` and ``closure_evidence.by`` the close handler's) is planned, so a row cancelled later for another
  reason, or one whose evidence is merely stale, is refused;
* re-queues only the children that are cancelled NOW with a ``superseded:*`` failure_reason, and only once the bus
  confirmed the reopen (its ``ok`` list names the row);
* does NOT restore: ``closure_evidence`` and ``failure_reason`` (they stay on the row as the audit record), dependents the close re-pointed or released (they keep the edge the close gave them),
  dependents a PRE-fix close cascaded to ``dependency_failed`` (re-queue those by hand), and any refresh a
  later tick submitted.

Dry-run by default: it prints the plan and writes nothing. ``--apply`` performs it. Configuration is env-only, like
the runner's: ``HIVE_URL`` (bus base URL) and ``HIVE_CP_ACTOR_URN`` (the actor the admin calls are made as).

    scripts/supersede_undo.py 01a1c820-...            # the plan
    scripts/supersede_undo.py 01a1c820-... --apply    # do it
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from collections.abc import Mapping
from typing import Any

SUPERSEDED_PREFIX = "superseded:"
#: the ``closure_evidence.by`` the control plane's close handler writes: the only close this script may undo
CLOSE_BY = "closure_sweep/close_superseded_by_proof"
REQUEUE_REASON = "supersede undo: the close that cancelled this review child was reverted"


def _job(payload: Any) -> dict[str, Any]:
    """The job row of a ``GET /v1/jobs/<id>`` answer (the row itself or ``{"job": row}``)."""
    job = payload.get("job") if isinstance(payload, Mapping) and isinstance(payload.get("job"), Mapping) else payload
    return dict(job) if isinstance(job, Mapping) else {}


def _result(job: Mapping[str, Any]) -> dict[str, Any]:
    result = job.get("result")
    if isinstance(result, str):
        try:
            result = json.loads(result)
        except ValueError:
            result = {}
    return dict(result) if isinstance(result, Mapping) else {}


def plan(job: Mapping[str, Any]) -> dict[str, Any]:
    """What undoing ``job`` does. Exits (``SystemExit``) for a row a supersession did not close."""
    result = _result(job)
    evidence = result.get("closure_evidence")
    if str(job.get("status") or "") != "cancelled":
        raise SystemExit(f"refused: the row is {job.get('status')!r}, not cancelled")
    if not isinstance(evidence, Mapping) or not str(evidence.get("reason") or "").startswith(SUPERSEDED_PREFIX):
        raise SystemExit("refused: the row was not closed by a supersession (no closure_evidence.reason superseded:*)")
    if str(result.get("failure_reason") or "") != "superseded" or str(evidence.get("by") or "") != CLOSE_BY:
        raise SystemExit("refused: the row's cancel is not the control plane's supersession close (stale evidence?)")
    if evidence.get("undone_at"):
        raise SystemExit("refused: the close was already undone")
    children = [
        {"job_id": str(c["job_id"]), "was_status": str(c.get("status") or "")}
        for c in evidence.get("review_children") or ()
        if isinstance(c, Mapping) and c.get("job_id")
    ]
    return {
        "reopen": {
            "job_id": str(job.get("id") or job.get("job_id") or ""),
            "to": "needs-review",
            "was_status": str(evidence.get("was_status") or ""),
        },
        "requeue": children,
        "kind": str(evidence["reason"]),
        "evidence": dict(evidence),
    }


def run(client: Any, job_id: str, *, apply: bool = False) -> dict[str, Any]:
    """Plan the undo of ``job_id`` and, only with ``apply``, carry it out. Returns the plan and what ran."""
    steps = plan(_job(client.list_jobs(f"/v1/jobs/{job_id}")))
    evidence = steps.pop("evidence")
    out: dict[str, Any] = {**steps, "applied": bool(apply), "responses": [], "skipped_children": []}
    if not apply:
        return out
    marker = {
        **evidence,
        "undone_at": time.time(),
        "undone_by": str(getattr(client, "actor_urn", "") or "operator"),
        "undone_head": str(evidence.get("head_sha") or ""),
    }
    reopened = client.reclassify_raw(
        {
            "job_ids": [steps["reopen"]["job_id"]],
            "status": "needs-review",
            "reason": f"supersede undo of {steps['kind']}",
            "expected_status": "cancelled",
            "fields": {"closure_evidence": marker},
        }
    )
    out["responses"].append(reopened)
    if steps["reopen"]["job_id"] not in {str(j) for j in (reopened or {}).get("ok") or ()}:
        # the bus did not move the row (it moved since, or the guard failed): nothing else is touched
        out["stopped"] = "reopen_not_confirmed"
        return out
    for child in steps["requeue"]:
        # only a child this close cancelled: cancelled NOW and carrying a ``superseded:*`` failure_reason (one whose
        # cancel never landed is still running; one cancelled for another reason is not ours to bring back)
        kid = _job(client.list_jobs(f"/v1/jobs/{child['job_id']}"))
        now_status = str(kid.get("status") or "")
        reason = str(_result(kid).get("failure_reason") or "")
        if now_status != "cancelled" or not reason.startswith(SUPERSEDED_PREFIX):
            out["skipped_children"].append({"job_id": child["job_id"], "status": now_status, "failure_reason": reason})
            continue
        out["responses"].append(
            client.reclassify_raw(
                {
                    "job_ids": [child["job_id"]],
                    "status": "queued",
                    "reason": REQUEUE_REASON,
                    "override_max_retries": True,
                    "override_reason": REQUEUE_REASON,
                }
            )
        )
    return out


def _client() -> Any:
    from hive.cp import bus_client

    url = os.environ.get("HIVE_URL", "").strip()
    actor = os.environ.get(bus_client.ACTOR_URN_ENV, "").strip()
    if not url or not actor:
        raise SystemExit(f"set HIVE_URL and {bus_client.ACTOR_URN_ENV}")

    class Http(bus_client.HttpBusClient):
        def reclassify_raw(self, body: Mapping[str, Any]) -> Mapping[str, Any]:
            return self._post(bus_client.RECLASSIFY_PATH, body)

    return Http(url, actor)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("job_id")
    parser.add_argument("--apply", action="store_true", help="perform the undo (default: print the plan only)")
    args = parser.parse_args(argv)
    out = run(_client(), args.job_id, apply=args.apply)
    print(json.dumps(out, indent=2, sort_keys=True, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
