"""Operator answers to control-plane questions (HCP-14, 2026-11-07).

``POST /v1/cp/questions/{id}/answer`` records a person's answer to one open
question (``{id}`` is the question's decision id, as ``GET /v1/cp/questions``
and ``GET /v1/cp/console/questions`` list it). The answer is a decision row
under the question's own loop, so it supersedes the question exactly as the
decision logic's own decisions do (rule ``decision_logic:operator_answer``:
the logic's intake then treats the ``(loop, job)`` as decided and drops the
loop's re-ask for its standing window). The lifecycle row's ``human`` and
``question_id`` are cleared: the row is released.

An answer may also name a decision the control plane can carry out:

* ``abandon`` -- the job is cancelled with the answer as evidence (the
  disposition loop's ``close_with_evidence``, ``decided_abandon``; the branch
  and its commits are kept);
* ``retry`` -- the job is requeued away from the host that failed it
  (``requeue_elsewhere``), only when its bus status is ``failed`` or
  ``needs-review``.

:func:`disposition_entries` turns such answers into disposition-loop entries
on the next runner tick; the executor's gates (allow-list, lane B, cooldowns,
budget, dry_run) apply unchanged. Any other decision (``keep``, ``note``,
``merge_ready_hint``) only records the answer. Lane B questions are refused.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from typing import Any

from hive.cp.loops import _insert_decision

ANSWER_RULE = "decision_logic:operator_answer"
QUESTION_ACTIONS = ("ask_human", "decision_pending")
DECISIONS = frozenset({"retry", "abandon", "keep", "note", "merge_ready_hint"})
BUS_ACTIONS = {"abandon": "close_with_evidence", "retry": "requeue_elsewhere"}
#: the escalation ladder's digest question has the id ``digest:<owner>:<n>`` (hive/cp/escalation.py)
DIGEST_PREFIX = "digest:"
DIGEST_DECISIONS = frozenset({"keep", "note"})
ENTRY_RULE_PREFIX = "operator_answer:"
REQUEUEABLE_STATUSES = frozenset({"failed", "needs-review"})
LANE_B_REPOS = frozenset({"riskyeats", "etlantis", "calliope"})
#: how long after it was given an answer's action is still carried out
ACTION_WINDOW_S = 86400.0


class AnswerError(Exception):
    def __init__(self, status: int, detail: str):
        super().__init__(detail)
        self.status = status
        self.detail = detail


def _loads(raw: Any) -> dict[str, Any]:
    try:
        value = json.loads(raw or "{}")
    except (TypeError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}


async def _fetch(conn, sql: str, params: Iterable[Any] = ()) -> list[tuple]:
    cursor = await conn.execute(sql, tuple(params))
    rows = cursor.fetchall()
    if hasattr(rows, "__await__"):
        rows = await rows
    return [tuple(row) for row in rows or []]


def _repo_token(value: Any) -> str:
    return str(value or "").strip().lower().rsplit("/", 1)[-1].removesuffix(".git")


async def _repo_of(conn, job_id: Any, inputs: Mapping[str, Any]) -> str:
    repo = _repo_token(inputs.get("repo"))
    if repo or not job_id:
        return repo
    try:
        rows = await _fetch(conn, "SELECT repo FROM lifecycle_repo WHERE job_id = ?", (job_id,))
    except Exception:  # noqa: BLE001 - no repo table: nothing known
        return ""
    return _repo_token(rows[0][0]) if rows else ""


async def answer(
    conn,
    question_id: str,
    *,
    text: str,
    decision: str,
    actor: str,
    now: float,
) -> dict[str, Any]:
    """Record the answer to one open question; raise :class:`AnswerError` when it cannot be answered."""
    decision = str(decision or "note").strip().lower()
    if decision not in DECISIONS:
        raise AnswerError(400, f"decision must be one of {sorted(DECISIONS)}")
    text = str(text or "").strip()
    if not text:
        raise AnswerError(400, "answer is required")
    rows = await _fetch(
        conn,
        "SELECT id, job_id, loop, rule, action, inputs_json, outcome_json FROM decisions WHERE id = ?",
        (str(question_id),),
    )
    if not rows:
        raise AnswerError(404, "not_found")
    ident, job_id, loop, rule, action, inputs_json, outcome_json = rows[0]
    if str(action) not in QUESTION_ACTIONS:
        raise AnswerError(409, "not_a_question")
    digest = str(job_id or "").startswith(DIGEST_PREFIX)
    if digest and decision not in DIGEST_DECISIONS:
        # a digest question (the escalation ladder's backlog digest, ``digest:<owner>:<n>``) is about no job: an
        # abandon or a retry would aim a disposition entry at a job that does not exist
        raise AnswerError(422, "digest questions take keep/note only")
    latest = await _fetch(
        conn,
        "SELECT id FROM decisions WHERE loop = ? AND job_id IS ? ORDER BY created_at DESC, rowid DESC LIMIT 1",
        (loop, job_id),
    )
    if not latest or str(latest[0][0]) != str(ident):
        raise AnswerError(409, "not_open")  # a later decision already superseded it
    inputs, outcome = _loads(inputs_json), _loads(outcome_json)
    repo = await _repo_of(conn, job_id, inputs)
    if repo in LANE_B_REPOS or outcome.get("lane_b_excluded") or inputs.get("lane_b_excluded"):
        raise AnswerError(409, "lane_b_excluded")
    escalation = outcome.get("escalation") if isinstance(outcome.get("escalation"), Mapping) else {}
    question = str(escalation.get("question") or outcome.get("question") or outcome.get("human") or rule or "")
    bus_action = BUS_ACTIONS.get(decision) if job_id and not digest else None
    recorded = {
        "decision": decision,
        "answer": text[:2000],
        "by": "operator",
        "answered_by": actor,
        "source_question": question[:300],
        "source_rule": rule,
        "bus_action": bus_action,
        "bus_action_job": job_id if bus_action else None,
    }
    decision_id = await _insert_decision(
        conn,
        job_id=job_id,
        loop=str(loop),
        rule=ANSWER_RULE,
        action="decided",
        tier="automatic",
        mode="live",
        inputs={"question_id": str(ident), "question_rule": rule, "answered_by": actor, "repo": repo or None},
        outcome=recorded,
        timestamp=now,
    )
    released = 0
    if job_id and not digest:
        with_columns = await _fetch(conn, "PRAGMA table_info(lifecycle)")
        names = {str(row[1]) for row in with_columns}
        if {"human", "question_id"} <= names:
            update = await conn.execute(
                "UPDATE lifecycle SET human = NULL, question_id = NULL, updated_at = ? WHERE job_id = ?",
                (float(now), job_id),
            )
            released = int(getattr(update, "rowcount", 0) or 0)
    return {
        "ok": True,
        "decision_id": decision_id,
        "question_id": str(ident),
        "job_id": job_id,
        "loop": loop,
        "decision": decision,
        "bus_action": bus_action,
        "released": bool(released),
    }


async def disposition_entries(
    conn, rows: Iterable[Mapping[str, Any]], *, now: float, window_s: float = ACTION_WINDOW_S
) -> list[dict[str, Any]]:
    """Disposition entries for recent answers that name an action not yet carried out live."""
    answered = await _fetch(
        conn,
        "SELECT job_id, inputs_json, outcome_json, created_at FROM decisions WHERE rule = ? AND created_at >= ? "
        "ORDER BY created_at",
        (ANSWER_RULE, float(now) - float(window_s)),
    )
    if not answered:
        return []
    by_job = {str(row.get("job_id") or ""): row for row in rows if isinstance(row, Mapping)}
    done = {
        (str(job), str(rule))
        for job, rule in await _fetch(
            conn,
            "SELECT job_id, rule FROM decisions WHERE loop = 'disposition' AND rule LIKE ? AND mode = 'live' "
            "AND created_at >= ?",
            (ENTRY_RULE_PREFIX + "%", float(now) - float(window_s)),
        )
    }
    out: dict[str, dict[str, Any]] = {}
    for job_id, inputs_json, outcome_json, created in answered:
        outcome, inputs = _loads(outcome_json), _loads(inputs_json)
        action = outcome.get("bus_action")
        decision = str(outcome.get("decision") or "")
        if not job_id or str(job_id).startswith(DIGEST_PREFIX) or action not in BUS_ACTIONS.values():
            continue
        rule = f"{ENTRY_RULE_PREFIX}{decision}"
        if (str(job_id), rule) in done:
            continue
        row = by_job.get(str(job_id)) or {}
        if _repo_token(inputs.get("repo") or row.get("repo")) in LANE_B_REPOS or row.get("lane_b_excluded"):
            continue
        if action == "requeue_elsewhere" and str(row.get("status") or "") not in REQUEUEABLE_STATUSES:
            continue
        evidence = {
            "close_reason": "decided_abandon",
            "answered_by": outcome.get("answered_by"),
            "answer": outcome.get("answer"),
            "question_id": inputs.get("question_id"),
            "answered_at": created,
        }
        out[str(job_id)] = {
            "job_id": job_id,
            "rule": rule,
            "action": action,
            "tier": "automatic",
            "inputs": {"repo": inputs.get("repo") or row.get("repo"), "kind": row.get("kind")},
            "outcome": {"evidence": evidence} if action == "close_with_evidence" else {"answer": outcome.get("answer")},
        }
    return list(out.values())
