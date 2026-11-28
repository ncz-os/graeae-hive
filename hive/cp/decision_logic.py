"""Decision logic: every question a loop would park for a person is decided by the control plane.

Operator 2026-11-07: *"if we have decision logic it should never say waiting on
decision logic, the decision should simply be made."* ``/v1/cp/questions`` had
hundreds of open questions (the latest decision of a loop for a job was
``ask_human``): "Verification for <job> at <sha> exhausted 3 builds. Repair the
build route or abandon this head?", the disposition engine's ``unknown`` tier,
the merge train's refresh cap, the reviewer's head budget. Nobody was told and
nothing closed them.

This module is the step that consumes them. Two halves:

* :func:`intake` runs on every loop's decisions before they are recorded. An
  ``ask_human`` entry is never recorded as a resting question any more: it is
  either dropped (the decision logic already decided this ``(loop, job)`` and
  the decision still stands) or recorded as ``decision_pending``, an
  observation the decision step reads on its next pass.
* :func:`step` runs in the disposition tick. It reads every open question
  (the latest ``ask_human`` / ``decision_pending`` per ``(loop, job)``,
  including the backlog recorded before this module existed), decides each one
  and records the decision under the question's own loop, which supersedes the
  question. Deterministic rules first, against the tick's evidence:

  1. lane B (riskyeats / etlantis / calliope) is never decided: an observation
     is recorded under the ``decision_logic`` pseudo-loop and nothing else;
  2. ``job_gone`` -- the bus answered 404 for the job;
  3. ``job_closed`` -- the job is cancelled / failed / dead-letter, or done and
     not delivered-unmerged;
  4. ``merged`` -- closure evidence names the target, the lifecycle proved the
     head an ancestor of it, or the job's work item is merged;
  5. ``superseded`` -- a newer row for the same ``(repo, head_branch)`` exists
     (an open ``needs-review`` row is also closed on the bus, ``cancelled``
     with the evidence);
  6. ``stale_head`` / ``stale_target`` -- the question names a head (full sha
     compared, never a short prefix of a different sha) or a target that is no
     longer the job's current one;
  7. ``verified`` / ``verification_open`` -- a verification question whose
     head has passed, or has a live verification;
  8. ``build_route_broken`` -- verification exhausted with every failure on one
     host: the latest failed verification is requeued (``requeue_elsewhere``)
     away from that host. Under verify-once (:mod:`hive.cp.verify_ledger`) the
     requeue is one more attempt at the ledger key: a measured or open key
     closes the question instead, a non-infrastructure failure is never
     requeued, every host the ledger saw fail is avoided, and the rolling-hour
     submission cap holds it (``verify_hourly_cap``, skipped until next tick);
  9. ``owner_loop_acts`` -- a disposition "no matching rule" question for a row
     in a state another LIVE loop owns (the reviewer owns ``awaiting_review``
     and ``stale_approval``; the merge train owns ``merge_ready``);
  10. ``retry_cap`` -- the logic has already retried this question
      ``HIVE_DECISION_MAX_RETRIES`` times: escalate.

  What no rule settles goes to an LLM judge (a cheap non-author family through
  the reviewer's route pick, the Muse contributor tier first; never MiMo,
  never MiniMax while its quota is spent) with a compact record and a strict
  JSON contract ``{outcome: retry|abandon|merge_ready_hint|escalate, reason,
  evidence_refs}``. Invalid, empty or failed output is never an action: the
  question stays pending and is tried again next tick. One classification per
  evidence version (a hash of the facts the record carries) and at most
  ``HIVE_DECISION_LLM_PER_HOUR`` (default 10) calls an hour, fleet-wide.

``escalate`` is the only path to a person, and it carries a NAMED human
(``HIVE_DECISION_HUMAN``, default ``jperlow``; a role such as ``operator`` or
``verifier`` is not a person), the one-sentence question, the evidence and a
deadline (``HIVE_DECISION_ESCALATION_S``, default 12 h) after which the default
action (``abandon``: the job is closed with the evidence, the branch is kept)
is taken. With no named human configured the default action is taken at once.
A question with the LLM switched off escalates; a pending question older than
``HIVE_DECISION_PENDING_MAX_S`` escalates. Nothing waits forever.

Actions go through the disposition loop's existing live actions only
(``close_with_evidence``, ``requeue_elsewhere``), so the executor's gates (tier,
allow-list, lane B, cooldowns, hourly budget, dry_run) apply unchanged.

Kill switches: ``HIVE_DECISION_LOGIC`` (``on`` | ``off`` | ``dry_run``; dry_run
classifies and reports, records nothing and supersedes nothing),
``HIVE_DECISION_LLM`` (``on`` | ``off``), ``HIVE_DECISION_JUDGE_MODELS`` (default
``muse-spark-1.3-contributor``; a model not named here is never dialled); caps ``HIVE_DECISION_PER_TICK``
(10), ``HIVE_DECISION_PER_HOUR`` (120), ``HIVE_DECISION_LLM_PER_TICK`` (3),
``HIVE_DECISION_LLM_PER_HOUR`` (10).
"""

from __future__ import annotations

import hashlib
import inspect
import json
import logging
import os
import re
import urllib.error
import urllib.request
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

from hive.cp import heads, verify_ledger
from hive.cp.loops import _insert_decision

LOGGER = logging.getLogger("hive.cp.decision_logic")

PREFIX = "decision_logic:"
#: The pseudo-loop the logic's own observations are recorded under (lane B, LLM calls).
OWN_LOOP = "decision_logic"
ACT_DECIDED = "decided"
ACT_PENDING = "decision_pending"
ACT_ASK = "ask_human"
#: Actions that are records, not work: they never spend the hourly budget.
RECORD_ACTIONS = frozenset({ACT_DECIDED, ACT_PENDING})
OPEN_ACTIONS = (ACT_ASK, ACT_PENDING)

ACT_CLOSE = "close_with_evidence"
ACT_REQUEUE = "requeue_elsewhere"

OUTCOMES = frozenset({"retry", "abandon", "merge_ready_hint", "escalate"})
_VERDICT_KEYS = frozenset({"outcome", "reason", "evidence_refs"})

#: ``close_with_evidence`` reasons this module hands the live handler (see live_registry.close_decided).
CLOSE_SUPERSEDED = "decided_superseded"
CLOSE_ABANDON = "decided_abandon"
DECIDED_CLOSE_REASONS = frozenset({CLOSE_SUPERSEDED, CLOSE_ABANDON})

LANE_B_REPOS = frozenset({"riskyeats", "etlantis", "calliope"})
#: Names that are roles or loops, never a person (Astra 2026-11-07: an escalation must name a real person).
NOT_A_PERSON = frozenset(
    {
        "",
        "operator",
        "human",
        "person",
        "owner",
        "submitter",
        "orchestrator",
        "verifier",
        "reviewer",
        "disposition",
        "merge_train",
        "extraction",
        "review-protocol-owner",
        "repo_owner",
        "lane_b",
    }
)
TERMINAL_STATUSES = frozenset({"cancelled", "failed", "dead-letter", "dead_letter", "failed_completion"})
CLOSED_STATES = frozenset({"closed", "merged", "deployed"})
#: Lifecycle states another loop decides, with that loop.
OWNER_STATES = {
    "awaiting_review": "reviewer",
    "stale_approval": "reviewer",
    "blocked_infra": "reviewer",
    "merge_ready": "merge_train",
}
#: Disposition rules that mean "no rule matched" (the engine's catch-all questions).
CATCH_ALL_RULES = frozenset({"unknown", "actionable"})
#: The failed-row stage's questions (``hive.cp.orphan_failures.RULE_PREFIX``): the row being failed is the
#: PREMISE of the question, so rule 3 (``job_closed``) must not answer it. It is escalated to the named
#: human instead, and the default action at the deadline closes the row with the evidence (2026-11-11).
FAILED_ROW_RULE_PREFIX = "orphan_failure:"
REPORT_PREFIXES = ("review:", "verify:", "triage:")
#: Failure text that says the build ROUTE failed, not the code under test.
INFRA_MARKERS = (
    "no_verify_suite",
    "command not found",
    "clone failed",
    "could not resolve host",
    "connection refused",
    "no space left",
    "toolchain",
    "timed out",
    "timeout",
    "lease expired",
    "worker died",
    "base suite could not run",
)

_SHA_RE = re.compile(r"\b[0-9a-f]{7,40}\b")
_FULL_SHA_RE = re.compile(r"\b[0-9a-f]{40}\b")


# ---------------------------------------------------------------------------
# Configuration.
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Config:
    mode: str = "on"  # on | off | dry_run
    llm: bool = True
    per_tick: int = 10
    per_hour: int = 120
    llm_per_tick: int = 3
    llm_per_hour: int = 10
    escalation_s: float = 12 * 3600.0
    reask_s: float = 24 * 3600.0
    retry_reask_s: float = 1800.0
    max_retries: int = 2
    pending_max_s: float = 3600.0
    #: Wall-clock budget for the disposition-tick decision step (a slow pass is cut here, not at the loop level).
    tick_budget_s: float = 30.0
    human: str = "jperlow"
    exclude_families: frozenset[str] = frozenset({"minimax", "xiaomi", "mimo"})
    #: the judge models the logic may dial (the Muse contributor tier by default; others only when named here)
    judge_models: frozenset[str] = frozenset({"muse-spark-1.3-contributor"})

    @property
    def on(self) -> bool:
        return self.mode == "on"

    @property
    def off(self) -> bool:
        return self.mode == "off"

    @property
    def named_human(self) -> str:
        """The configured human when it names a person, else ``""``."""
        name = str(self.human or "").strip()
        return "" if name.lower() in NOT_A_PERSON else name


def _num(source: Mapping[str, str], name: str, default: float) -> float:
    raw = str(source.get(name) or "").strip()
    try:
        value = float(raw) if raw else default
    except ValueError:
        return default
    return value if value >= 0 else default


def config(env: Mapping[str, str] | None = None) -> Config:
    source = os.environ if env is None else env
    raw = str(source.get("HIVE_DECISION_LOGIC") or "on").strip().lower()
    mode = {"0": "off", "false": "off", "no": "off", "1": "on", "true": "on", "yes": "on", "live": "on"}.get(raw, raw)
    if mode not in ("on", "off", "dry_run"):
        mode = "on"
    llm = str(source.get("HIVE_DECISION_LLM") or "on").strip().lower() not in ("0", "off", "false", "no")
    families = source.get("HIVE_DECISION_JUDGE_EXCLUDE_FAMILIES")
    exclude = (
        Config.exclude_families
        if families is None
        else frozenset(part.strip().lower() for part in str(families).split(",") if part.strip())
    )
    return Config(
        mode=mode,
        llm=llm,
        per_tick=int(_num(source, "HIVE_DECISION_PER_TICK", 10)),
        per_hour=int(_num(source, "HIVE_DECISION_PER_HOUR", 120)),
        llm_per_tick=int(_num(source, "HIVE_DECISION_LLM_PER_TICK", 3)),
        llm_per_hour=int(_num(source, "HIVE_DECISION_LLM_PER_HOUR", 10)),
        escalation_s=_num(source, "HIVE_DECISION_ESCALATION_S", 12 * 3600.0),
        reask_s=_num(source, "HIVE_DECISION_REASK_S", 24 * 3600.0),
        retry_reask_s=_num(source, "HIVE_DECISION_RETRY_REASK_S", 1800.0),
        max_retries=int(_num(source, "HIVE_DECISION_MAX_RETRIES", 2)),
        pending_max_s=_num(source, "HIVE_DECISION_PENDING_MAX_S", 3600.0),
        tick_budget_s=_num(source, "HIVE_DECISION_TICK_BUDGET_S", 30.0),
        human=str(source.get("HIVE_DECISION_HUMAN") or "jperlow").strip(),
        exclude_families=exclude,
        judge_models=frozenset(
            part.strip().lower()
            for part in str(source.get("HIVE_DECISION_JUDGE_MODELS") or "muse-spark-1.3-contributor").split(",")
            if part.strip()
        ),
    )


# ---------------------------------------------------------------------------
# Small readers.
# ---------------------------------------------------------------------------


def _text(value: Any) -> str:
    return str(value or "").strip()


def _loads(raw: Any) -> dict[str, Any]:
    if isinstance(raw, Mapping):
        return dict(raw)
    try:
        value = json.loads(raw or "{}")
    except (TypeError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}


def _result(row: Mapping[str, Any] | None) -> dict[str, Any]:
    value = (row or {}).get("result")
    if isinstance(value, Mapping):
        return dict(value)
    return _loads(value) if isinstance(value, str) else {}


def repo_key(value: Any) -> str:
    return _text(value).lower().rsplit("/", 1)[-1].removesuffix(".git")


def is_lane_b(*rows: Mapping[str, Any] | None) -> bool:
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        if repo_key(row.get("repo") or row.get("project")) in LANE_B_REPOS:
            return True
        branch = _text(row.get("head_branch")).lower()
        if any(branch.startswith(f"{name}/") for name in LANE_B_REPOS):
            return True
        if row.get("lane_b_excluded") is True:
            return True
    return False


def same_sha(left: Any, right: Any) -> bool:
    """Two shas name the same commit: equal, or one a >=7-char prefix of the other. Empty is never equal."""
    a, b = _text(left).lower(), _text(right).lower()
    if not a or not b:
        return False
    if len(a) == 40 and len(b) == 40:
        return a == b
    short, long_ = sorted((a, b), key=len)
    return len(short) >= 7 and long_.startswith(short)


def _clock(row: Mapping[str, Any]) -> float:
    """A row's creation clock: its UUIDv7 time, else its first start/claim/end stamp."""
    hexed = _text(row.get("id") or row.get("job_id")).replace("-", "")
    if len(hexed) == 32 and hexed[12] == "7":
        try:
            return int(hexed[:12], 16) / 1000.0
        except ValueError:
            pass
    for key in ("created_at", "submitted_at", "started_at", "claimed_at", "ended_at"):
        value = row.get(key)
        if isinstance(value, (int, float)) and not isinstance(value, bool) and value > 0:
            return float(value)
    return 0.0


def current_head(job: Mapping[str, Any] | None, life: Mapping[str, Any] | None) -> str:
    """The job's delivered head: the lifecycle row's judged head (:func:`hive.cp.heads.judged_head`, the one head
    the verifier and the reviewer judge), else the bus row's (delivered first, as the reviewer reads it).

    The backfill moves a done-but-unmerged row's ``delivered_head`` to the branch tip while the bus result still
    names the first push; reading the result first made the verifier's question about the tip look stale.
    """
    result = _result(job)
    for value in (
        heads.judged_head(life or {}),
        result.get("delivered_head"),
        result.get("head_sha"),
        result.get("remote_sha"),
    ):
        if _text(value):
            return _text(value).lower()
    return ""


def current_target(job: Mapping[str, Any] | None, life: Mapping[str, Any] | None) -> str:
    return _text((life or {}).get("target_branch") or (job or {}).get("base_branch"))


def host_of(row: Mapping[str, Any]) -> str:
    parts = _text(row.get("claimed_by")).split(":")
    return parts[3].lower() if len(parts) >= 5 and parts[0] == "urn" else ""


def author_of(job: Mapping[str, Any] | None, life: Mapping[str, Any] | None = None) -> str:
    """The author model: ``claimed_model``, then the legacy result fields (models.author, author_model, author)."""
    from hive import review_queue

    job = dict(job or {})
    if not _text(job.get("claimed_model")) and _text((life or {}).get("claimed_model")):
        job["claimed_model"] = (life or {}).get("claimed_model")
    return review_queue.legacy_author_model(job, _result(job))


# ---------------------------------------------------------------------------
# Questions.
# ---------------------------------------------------------------------------


#: The loop whose questions the escalation ladder asks (hive/cp/escalation.py) and the default action its
#: escalations carry: HOLD. A ladder question comes after hours of automatic attempts on real work (a ``done`` parent
#: with a strong request_changes, a merge_ready row blocked on a verifier gap); the generic default, abandon, would
#: drop it on a timeout. Hold closes, cancels and requeues nothing: the row stays, the question stays open.
LADDER_LOOP = "escalation"
DEFAULT_HOLD = "hold"
#: the escalation ladder's backlog DIGEST question (hive/cp/escalation.py) has the id ``digest:<owner>:<n>``: it is
#: about no job, so nothing may be closed, cancelled or requeued on its behalf, by a timeout, the judge or an answer
DIGEST_PREFIX = "digest:"


def is_digest_key(job_id: Any) -> bool:
    return str(job_id or "").startswith(DIGEST_PREFIX)


@dataclass
class Question:
    loop: str
    job_id: str
    rule: str
    action: str
    created_at: float
    inputs: dict[str, Any] = field(default_factory=dict)
    outcome: dict[str, Any] = field(default_factory=dict)
    decision_id: str = ""
    #: an entry of this tick (not yet recorded) rather than a stored row
    in_tick: bool = False

    @property
    def text(self) -> str:
        for key in ("question", "human"):
            value = _text(self.outcome.get(key))
            if " " in value:  # the verifier wrote its sentence into ``human``
                return value
        return f"Resolve {self.rule} for {self.job_id or self.loop}?"

    @property
    def escalation(self) -> dict[str, Any] | None:
        value = self.outcome.get("escalation")
        return dict(value) if isinstance(value, Mapping) else None

    @property
    def is_ladder(self) -> bool:
        """An escalation-ladder question: it is held, never abandoned, whatever the clock says."""
        return self.loop == LADDER_LOOP

    @property
    def is_digest(self) -> bool:
        return is_digest_key(self.job_id)

    @property
    def is_held(self) -> bool:
        """A ladder question or a digest: its default is ``hold`` and no judge, timeout or answer acts on a job."""
        return self.is_ladder or self.is_digest

    @property
    def named_head(self) -> str:
        for key in ("head_sha", "head"):
            value = _text(self.inputs.get(key))
            if _SHA_RE.fullmatch(value.lower() or "-"):
                return value.lower()
        found = _FULL_SHA_RE.search(self.text.lower())
        return found.group(0) if found else ""

    @property
    def named_target(self) -> str:
        return _text(self.inputs.get("base_branch") or self.inputs.get("target"))

    def key(self) -> tuple[str, str]:
        return (self.loop, self.job_id)


async def _fetch(conn, sql: str, params: Iterable[Any] = ()) -> list[Any]:
    cursor = await conn.execute(sql, tuple(params))
    rows = cursor.fetchall()
    if inspect.isawaitable(rows):
        rows = await rows
    return list(rows or [])


async def open_questions(conn, *, limit: int = 2000) -> list[Question]:
    """The latest decision per ``(loop, job)`` when it is a question (``ask_human``) or ``decision_pending``."""
    rows = await _fetch(
        conn,
        "SELECT id, job_id, loop, rule, action, inputs_json, outcome_json, created_at FROM ("
        " SELECT *, ROW_NUMBER() OVER (PARTITION BY loop, job_id ORDER BY created_at DESC, rowid DESC) AS rank"
        " FROM decisions WHERE loop != ?) WHERE rank = 1 AND action IN (?, ?) ORDER BY created_at LIMIT ?",
        (OWN_LOOP, ACT_ASK, ACT_PENDING, int(limit)),
    )
    return [
        Question(
            loop=str(loop),
            job_id=_text(job),
            rule=_text(rule),
            action=_text(action),
            created_at=float(created or 0.0),
            inputs=_loads(inputs),
            outcome=_loads(outcome),
            decision_id=_text(ident),
        )
        for ident, job, loop, rule, action, inputs, outcome, created in rows
    ]


async def resolutions(conn, *, since: float) -> dict[tuple[str, str], list[dict[str, Any]]]:
    """Every decision this module recorded since ``since``, per ``(loop, job)``, oldest first."""
    rows = await _fetch(
        conn,
        "SELECT loop, job_id, rule, action, outcome_json, created_at FROM decisions "
        "WHERE rule LIKE ? AND loop != ? AND created_at >= ? ORDER BY created_at",
        (PREFIX + "%", OWN_LOOP, float(since)),
    )
    out: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for loop, job, rule, action, outcome, created in rows:
        out.setdefault((str(loop), _text(job)), []).append(
            {"rule": rule, "action": action, "outcome": _loads(outcome), "created_at": float(created or 0.0)}
        )
    return out


def _standing(history: list[dict[str, Any]], now: float, cfg: Config) -> bool:
    """Whether the latest decision for a (loop, job) still stands (a re-ask of the source loop is dropped)."""
    if not history:
        return False
    last = history[-1]
    escalation = last["outcome"].get("escalation") if last["action"] == ACT_ASK else None
    if isinstance(escalation, Mapping):
        return True  # an open escalation stands until its deadline; the step takes the default then
    window = cfg.retry_reask_s if last["outcome"].get("decision") in ("retry", "requeue") else cfg.reask_s
    return float(now) - last["created_at"] < window


async def intake(
    conn, loop: str, decisions: list[dict[str, Any]], *, now: float, cfg: Config | None = None
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """Turn a loop's ``ask_human`` entries into ``decision_pending`` (or drop them when a decision stands).

    Lane B entries are left as the loop wrote them (an observation of the owner's lane, never decided here).
    """
    cfg = cfg or config()
    counts = {"pending": 0, "dropped": 0}
    if not cfg.on or not any(str(d.get("action") or "") == ACT_ASK for d in decisions):
        return decisions, counts
    try:
        history = await resolutions(conn, since=float(now) - max(cfg.reask_s, cfg.escalation_s, cfg.retry_reask_s))
    except Exception as exc:  # noqa: BLE001 - an unread store converts, it never drops
        LOGGER.warning("decision logic: resolutions not read: %s", exc)
        history = {}
    out: list[dict[str, Any]] = []
    for entry in decisions:
        if str(entry.get("action") or "") != ACT_ASK or _text(entry.get("rule")).startswith(PREFIX):
            out.append(entry)
            continue
        inputs = entry.get("inputs") if isinstance(entry.get("inputs"), Mapping) else {}
        outcome = dict(entry.get("outcome") or {}) if isinstance(entry.get("outcome"), Mapping) else {}
        if entry.get("mode_override") or outcome.get("lane_b_excluded") or is_lane_b(inputs):
            out.append(entry)
            continue
        if _standing(history.get((loop, _text(entry.get("job_id"))), []), now, cfg):
            counts["dropped"] += 1
            continue
        counts["pending"] += 1
        question = outcome.get("question") or outcome.get("human")
        out.append(
            {
                **entry,
                "action": ACT_PENDING,
                "outcome": {**outcome, "pending_decision": True, "question": question},
            }
        )
    return out, counts


# ---------------------------------------------------------------------------
# Facts and the deterministic rules.
# ---------------------------------------------------------------------------


@dataclass
class Facts:
    jobs: dict[str, Mapping[str, Any]] = field(default_factory=dict)
    life: dict[str, Mapping[str, Any]] = field(default_factory=dict)
    gone: frozenset[str] = frozenset()
    #: job id -> its work item (``GET /v1/work-items``), when read
    items: dict[str, Mapping[str, Any]] = field(default_factory=dict)
    loop_modes: dict[str, str] = field(default_factory=dict)
    history: dict[tuple[str, str], list[dict[str, Any]]] = field(default_factory=dict)
    by_branch: dict[tuple[str, str], list[Mapping[str, Any]]] = field(default_factory=dict)
    children: dict[str, list[Mapping[str, Any]]] = field(default_factory=dict)
    #: job id -> ancestry proof that its head is in the lane target (never the job's own branch)
    merged: dict[str, Mapping[str, Any]] = field(default_factory=dict)
    #: (repo, head_branch) -> the branch tip the forge reports, when read
    tips: dict[tuple[str, str], str] = field(default_factory=dict)
    #: the verify-once ledger (:class:`hive.cp.verify_ledger.Ledger`) read this tick; ``None`` when
    #: ``HIVE_VERIFY_ONCE`` is off or it could not be read (the decision logic's own verification rule then)
    ledger: Any = None


def build_facts(
    jobs: Iterable[Mapping[str, Any]] | None,
    rows: Iterable[Mapping[str, Any]] | None,
    *,
    gone: Iterable[str] = (),
    work_items: Iterable[Mapping[str, Any]] | None = None,
    loop_modes: Mapping[str, str] | None = None,
    history: Mapping[tuple[str, str], list[dict[str, Any]]] | None = None,
    merged: Mapping[str, Mapping[str, Any]] | None = None,
    tips: Mapping[tuple[str, str], str] | None = None,
    ledger: Any = None,
) -> Facts:
    facts = Facts(
        ledger=ledger,
        merged=dict(merged or {}),
        tips={(repo_key(r), _text(b)): _text(t).lower() for (r, b), t in (tips or {}).items() if _text(t)},
        gone=frozenset(_text(g) for g in gone or () if _text(g)),
        loop_modes={str(k): str(v) for k, v in (loop_modes or {}).items()},
        history=dict(history or {}),
    )
    for job in jobs or ():
        if not isinstance(job, Mapping) or not _text(job.get("id")):
            continue
        facts.jobs[_text(job["id"])] = job
        parent = _text(job.get("parent_job_id"))
        if parent:
            facts.children.setdefault(parent, []).append(job)
        kind = _text(job.get("kind")).lower()
        branch = _text(job.get("head_branch"))
        if branch and not kind.startswith(REPORT_PREFIXES):
            facts.by_branch.setdefault((repo_key(job.get("repo") or job.get("project")), branch), []).append(job)
    for row in rows or ():
        if isinstance(row, Mapping) and _text(row.get("job_id")):
            facts.life[_text(row["job_id"])] = row
    for item in work_items or ():
        if not isinstance(item, Mapping):
            continue
        ids = {_text(item.get("root_job_id"))} | {
            _text(stage.get("id")) for stage in item.get("stages") or [] if isinstance(stage, Mapping)
        }
        for job_id in ids - {""}:
            facts.items[job_id] = item
    return facts


@dataclass
class Verdict:
    """What the decision logic decided for one question."""

    decision: str  # close | requeue | retry | abandon | hint | escalate | skip | pending
    rule: str
    reason: str
    evidence: dict[str, Any] = field(default_factory=dict)
    by: str = "deterministic"
    #: the disposition entry that acts on the bus, when the decision needs one
    action: dict[str, Any] | None = None


def _newer_on_branch(job_id: str, job: Mapping[str, Any] | None, life: Mapping[str, Any] | None, facts: Facts):
    repo = repo_key((job or {}).get("repo") or (job or {}).get("project") or (life or {}).get("repo"))
    branch = _text((job or {}).get("head_branch") or (life or {}).get("head_branch"))
    if not repo or not branch:
        return None
    mine = _clock(job or {"id": job_id})
    best = None
    for other in facts.by_branch.get((repo, branch), []):
        if _text(other.get("id")) == job_id or _text(other.get("status")) in ("cancelled", "dead-letter"):
            continue
        if _text(other.get("parent_job_id")) == job_id:
            continue  # a child of the row (the ladder's fix round, a review) continues it, it does not replace it
        theirs = _clock(other)
        if mine and theirs > mine and (best is None or theirs > _clock(best)):
            best = other
    return best


def _verify_children(job_id: str, head: str, facts: Facts) -> list[Mapping[str, Any]]:
    out = []
    for child in facts.children.get(job_id, []):
        if not _text(child.get("kind")).lower().startswith("verify:"):
            continue
        desc = _text(child.get("description")).lower()
        if head and head[:12] not in desc:
            continue
        out.append(child)
    return sorted(out, key=_clock)


def _failure(child: Mapping[str, Any]) -> str:
    result = _result(child)
    return " ".join(
        _text(result.get(key)) for key in ("failure_reason", "error", "worker_error", "tail") if result.get(key)
    )[-600:]


def _close(rule: str, reason: str, evidence: dict[str, Any], action: dict[str, Any] | None = None) -> Verdict:
    return Verdict("close", rule, reason, evidence, action=action)


#: The statuses a decided close may cancel with its evidence: an open needs-review job, and (2026-11-11) a
#: FAILED row the failed-row stage asked about -- the only failed rows that reach a verdict here, since rule 3
#: (``job_closed``) answers every other question about a terminal job without a bus action.
CLOSABLE_STATUSES = frozenset({"needs-review", "failed"})


def _close_job_action(job_id: str, job: Mapping[str, Any] | None, rule: str, close_reason: str, evidence: dict):
    """A ``close_with_evidence`` entry for an open needs-review job or an asked-about failed row (else ``None``)."""
    if is_digest_key(job_id) or _text((job or {}).get("status")) not in CLOSABLE_STATUSES:
        return None
    return {
        "job_id": job_id,
        "rule": PREFIX + rule,
        "action": ACT_CLOSE,
        "tier": "automatic",
        "inputs": {"repo": (job or {}).get("repo"), "head_branch": (job or {}).get("head_branch")},
        "outcome": {"evidence": {**evidence, "close_reason": close_reason}},
    }


def deterministic(q: Question, facts: Facts, *, now: float, cfg: Config) -> Verdict | None:
    """The rule that settles ``q`` from the evidence, or ``None`` (the judge decides)."""
    job_id = q.job_id
    job = facts.jobs.get(job_id)
    life = facts.life.get(job_id)
    if is_lane_b(job, life, q.inputs):
        return Verdict(
            "skip", "lane_b_excluded", "the owner's lane is never decided here", {"repo": (job or {}).get("repo")}
        )
    escalation = q.escalation if q.action == ACT_ASK else None
    if escalation is not None:
        deadline = float(escalation.get("deadline_at") or 0.0)
        if now < deadline:
            return Verdict("skip", "escalated", "escalated to a named person; the deadline has not passed", escalation)
        if q.is_held or escalation.get("default_action") == DEFAULT_HOLD:
            # the default is HOLD: nothing is recorded or closed; the question stays open (and is re-notified)
            return Verdict(
                "skip",
                "ladder_held",
                "no answer by the deadline; the row is held as it is, nothing is closed",
                escalation,
            )
        return _default_action(q, job_id, job, cfg, why="deadline_default", extra=escalation)
    if not job_id:
        return _close("no_job", "a question with no job cannot be acted on", {})
    if job_id in facts.gone or (life or {}).get("closure_reason") == "gone_from_bus":
        return _close("job_gone", "the bus no longer has the job (404)", {"job_id": job_id})
    status = _text((job or {}).get("status"))
    state = _text((life or {}).get("state") or q.inputs.get("state"))
    result = _result(job)
    closure = result.get("closure_evidence") if isinstance(result.get("closure_evidence"), Mapping) else {}
    item = facts.items.get(job_id) or {}
    self_target = bool(
        _text((life or {}).get("target_branch"))
        and _text((life or {}).get("target_branch")) == _text((job or life or {}).get("head_branch"))
    )
    if (
        closure.get("merged_into")
        or ((life or {}).get("head_merged_into_target") is True and not self_target)
        or state == "merged"
    ):
        return _close(
            "merged", "the head is already in its target", {"merged_into": closure.get("merged_into"), "state": state}
        )
    if _text(item.get("outcome")).lower() == "merged" or (item.get("completed") is True and item.get("merged")):
        return _close(
            "merged", "the job's work item is merged", {"work_item": item.get("id"), "outcome": item.get("outcome")}
        )
    if job_id in facts.merged:
        return _close("merged", "the head is an ancestor of the lane target", dict(facts.merged[job_id]))
    if q.rule.startswith(FAILED_ROW_RULE_PREFIX):
        # the failed-row stage asked BECAUSE the row is failed: a person decides, with a deadline
        return escalate_verdict(
            q,
            job_id,
            cfg,
            now=now,
            why="failed_row_needs_human",
            reason=q.text,
            evidence={"status": status, "source_rule": q.rule},
            job=job,
        )
    # ``done`` alone is NOT closed: a delivered, unmerged head is done on the bus and still in review/merge
    # (live 2026-11-07: 210 question rows were done with no review record and unmerged heads)
    if status in TERMINAL_STATUSES or state in CLOSED_STATES:
        return _close(
            "job_closed",
            f"the job is {status if status in TERMINAL_STATUSES else state}",
            {"status": status, "state": state},
        )
    newer = _newer_on_branch(job_id, job, life, facts)
    if newer is not None:
        evidence = {
            "newer_job": _text(newer.get("id")),
            "newer_status": _text(newer.get("status")),
            "head_branch": (job or life or {}).get("head_branch"),
        }
        return _close(
            "superseded",
            "a newer row owns the same branch",
            evidence,
            _close_job_action(job_id, job, "superseded", CLOSE_SUPERSEDED, evidence),
        )
    head = current_head(job, life)
    branch = _text((job or life or {}).get("head_branch"))
    tip = facts.tips.get((repo_key((job or life or {}).get("repo")), branch)) if branch else None
    if tip and head and not same_sha(tip, head):
        return _close(
            "stale_head",
            "the branch has moved past the job's head",
            {"head": head, "branch_tip": tip, "head_branch": branch},
        )
    named = q.named_head
    if named and head and not same_sha(named, head):
        return _close(
            "stale_head",
            "the question names a head that is no longer delivered",
            {"asked_head": named, "current_head": head},
        )
    target = current_target(job, life)
    if q.named_target and target and q.named_target != target:
        return _close(
            "stale_target",
            "the job was retargeted since the question",
            {"asked_target": q.named_target, "current_target": target},
        )
    if q.rule == "verification_exhausted":
        verdict = _verification(q, job_id, head or named, life, facts, job=job, now=now)
        if verdict is not None:
            return verdict
    if q.loop == "disposition" and q.rule in CATCH_ALL_RULES:
        owner = OWNER_STATES.get(state)
        if owner and facts.loop_modes.get(owner) == "live":
            return _close(
                "owner_loop_acts",
                f"{state} belongs to the {owner} loop, which is live",
                {"state": state, "owner_loop": owner},
            )
    retries = [h for h in facts.history.get(q.key(), []) if h["outcome"].get("decision") in ("retry", "requeue")]
    if cfg.max_retries and len(retries) >= cfg.max_retries:
        return escalate_verdict(
            q,
            job_id,
            cfg,
            now=now,
            why="retry_cap",
            reason=f"{len(retries)} automatic retries did not settle it",
            evidence={"retries": len(retries)},
            job=job,
        )
    return None


def _awaits_review(job: Mapping[str, Any]) -> bool:
    """A done job still in the review/merge phases (delivered, not merged): its review record is open."""
    from hive import review_queue

    state = review_queue.review_state(dict(job))
    return state is not None and not review_queue.is_resolved(state)


@dataclass
class VerifyOnce:
    """What the verify-once ledger says about one question's key (repo, full head, target tip, policy)."""

    policy: str
    #: a verdict that settles the question without a requeue (measured, open, head moved), else ``None``
    settled: Verdict | None
    #: the attempt index a requeue would be (the infrastructure failures already counted for the key)
    attempt: int
    #: every host the ledger saw fail the key for an infrastructure reason (purged children included)
    avoid_hosts: list[str]
    #: a non-infrastructure failure of the key: the same submission can only fail the same way
    final: bool
    #: the rolling-hour submission cap (``HIVE_VERIFY_SUBMITS_PER_HOUR``) is reached
    capped: bool


def verify_once(
    job_id: str, head: str, job: Mapping[str, Any] | None, life: Mapping[str, Any] | None, facts: Facts, *, now: float
) -> VerifyOnce | None:
    """The ledger's answer for a verification question, or ``None`` with no ledger (the kill switch).

    The decision logic's requeue reuses the verify child's id, so it is an attempt the verifier did not submit:
    it is judged by the same key, attempt count, avoided hosts and hourly cap as the verifier's own submissions
    (:func:`hive.cp.live_verifier._ledger_gate`), and :func:`hive.cp.verify_ledger.record_children` keeps the
    failed attempt it replaces.
    """
    ledger = facts.ledger
    if ledger is None or not head:
        return None
    repo = _text((life or {}).get("repo") or (job or {}).get("repo"))
    target = _text((life or {}).get("target_sha")).lower()
    settled: Verdict | None = None
    measured = ledger.measured(repo, head, target)
    running = ledger.open(repo, head) if measured is None else None
    moved = ledger.moved(repo, head) if measured is None and running is None else None
    if measured is not None:
        settled = _close(
            "verified",
            "the verify-once ledger holds a measurement of the key",
            {"head": head, "reused_child": measured.child_id, "measured_target": measured.target_sha},
        )
    elif running is not None:
        settled = _close("verification_open", "a verification of the key is running", {"verify_job": running.child_id})
    elif moved is not None:
        settled = _close(
            "verification_head_moved",
            "the branch moved past the head and its tip was measured",
            {"head": head, "measured_child": moved.child_id, "measured_head": moved.head_sha},
        )
    failures = ledger.failures(repo, head, target)
    infra = [e for e in failures if e.infra]
    cap = verify_ledger.hourly_cap()
    return VerifyOnce(
        policy=str(ledger.policy),
        settled=settled,
        attempt=len(infra),
        avoid_hosts=sorted({e.host.lower() for e in infra if e.host}),
        final=any(not e.infra for e in failures),
        capped=cap > 0 and ledger.submitted_since(float(now) - 3600.0) >= cap,
    )


def _requeue_verify(
    once: VerifyOnce | None, hosts: list[str], evidence: dict[str, Any]
) -> tuple[list[str], dict[str, Any]]:
    """The hosts a verification requeue avoids and its evidence, with the ledger's attempt accounting."""
    if once is None:
        return hosts, evidence
    avoid = sorted(set(hosts) | set(once.avoid_hosts))
    return avoid, {
        **evidence,
        "failed_hosts": avoid,
        "verify_once": {"policy": once.policy, "attempt": once.attempt, "avoid_hosts": avoid},
    }


def _cap_skip() -> Verdict:
    return Verdict(
        "skip",
        "verify_hourly_cap",
        "the verify-once hourly submission cap is reached; the requeue waits for the next tick",
        {"cap": verify_ledger.hourly_cap()},
    )


def _verification(
    q: Question,
    job_id: str,
    head: str,
    life,
    facts: Facts,
    *,
    job: Mapping[str, Any] | None = None,
    now: float = 0.0,
) -> Verdict | None:
    if life is not None and same_sha(life.get("verified_head"), head):
        return _close("verified", "the head has passed verification", {"head": head})
    once = verify_once(job_id, head, job, life, facts, now=now)
    if once is not None and once.settled is not None:
        return once.settled
    kids = _verify_children(job_id, head, facts)
    live = [k for k in kids if _text(k.get("status")) in ("queued", "offered", "claimed", "running")]
    if live:
        return _close(
            "verification_open", "a verification of the head is running", {"verify_job": _text(live[-1].get("id"))}
        )
    failed = [k for k in kids if _text(k.get("status")) in ("failed", "needs-review", "cancelled")]
    if not failed:
        return None
    if once is not None and once.final:
        # a requeue of a key that failed for a reason about the key itself measures nothing new: the judge decides
        return None
    hosts = sorted({host_of(k) for k in failed if host_of(k)})
    texts = [_failure(k).lower() for k in failed]
    infra = bool(texts) and all(any(m in t for m in INFRA_MARKERS) for t in texts)
    if len(hosts) == 1 or infra:
        if once is not None and once.capped:
            return _cap_skip()
        latest = failed[-1]
        evidence = {"failed_hosts": hosts, "verify_job": _text(latest.get("id")), "infra_failure": infra, "head": head}
        hosts, evidence = _requeue_verify(once, hosts, evidence)
        return Verdict(
            "requeue",
            "build_route_broken",
            "every failed build ran on one host or failed on the build route, not the tests",
            evidence,
            action={
                "job_id": _text(latest.get("id")),
                "rule": PREFIX + "build_route_broken",
                "action": ACT_REQUEUE,
                "tier": "automatic",
                "inputs": {"parent_job_id": job_id, "repo": latest.get("repo"), "kind": latest.get("kind")},
                "outcome": {"failed_hosts": hosts, "evidence": evidence},
            },
        )
    return None


def _default_action(q: Question, job_id: str, job, cfg: Config, *, why: str, extra: Mapping | None = None) -> Verdict:
    """The decision taken when no person answers in time (or none is named): abandon, with the evidence.

    A digest question names no job: its default is ``hold`` (nothing recorded, the question stays open).
    """
    evidence = {"question": q.text[:300], **dict(extra or {})}
    if is_digest_key(job_id) or q.is_digest:
        return Verdict("skip", "digest_held", "a digest is held, never abandoned: it names no job to close", evidence)
    return Verdict(
        "abandon",
        why,
        "no named person decided before the deadline; the default action is taken"
        if why == "deadline_default"
        else "no named person is configured; the default action is taken",
        evidence,
        action=_close_job_action(job_id, job, why, CLOSE_ABANDON, evidence),
    )


def _digest_evidence(q: Question) -> dict[str, Any]:
    """The evidence a digest question carries (``outcome.evidence``), for its resolution row; ``{}`` otherwise."""
    if not q.is_digest:
        return {}
    found = q.outcome.get("evidence")
    return dict(found) if isinstance(found, Mapping) else {}


def escalate_verdict(
    q: Question,
    job_id: str,
    cfg: Config,
    *,
    now: float,
    why: str,
    reason: str,
    evidence: Mapping | None = None,
    by: str = "deterministic",
    job: Mapping[str, Any] | None = None,
) -> Verdict:
    """The one path to a person: a named human, the question, the evidence, a deadline and a default action."""
    human = cfg.named_human
    if not human:
        if q.is_held:
            # no person to ask and abandon is not allowed here: the question stays open (pending), nothing closes
            return Verdict(
                "pending",
                "no_named_human_held",
                "no named person is configured; the ladder question stays open and the row is held",
                dict(evidence or {}),
            )
        return _default_action(q, job_id, job, cfg, why="no_named_human", extra=evidence)
    sentence = re.split(r"(?<=[.?!])\s", _text(reason) or q.text, maxsplit=1)[0][:240]
    held = q.is_held
    digest_evidence = _digest_evidence(q)
    if q.is_digest:
        # the person must see where the full list lives (the sentence above is cut at 240, the record's copy at 300)
        path = _text((digest_evidence.get("full_list") or {}).get("path"))
        asked = (
            f"{job_id}: {sentence} "
            + (f"Full list: {path} " if path else "")
            + ("Decide (keep or note only); until you do the digest is held.")
        )
    else:
        asked = f"{job_id[:13]}: {sentence} " + (
            "Decide; until you do the row is held as it is."
            if held
            else "Decide, or the row is abandoned at the deadline."
        )
    return Verdict(
        "escalate",
        why,
        sentence,
        {
            **digest_evidence,  # the digest's counts, its ten oldest and the full-list pointer ride the resolution row
            **dict(evidence or {}),
            "escalation": {
                "human": human,
                "question": asked,
                "deadline_at": float(now) + cfg.escalation_s,
                "default_action": DEFAULT_HOLD if held else "abandon",
                "source_question": q.text[:300],
            },
        },
        by=by,
    )


# ---------------------------------------------------------------------------
# The LLM judge.
# ---------------------------------------------------------------------------

JUDGE_SYSTEM = (
    "You are the decision judge of a software build control plane. A loop parked a question about one job. "
    "Decide it from the record. Answer with ONLY one JSON object and nothing else: "
    '{"outcome": "retry" | "abandon" | "merge_ready_hint" | "escalate", "reason": "<one sentence>", '
    '"evidence_refs": ["<record keys you relied on>"]}. retry = try the automatic remedy again (another host or '
    "route); abandon = close the job with the evidence (the branch is kept); merge_ready_hint = the work looks "
    "ready and the merge loop should take it; escalate = only a person can decide (say what they must decide)."
)


def judge_record(q: Question, facts: Facts) -> dict[str, Any]:
    """The compact record the judge reads (no result payloads, no secrets)."""
    job = facts.jobs.get(q.job_id) or {}
    life = facts.life.get(q.job_id) or {}
    result = _result(job)
    kids = sorted(facts.children.get(q.job_id, []), key=_clock)[-6:]
    item = facts.items.get(q.job_id) or {}
    return {
        "question": q.text[:400],
        "question_rule": q.rule,
        "owner_loop": q.loop,
        "asked_at": q.created_at,
        "job": q.job_id,
        "kind": job.get("kind"),
        "status": job.get("status"),
        "repo": job.get("repo") or life.get("repo"),
        "head_branch": job.get("head_branch") or life.get("head_branch"),
        "head_sha": current_head(job, life) or None,
        "target": current_target(job, life) or None,
        "lifecycle_state": life.get("state"),
        "author_model": author_of(job, life) or None,
        "last_failure": _text(result.get("failure_reason") or result.get("error"))[:300] or None,
        "children": [
            {
                "kind": k.get("kind"),
                "status": k.get("status"),
                "host": host_of(k) or None,
                "failure": _failure(k)[:160] or None,
            }
            for k in kids
        ],
        "work_item": {"phase": item.get("phase"), "outcome": item.get("outcome"), "attempts": item.get("attempts")}
        if item
        else None,
        "prior_decisions": [
            {"decision": h["outcome"].get("decision"), "rule": h["rule"]} for h in facts.history.get(q.key(), [])[-4:]
        ],
        "evidence": q.outcome.get("evidence") if isinstance(q.outcome.get("evidence"), Mapping) else {},
    }


def evidence_version(record: Mapping[str, Any]) -> str:
    """A hash of the facts the judge reads: one classification per version."""
    stable = {k: v for k, v in record.items() if k not in ("prior_decisions",)}
    return hashlib.sha256(json.dumps(stable, sort_keys=True, default=str).encode()).hexdigest()[:16]


def parse_verdict(text: Any) -> dict[str, Any] | None:
    """The judge's verdict when it is exactly the contract, else ``None`` (never an action)."""
    body = _text(text)
    if not body:
        return None
    fenced = re.fullmatch(r"```(?:json)?\s*(\{.*\})\s*```", body, re.S)
    if fenced:
        body = fenced.group(1)
    try:
        value = json.loads(body)
    except (TypeError, ValueError):
        return None
    if not isinstance(value, dict) or set(value) != _VERDICT_KEYS:
        return None
    outcome, reason, refs = value["outcome"], value["reason"], value["evidence_refs"]
    if outcome not in OUTCOMES or not isinstance(reason, str) or not reason.strip() or len(reason) > 500:
        return None
    if not isinstance(refs, list) or not refs or len(refs) > 12:
        return None
    if not all(isinstance(ref, str) and ref.strip() and len(ref) <= 200 for ref in refs):
        return None
    return {"outcome": outcome, "reason": reason.strip(), "evidence_refs": [ref.strip() for ref in refs]}


def from_judge(
    q: Question, facts: Facts, verdict: Mapping[str, Any], *, model: str, now: float, cfg: Config
) -> Verdict:
    """The judge's outcome as a decision (acting only through the existing live actions)."""
    job_id = q.job_id
    job = facts.jobs.get(job_id)
    evidence = {"evidence_refs": list(verdict["evidence_refs"]), "judge": model}
    outcome = verdict["outcome"]
    reason = verdict["reason"]
    if outcome == "escalate" or q.is_digest:  # a digest names no job: the judge can only hand it to the person
        return escalate_verdict(
            q, job_id, cfg, now=now, why="judge_escalate", reason=reason, evidence=evidence, by=model, job=job
        )
    if outcome == "abandon":
        return Verdict(
            "abandon",
            "judge_abandon",
            reason,
            evidence,
            by=model,
            action=_close_job_action(job_id, job, "judge_abandon", CLOSE_ABANDON, {**evidence, "reason": reason}),
        )
    if outcome == "merge_ready_hint":
        return Verdict("hint", "judge_merge_ready_hint", reason, evidence, by=model)
    head = current_head(job, facts.life.get(job_id)) or q.named_head
    if q.rule == "verification_exhausted":
        failed = [
            k
            for k in _verify_children(job_id, head, facts)
            if _text(k.get("status")) in ("failed", "needs-review", "cancelled")
        ]
        once = verify_once(job_id, head, job, facts.life.get(job_id), facts, now=now)
        if once is not None and (once.settled is not None or once.final or once.capped):
            # the ledger already answers the key, the failure is about the key itself, or the hourly cap is
            # reached: a requeue would be an uncounted attempt; the verifier's own gate retries when it may
            failed = []
        if failed:
            latest = failed[-1]
            hosts = sorted({host_of(k) for k in failed if host_of(k)})
            hosts, judged = _requeue_verify(once, hosts, {**evidence, "failed_hosts": hosts})
            return Verdict(
                "requeue",
                "judge_retry",
                reason,
                judged,
                by=model,
                action={
                    "job_id": _text(latest.get("id")),
                    "rule": PREFIX + "judge_retry",
                    "action": ACT_REQUEUE,
                    "tier": "automatic",
                    "inputs": {"parent_job_id": job_id, "repo": latest.get("repo"), "kind": latest.get("kind")},
                    "outcome": {"failed_hosts": hosts, "evidence": evidence},
                },
            )
    # a retry the owning loop performs: the reviewer reads it as one more review of the head (runner grants)
    return Verdict("retry", "judge_retry", reason, evidence, by=model)


@dataclass
class JudgeRoute:
    model: str
    base_url: str
    api_key_env: str | None
    route_id: str = ""
    family: str = ""


def judge_routes(
    routes: Iterable[Any], *, author: str, now: float, cfg: Config, env: Mapping[str, str] | None = None
) -> list[JudgeRoute]:
    """Cheap non-author routes through the reviewer's pick, the Muse contributor tier first; never MiMo/MiniMax."""
    from hive.cp import reviewer
    from hive.workers import doctor_models

    source = os.environ if env is None else env
    authors = [author] if _text(author) else ["unknown-author"]
    # the judge is not a review: hosted Muse stays eligible here (it is the default judge)
    picked = reviewer.candidate_routes(list(routes or ()), authors=authors, now=now, purpose="judge")
    rungs: dict[str, Any] = {}
    try:
        for rung in doctor_models.default_rungs(env=dict(source)):
            rungs[str(rung.model).lower()] = rung
    except Exception:  # noqa: BLE001 - no rung table: only Muse can be dialled
        rungs = {}
    out: list[JudgeRoute] = []
    for route in picked:
        family = _text(route.family).lower()
        model = _text(route.model)
        if family in cfg.exclude_families or model.lower().startswith(("mimo", "minimax")):
            continue
        if family == "meta" or model.lower().startswith("muse"):
            base = _text(source.get(doctor_models.MUSE_BASE_URL_ENV)).rstrip("/")
            if base:
                out.append(
                    JudgeRoute(
                        doctor_models.MUSE_CONTRIBUTOR_MODEL, base, doctor_models.MUSE_API_KEY_ENV, route.id, "meta"
                    )
                )
            continue
        rung = rungs.get(model.lower())
        if rung is not None and _text(rung.base_url):
            out.append(JudgeRoute(rung.model, rung.base_url.rstrip("/"), rung.api_key_env, route.id, family))
    out = [r for r in out if r.model.lower() in cfg.judge_models]
    out.sort(key=lambda r: 0 if r.family == "meta" else 1)
    return out


class HttpJudge:
    """Calls the first usable judge route; returns ``(model, text)`` or ``(model, "")`` on failure."""

    def __init__(
        self, routes: list[JudgeRoute], *, env: Mapping[str, str] | None = None, urlopen=None, timeout: float = 60.0
    ):
        self.routes = routes
        self.env = os.environ if env is None else env
        self.urlopen = urlopen or urllib.request.urlopen
        self.timeout = timeout

    def __call__(self, record: Mapping[str, Any]) -> tuple[str, str]:
        for route in self.routes:
            body = {
                "model": route.model,
                "messages": [
                    {"role": "system", "content": JUDGE_SYSTEM},
                    {"role": "user", "content": json.dumps(record, sort_keys=True, default=str)},
                ],
                "temperature": 0.0,
                "max_tokens": 400,
                "stream": False,
            }
            headers = {"content-type": "application/json"}
            key = _text(self.env.get(route.api_key_env or "")) if route.api_key_env else ""
            if key:
                headers["authorization"] = f"Bearer {key}"
            request = urllib.request.Request(
                f"{route.base_url}/chat/completions", data=json.dumps(body).encode(), method="POST", headers=headers
            )
            try:
                with self.urlopen(request, timeout=self.timeout) as resp:
                    payload = json.loads(resp.read())
                text = ((payload.get("choices") or [{}])[0].get("message") or {}).get("content") or ""
            except (
                urllib.error.URLError,
                TimeoutError,
                OSError,
                ValueError,
                AttributeError,
                IndexError,
                TypeError,
            ) as exc:
                LOGGER.warning("decision judge %s failed: %s", route.model, type(exc).__name__)
                continue
            return route.model, str(text)
        return "", ""


# ---------------------------------------------------------------------------
# The step.
# ---------------------------------------------------------------------------


def resolution_row(q: Question, verdict: Verdict, *, version: str = "") -> dict[str, Any]:
    """The decision row recorded under the question's own loop (it supersedes the question)."""
    escalation = verdict.evidence.get("escalation") if verdict.decision == "escalate" else None
    outcome: dict[str, Any] = {
        "decision": verdict.decision,
        "reason": verdict.reason,
        "by": verdict.by,
        "evidence": {k: v for k, v in verdict.evidence.items() if k != "escalation"},
        "source_question": q.text[:300],
        "source_rule": q.rule,
        "bus_action": (verdict.action or {}).get("action"),
        "bus_action_job": (verdict.action or {}).get("job_id"),
    }
    if escalation:
        outcome.update(
            {
                "escalation": escalation,
                "escalated": True,
                "human": escalation["human"],
                "to": escalation["human"],
                "question": escalation["question"],
                "deadline_at": escalation["deadline_at"],
                "default_action": escalation["default_action"],
            }
        )
    return {
        "loop": q.loop,
        "job_id": q.job_id or None,
        "rule": PREFIX + verdict.rule,
        "action": ACT_ASK if escalation else ACT_DECIDED,
        "tier": "automatic",
        "inputs": {
            "question_id": q.decision_id or None,
            "question_rule": q.rule,
            "evidence_version": version or None,
            "head": q.named_head or None,
        },
        "outcome": outcome,
    }


async def _count_since(conn, sql: str, params: tuple) -> int:
    try:
        rows = await _fetch(conn, sql, params)
        return int(rows[0][0] or 0) if rows else 0
    except Exception:  # noqa: BLE001 - an unreadable count is a spent budget
        return 1 << 30


async def _loop_modes(conn) -> dict[str, str]:
    try:
        return {str(loop): str(mode) for loop, mode in await _fetch(conn, "SELECT loop, mode FROM loop_control")}
    except Exception:  # noqa: BLE001
        return {}


async def _record(conn, row: Mapping[str, Any], *, now: float, mode: str = "live") -> None:
    await _insert_decision(
        conn,
        job_id=row.get("job_id"),
        loop=str(row["loop"]),
        rule=str(row["rule"]),
        action=str(row["action"]),
        tier=str(row.get("tier") or "automatic"),
        mode=mode,
        inputs=row.get("inputs") or {},
        outcome=row.get("outcome") or {},
        timestamp=now,
    )


def classify(
    questions: list[Question],
    facts: Facts,
    *,
    now: float,
    cfg: Config,
    judge: Callable[[Mapping[str, Any]], Any] | None = None,
    llm_budget: int = 0,
    judged_versions: set[str] | None = None,
) -> list[tuple[Question, Verdict, str]]:
    """Decide each question: rules, then the judge within ``llm_budget``; ``pending`` when nothing settles it yet."""
    judged = judged_versions if judged_versions is not None else set()
    out: list[tuple[Question, Verdict, str]] = []
    for q in questions:
        verdict = deterministic(q, facts, now=now, cfg=cfg)
        version = ""
        if verdict is None and q.is_held:
            # the ladder already tried every automatic remedy: a person decides, with the row held meanwhile
            verdict = escalate_verdict(
                q, q.job_id, cfg, now=now, why="ladder_person", reason=q.text, job=facts.jobs.get(q.job_id)
            )
        if verdict is None:
            record = judge_record(q, facts)
            version = evidence_version(record)
            if not cfg.llm:
                verdict = escalate_verdict(
                    q, q.job_id, cfg, now=now, why="llm_off", reason=q.text, job=facts.jobs.get(q.job_id)
                )
            elif judge is not None and llm_budget > 0 and version not in judged:
                llm_budget -= 1
                try:
                    model, text = judge(record)
                except Exception as exc:  # noqa: BLE001 - a failed judge is a retry next tick, never an action
                    LOGGER.warning("decision judge raised: %s", type(exc).__name__)
                    model, text = "", ""
                parsed = parse_verdict(text)
                if parsed is None or not _text(model):
                    verdict = Verdict(
                        "pending",
                        "judge_invalid",
                        "the judge gave no valid verdict; retried next tick",
                        {"judge": model or None},
                    )
                else:
                    judged.add(version)  # one classification per evidence version (a failed call is retried)
                    verdict = from_judge(q, facts, parsed, model=model, now=now, cfg=cfg)
            elif q.action == ACT_PENDING and now - q.created_at > cfg.pending_max_s:
                verdict = escalate_verdict(
                    q, q.job_id, cfg, now=now, why="pending_too_long", reason=q.text, job=facts.jobs.get(q.job_id)
                )
            else:
                verdict = Verdict("pending", "awaiting_judge", "no judge capacity this tick", {"llm": "deferred"})
        out.append((q, verdict, version))
    return out


async def _load_ledger(conn, *, now: float) -> Any:
    """The verify-once ledger for this tick, or ``None`` (``HIVE_VERIFY_ONCE`` off, or the table unreadable)."""
    if not verify_ledger.enabled():
        return None
    try:
        return await verify_ledger.load(conn, now=now)
    except Exception as exc:  # noqa: BLE001 -- an unreadable ledger leaves the decision logic's own rule
        LOGGER.warning("decision logic: verify ledger unreadable, using the per-row rule: %s", exc)
        return None


async def step(
    conn,
    decisions: list[dict[str, Any]],
    rows: list[Mapping[str, Any]],
    *,
    jobs: Iterable[Mapping[str, Any]] | None,
    now: float,
    cfg: Config | None = None,
    judge: Callable[[Mapping[str, Any]], Any] | None = None,
    work_items: Iterable[Mapping[str, Any]] | None = None,
    route_source: Callable[[], Any] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Decide the open questions (oldest first, capped); record each decision; add the bus actions.

    ``decisions`` are the disposition loop's entries of this tick (already through :func:`intake`): its
    in-tick ``decision_pending`` entries are decided too, and replaced by their decision.
    """
    cfg = cfg or config()
    report: dict[str, Any] = {"mode": cfg.mode, "llm": cfg.llm, "decided": 0, "by_decision": {}, "by_rule": {}}
    if cfg.off or jobs is None:
        if jobs is None and not cfg.off:
            report["skipped"] = "jobs_not_read"
        return decisions, report
    stored = await open_questions(conn)
    seen = {q.key() for q in stored}
    in_tick = [
        Question(
            "disposition",
            _text(d.get("job_id")),
            _text(d.get("rule")),
            ACT_PENDING,
            float(now),
            dict(d.get("inputs") or {}),
            dict(d.get("outcome") or {}),
            in_tick=True,
        )
        for d in decisions
        if str(d.get("action") or "") == ACT_PENDING and ("disposition", _text(d.get("job_id"))) not in seen
    ]
    questions = sorted(stored + in_tick, key=lambda q: q.created_at)
    report["open"] = len(questions)
    hour = float(now) - 3600.0
    used = await _count_since(
        conn,
        "SELECT COUNT(*) FROM decisions WHERE rule LIKE ? AND loop != ? AND created_at >= ?",
        (PREFIX + "%", OWN_LOOP, hour),
    )
    llm_used = await _count_since(
        conn,
        "SELECT COUNT(*) FROM decisions WHERE loop = ? AND rule = ? AND created_at >= ?",
        (OWN_LOOP, PREFIX + "llm_call", hour),
    )
    take = max(0, min(cfg.per_tick, cfg.per_hour - used))
    llm_budget = max(0, min(cfg.llm_per_tick, cfg.llm_per_hour - llm_used))
    history = await resolutions(conn, since=float(now) - 30 * 86400.0)
    versions = await _fetch(
        conn,
        "SELECT outcome_json FROM decisions WHERE loop = ? AND rule = ? AND created_at >= ?",
        (OWN_LOOP, PREFIX + "llm_call", float(now) - 86400.0),
    )
    judged = {_loads(raw).get("evidence_version") for (raw,) in versions if _loads(raw).get("valid")} - {None}
    gone = [
        _text(r.get("job_id")) for r in rows if isinstance(r, Mapping) and r.get("closure_reason") == "gone_from_bus"
    ]
    facts = build_facts(
        jobs,
        rows,
        gone=gone,
        work_items=work_items,
        loop_modes=await _loop_modes(conn),
        history=history,
        ledger=await _load_ledger(conn, now=now),
    )
    # skip-only questions (lane B, an escalation inside its deadline) cost no slot
    # a question that needs the judge takes a judge slot; while none is left it gives its tick slot to the
    # questions behind it that a rule settles (the backlog never stalls behind the LLM's hourly cap)
    batch, skipped, deferred, slots = [], 0, 0, llm_budget
    for q in questions:
        if len(batch) >= take:
            break
        quick = deterministic(q, facts, now=now, cfg=cfg)
        if quick is not None and quick.decision == "skip":
            skipped += 1
            report["by_rule"][quick.rule] = report["by_rule"].get(quick.rule, 0) + 1
            continue
        if (
            quick is None
            and cfg.llm
            and not q.is_held
            and not (q.action == ACT_PENDING and now - q.created_at > cfg.pending_max_s)
        ):
            if slots > 0:
                slots -= 1
            elif q.action == ACT_PENDING:
                deferred += 1
                continue
        batch.append(q)
    report["deferred_for_judge"] = deferred
    report["capped"] = max(0, len(questions) - skipped - deferred - len(batch))
    if (
        judge is None
        and cfg.llm
        and llm_budget > 0
        and any(not q.is_held and deterministic(q, facts, now=now, cfg=cfg) is None for q in batch)
    ):
        judge = _default_judge(route_source, facts, now=now, cfg=cfg)
    decided = classify(batch, facts, now=now, cfg=cfg, judge=judge, llm_budget=llm_budget, judged_versions=judged)
    resolved_in_tick: set[str] = set()
    extra: list[dict[str, Any]] = []
    for q, verdict, version in decided:
        report["by_decision"][verdict.decision] = report["by_decision"].get(verdict.decision, 0) + 1
        report["by_rule"][verdict.rule] = report["by_rule"].get(verdict.rule, 0) + 1
        if verdict.by != "deterministic" or verdict.rule == "judge_invalid":
            report["llm_calls"] = report.get("llm_calls", 0) + 1
            if cfg.on:
                await _record(
                    conn,
                    {
                        "loop": OWN_LOOP,
                        "job_id": q.job_id or None,
                        "rule": PREFIX + "llm_call",
                        "action": ACT_DECIDED,
                        "outcome": {
                            "evidence_version": version,
                            "judge": verdict.evidence.get("judge") or verdict.by,
                            "valid": verdict.rule != "judge_invalid",
                        },
                    },
                    now=now,
                    mode="dry_run",
                )
        if not cfg.on:
            continue
        if verdict.decision == "pending":
            if q.action == ACT_ASK and not q.in_tick:
                # a stored question nobody could settle yet is no longer a question: it is pending the judge
                await _record(
                    conn,
                    {
                        "loop": q.loop,
                        "job_id": q.job_id or None,
                        "rule": q.rule,
                        "action": ACT_PENDING,
                        "inputs": q.inputs,
                        "outcome": {**q.outcome, "pending_decision": True, "question": q.text, "why": verdict.rule},
                    },
                    now=now,
                )
                report["pending_recorded"] = report.get("pending_recorded", 0) + 1
            continue
        await _record(conn, resolution_row(q, verdict, version=version), now=now)
        report["decided"] += 1
        if q.in_tick:
            resolved_in_tick.add(q.job_id)
        if verdict.action is not None:
            extra.append(verdict.action)
    if cfg.on:
        await conn.commit()
    kept = [
        d
        for d in decisions
        if not (str(d.get("action") or "") == ACT_PENDING and _text(d.get("job_id")) in resolved_in_tick)
    ]
    report["bus_actions"] = len(extra)
    return kept + extra, report


def _default_judge(route_source, facts: Facts, *, now: float, cfg: Config):
    """The HTTP judge over the reviewer's route pick (``None`` when no route can be dialled)."""
    try:
        routes = route_source() if route_source is not None else []
    except Exception as exc:  # noqa: BLE001 - no routes: the questions stay pending this tick
        LOGGER.warning("decision judge routes not read: %s", exc)
        return None

    def call(record: Mapping[str, Any]) -> tuple[str, str]:
        picked = judge_routes(routes, author=_text(record.get("author_model")), now=now, cfg=cfg)
        if not picked:
            return "", ""
        return HttpJudge(picked)(record)

    return call


# ---------------------------------------------------------------------------
# Offline classification (the dry-run report over live reads).
# ---------------------------------------------------------------------------


def questions_from_listing(listing: Iterable[Mapping[str, Any]]) -> list[Question]:
    """``GET /v1/cp/questions`` rows as :class:`Question` (rule inferred from the text, the endpoint omits it)."""
    out = []
    for row in listing or ():
        text = _text(row.get("question"))
        loop = _text(row.get("owner"))
        rule = "unknown"
        if loop == "verifier" and "exhausted" in text:
            rule = "verification_exhausted"
        elif "attribution trailer" in text:
            rule = "freebuff_lineage"
        elif "refreshes in" in text:
            rule = "merge_train:refresh_cap"
        elif "is not a target of lane" in text:
            rule = "merge_train:base_not_target"
        elif "dead review children" in text:
            rule = "review_attempts_exhausted"
        elif "no matching rule (unknown)" in text:
            rule = "unknown"
        state = re.search(r": state (\w+) for", text)
        out.append(
            Question(
                loop=loop,
                job_id=_text(row.get("job_id")),
                rule=rule,
                action=ACT_ASK,
                created_at=float(row.get("created_at") or 0.0),
                inputs={"state": state.group(1)} if state else {},
                outcome={"question": text, "evidence": row.get("evidence") or {}},
                decision_id=_text(row.get("id")),
            )
        )
    return out
