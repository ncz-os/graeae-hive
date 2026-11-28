"""The escalation ladder: an SLA breach triggers the NEXT automatic remedy, then one typed human question.

Operator 2026-11-14. Until now ``escalated`` on the operator dashboard was a label and nothing more:
``lifecycle.escalate_at`` is ``entered_at + the state's OWNERSHIP timeout`` (``hive/cp/runner.py:_deadlines``) and
``static/dashboard.js`` paints a class ``escalated`` once its oldest row's ``escalate_at`` has passed. Nothing read
that time. ``needs_human`` stayed 0 and no person was named. The owner loops (reviewer, merge train, closure sweep)
keep attempting their own first action every tick; when it does not land, nothing tried anything different.

This module is that missing step, as a loop (``escalation``) built on the sweep kit's pattern. Per class of stuck
row it reads a policy TABLE (``hive/cp/escalation_policy.json``, defaults in :data:`DEFAULT_POLICY`): rung k is due
once the row is ``after_sla * sla_s`` old in its state, and every rung names the EXISTING live actions it may use
(``submit_review`` / ``reroute_review`` on the next healthy route the reviewer loop's own pick offers, a same-branch
``fix_round_same_branch``, the merge train's ``request_refresh``). A rung is bounded (``max_attempts`` executed,
``max_refusals`` handler refusals), spaced (``settle_s``) and counted from the durable ``decisions`` table, so a
restart loses nothing and the ladder restarts only when the row changes state. When every rung is spent or has no
applicable action, ONE typed question (``ask_human``, named owner, the evidence, the rungs tried) goes through the
decision logic exactly like any other loop's question; it is asked once per row per state entry, capped per tick and
per hour, and never for a lane B repository.

The person rung is a DIGEST for a backlog (operator 2026-11-14, lane B): a row that was already past the person window
the first time the live ladder saw it (``person_digest.age_s``, 12 h), and a READY TO MERGE row the merge train is
draining or has blocked for a classified reason, is not a question of its own. All of them go into ONE digest question
per owner (class counts, blocker counts, the oldest ids, where the full list lives), asked once per day under a
digest key, and each covered row is marked ``digested`` so it is never asked individually. Only a NEW row (first seen
younger than that) still gets its own question, under the question caps.

What the loop never does: act on lane B (``bus_client.exclusion_reason``, the same predicate every handler uses),
touch a row another row of its work item holds, open a second question beside an open one, or invent a remedy for a
blocker that has none wired (those wait for the person rung and say so).

Switches: ``HIVE_CP_ESCALATION`` = ``off`` | ``dry_run`` (default) | ``on``. ``dry_run`` records, per row, what
``on`` would do (action ``decided``, ``outcome.would_action``) and never asks. ``on`` emits the real actions; they
still run only when the ``escalation`` loop is ``live``, ``HIVE_CP_ACTOR_URN`` is set and the action is on
``HIVE_CP_LIVE_ACTIONS_ESCALATION`` (the executor's gates: tier, allow-list, lane B, per-job cooldown, hourly
budget). Each handler also refuses unless the switch is ``on``.
"""

from __future__ import annotations

import asyncio
import functools
import hashlib
import inspect
import json
import logging
import math
import os
import re
import unicodedata
import urllib.parse
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from hive.cp import bus_client, live_registry
from hive.cp.loops import WINDOW_SECONDS

LOGGER = logging.getLogger("hive.cp.escalation")

LOOP = "escalation"
MODE_ENV = "HIVE_CP_ESCALATION"
POLICY_ENV = "HIVE_CP_ESCALATION_POLICY"
MODE_OFF, MODE_DRY_RUN, MODE_ON = "off", "dry_run", "on"
DEFAULT_POLICY_PATH = Path(__file__).with_name("escalation_policy.json")

#: env overrides of the policy's caps (read at decide time; the policy file is the default)
CAP_ENVS = {
    "per_tick": "HIVE_CP_ESCALATION_MAX_PER_TICK",
    "per_hour": "HIVE_CP_ESCALATION_MAX_PER_HOUR",
    "per_repo_per_tick": "HIVE_CP_ESCALATION_MAX_PER_REPO",
    "questions_per_tick": "HIVE_CP_ESCALATION_QUESTIONS_PER_TICK",
    "questions_per_hour": "HIVE_CP_ESCALATION_QUESTIONS_PER_HOUR",
}

RULE_PREFIX = "escalation:"
RULE_SUMMARY = "escalation:summary"
RULE_DIGEST = "escalation:digest"
ACT_ASK = "ask_human"
ACT_DECIDED = "decided"
ACT_SUBMIT_REVIEW = "submit_review"
ACT_REROUTE_REVIEW = "reroute_review"
ACT_FIX_ROUND = "fix_round_same_branch"
ACT_REFRESH = "request_refresh"
#: the actions a rung may name; each has an adapter below and a handler registered for the loop
RUNG_ACTIONS = frozenset({ACT_SUBMIT_REVIEW, ACT_FIX_ROUND, ACT_REFRESH})
EXECUTABLE = (ACT_SUBMIT_REVIEW, ACT_REROUTE_REVIEW, ACT_FIX_ROUND, ACT_REFRESH)

#: how far back the ladder reads its own decisions (a row older than this restarts at rung 1)
HISTORY_WINDOW_S = 14 * 86400.0
HISTORY_LIMIT = 50000
HOUR_S = 3600.0
#: bus statuses of a review/fix child that is running or about to
LIVE_CHILD_STATUSES = frozenset({"queued", "offered", "claimed", "running"})
REPORT_PREFIXES = ("review:", "verify:", "triage:")
#: a refusal the EXECUTOR recorded that says NOTHING about the rung: the switch is not ``on`` (nothing was tried),
#: the row is in a cooldown or the hour's budget is spent (transient: the same call is fine next hour), lane B
TRANSIENT_REFUSALS = (
    "escalation_",
    "cooldown",
    "fail_cooldown",
    "already_called",
    "budget_exhausted",
    "no_job_id",
    "mode_override",
    "lane_b",
)
#: a gate that will refuse the same call again (the allow-list does not name the action, no handler, the tier):
#: it counts as a failed try, so a row whose action can never run still reaches the person rung
PERSISTENT_GATES = ("tier:", "action_not_allowed", "action_not_executable")
CHANGES_WORDS = frozenset({"request_changes", "changes_requested", "blocked", "reject", "rejected"})

#: the built-in policy: identical to ``escalation_policy.json`` (a test pins them equal), used when the file is
#: absent or invalid so a broken file never leaves the loop deciding on nothing
DEFAULT_POLICY: dict[str, Any] = {
    "version": 1,
    "caps": {
        "per_tick": 5,
        "per_hour": 20,
        "per_repo_per_tick": 2,
        "questions_per_tick": 2,
        "questions_per_hour": 6,
        "strong_min": 0.8,
        "retry_s": 3900,
    },
    "person_digest": {
        "age_s": 43200,
        "top": 10,
        "refresh_s": 86400,
        "merge_active_s": 3600,
        "blocker_classes": ["conflict", "draining", "hold", "suite_red", "suite_unknown", "target_mismatch"],
    },
    "classes": {
        "waiting_for_review": {
            "label": "WAITING FOR REVIEW",
            "triage_class": "new",
            "states": ["awaiting_review"],
            "sla_s": 10800,
            "human": "orchestrator",
            "rungs": [
                {
                    "rung": 1,
                    "after_sla": 1.0,
                    "settle_s": 0,
                    "max_attempts": 1,
                    "max_refusals": 2,
                    "options": [{"action": "submit_review"}],
                },
                {
                    "rung": 2,
                    "after_sla": 2.0,
                    "settle_s": 3600,
                    "max_attempts": 1,
                    "max_refusals": 2,
                    "options": [{"action": "submit_review", "params": {"fresh_family": True, "strong_only": True}}],
                },
            ],
            "human_rung": {"rung": 3, "after_sla": 4.0, "settle_s": 7200},
        },
        "review_again": {
            "label": "REVIEW AGAIN",
            "triage_class": "re_review",
            "states": ["stale_approval"],
            "sla_s": 7200,
            "human": "orchestrator",
            "rungs": [
                {
                    "rung": 1,
                    "after_sla": 1.0,
                    "settle_s": 0,
                    "max_attempts": 1,
                    "max_refusals": 2,
                    "options": [{"action": "submit_review", "params": {"fresh_family": True}}],
                },
                {
                    "rung": 2,
                    "after_sla": 2.0,
                    "settle_s": 3600,
                    "max_attempts": 1,
                    "max_refusals": 2,
                    "options": [{"action": "submit_review", "params": {"fresh_family": True, "strong_only": True}}],
                },
            ],
            "human_rung": {"rung": 3, "after_sla": 4.0, "settle_s": 7200},
        },
        "fix_in_progress": {
            "label": "FIX IN PROGRESS",
            "triage_class": "code_change",
            "states": ["review_changes_requested"],
            "sla_s": 7200,
            "human": "orchestrator",
            "rungs": [
                {
                    "rung": 1,
                    "after_sla": 1.0,
                    "settle_s": 0,
                    "max_attempts": 1,
                    "max_refusals": 2,
                    "options": [
                        {"action": "fix_round_same_branch"},
                        {"action": "submit_review", "params": {"strong_only": True}},
                    ],
                },
                {
                    "rung": 2,
                    "after_sla": 2.0,
                    "settle_s": 3600,
                    "max_attempts": 1,
                    "max_refusals": 2,
                    "options": [
                        {"action": "fix_round_same_branch"},
                        {"action": "submit_review", "params": {"fresh_family": True, "strong_only": True}},
                    ],
                },
            ],
            "human_rung": {"rung": 3, "after_sla": 4.0, "settle_s": 7200},
        },
        "ready_to_merge": {
            "label": "READY TO MERGE",
            "triage_class": "merge_ready",
            "states": ["merge_ready"],
            "sla_s": 3600,
            "human": "orchestrator",
            "rungs": [
                {
                    "rung": 1,
                    "after_sla": 1.0,
                    "settle_s": 0,
                    "max_attempts": 1,
                    "max_refusals": 2,
                    "options": [
                        {"action": "request_refresh", "when": ["conflict"]},
                        {
                            "action": "submit_review",
                            "when": ["needs_approval"],
                            "params": {"floor": True, "strong_only": True},
                        },
                    ],
                },
                {
                    "rung": 2,
                    "after_sla": 2.0,
                    "settle_s": 3600,
                    "max_attempts": 1,
                    "max_refusals": 2,
                    "options": [
                        {
                            "action": "submit_review",
                            "when": ["needs_approval"],
                            "params": {"floor": True, "strong_only": True, "fresh_family": True},
                        }
                    ],
                },
            ],
            "human_rung": {"rung": 3, "after_sla": 4.0, "settle_s": 7200},
        },
    },
}


# ---------------------------------------------------------------------------
# The policy: data.
# ---------------------------------------------------------------------------


class PolicyError(ValueError):
    """The policy table is not valid."""


#: what the policy may name: a typo would otherwise silently disable a class or an option (review 2026-11-14)
KNOWN_CAPS = frozenset(
    {"per_tick", "per_hour", "per_repo_per_tick", "questions_per_tick", "questions_per_hour", "strong_min", "retry_s"}
)
KNOWN_PARAMS = frozenset({"fresh_family", "strong_only", "floor"})
#: the merge_ready blocker classes ``supersede.classify_merge_block`` answers with
BLOCKER_CLASSES = frozenset(
    {"conflict", "target_mismatch", "suite_red", "suite_unknown", "needs_approval", "unclassified"}
)
#: what the merge train's state can add to those: a row the train is actively draining, a row it holds
TRAIN_STATES = frozenset({"draining", "hold"})
KNOWN_DIGEST = frozenset({"age_s", "top", "refresh_s", "merge_active_s", "blocker_classes"})


@dataclass(frozen=True)
class PersonDigest:
    """When the person rung is a digest instead of a question per row (lane B decision 2026-11-14).

    ``age_s``: a row whose age at the live ladder's FIRST sight is at least this is backlog, not news. ``top``: the
    oldest rows the question names. ``refresh_s``: a digest is refreshed with new rows at most this often.
    ``merge_active_s``: a merge train attempt this recent means the train is draining the row.
    ``blocker_classes``: the READY TO MERGE blockers (and train states) that are a digest member, never a question.
    """

    age_s: float = 43200.0
    top: int = 10
    refresh_s: float = 86400.0
    merge_active_s: float = 3600.0
    blocker_classes: frozenset[str] = frozenset(
        {"conflict", "draining", "hold", "suite_red", "suite_unknown", "target_mismatch"}
    )


@dataclass(frozen=True)
class Option:
    action: str
    when: tuple[str, ...] = ()
    params: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class Rung:
    n: int
    after_sla: float
    settle_s: float
    max_attempts: int
    max_refusals: int
    options: tuple[Option, ...]


@dataclass(frozen=True)
class ClassPolicy:
    name: str
    label: str
    triage_class: str
    states: tuple[str, ...]
    sla_s: float
    human: str
    rungs: tuple[Rung, ...]
    human_n: int
    human_after_sla: float
    human_settle_s: float


@dataclass(frozen=True)
class Policy:
    classes: Mapping[str, ClassPolicy]
    caps: Mapping[str, float]
    digest: str
    person_digest: PersonDigest = field(default_factory=PersonDigest)

    def class_of_state(self, state: str) -> ClassPolicy | None:
        for cp in self.classes.values():
            if state in cp.states:
                return cp
        return None


def _num(value: Any, what: str, *, minimum: float = 0.0) -> float:
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)  # JSON allows NaN / Infinity: "nan < 1" is False, so a NaN would pass
        or value < minimum
    ):
        raise PolicyError(f"{what} must be a number >= {minimum}, got {value!r}")
    return float(value)


def _parse_person_digest(raw: Any) -> PersonDigest:
    if raw is None:
        return PersonDigest()
    if not isinstance(raw, Mapping):
        raise PolicyError("person_digest is not an object")
    unknown = sorted(set(raw) - KNOWN_DIGEST)
    if unknown:
        raise PolicyError(f"unknown person_digest key {unknown}")
    base = PersonDigest()
    blockers = raw.get("blocker_classes", sorted(base.blocker_classes))
    if not isinstance(blockers, (list, tuple)) or not all(isinstance(b, str) for b in blockers):
        raise PolicyError("person_digest.blocker_classes must be a list of names")
    bad = sorted(set(blockers) - BLOCKER_CLASSES - TRAIN_STATES)
    if bad:
        raise PolicyError(f"person_digest.blocker_classes: unknown blocker {bad}")
    top = _num(raw.get("top", base.top), "person_digest.top", minimum=1.0)
    return PersonDigest(
        age_s=_num(raw.get("age_s", base.age_s), "person_digest.age_s", minimum=1.0),
        top=min(int(top), 50),
        refresh_s=_num(raw.get("refresh_s", base.refresh_s), "person_digest.refresh_s", minimum=1.0),
        merge_active_s=_num(raw.get("merge_active_s", base.merge_active_s), "person_digest.merge_active_s"),
        blocker_classes=frozenset(blockers),
    )


def parse_policy(raw: Mapping[str, Any]) -> Policy:
    """Validate a policy table; raises :class:`PolicyError` (the loader falls back to the defaults)."""
    if not isinstance(raw, Mapping) or raw.get("version") != 1:
        raise PolicyError("policy version must be 1")
    from hive.core.triage_view import CATEGORIES
    from hive.cp.lifecycle import LIFECYCLE_STATES

    unknown = sorted(set(raw.get("caps") or {}) - KNOWN_CAPS)
    if unknown:
        raise PolicyError(f"unknown cap {unknown}")
    caps = {k: _num(v, f"caps.{k}") for k, v in (raw.get("caps") or {}).items()}
    person_digest = _parse_person_digest(raw.get("person_digest"))
    classes: dict[str, ClassPolicy] = {}
    seen_states: set[str] = set()
    for name, body in (raw.get("classes") or {}).items():
        if not isinstance(body, Mapping):
            raise PolicyError(f"class {name} is not an object")
        states = tuple(str(s) for s in body.get("states") or ())
        bad_states = sorted(set(states) - set(LIFECYCLE_STATES))
        if bad_states:
            raise PolicyError(f"class {name}: unknown state {bad_states}")
        triage = str(body.get("triage_class") or "")
        if triage and triage not in {c["key"] for c in CATEGORIES}:
            raise PolicyError(f"class {name}: unknown triage class {triage!r}")
        if not states or seen_states & set(states):
            raise PolicyError(f"class {name}: states missing or already claimed by another class")
        seen_states |= set(states)
        rungs = []
        last_after = 0.0
        for item in body.get("rungs") or ():
            options = []
            for opt in item.get("options") or ():
                action = str(opt.get("action") or "")
                if action not in RUNG_ACTIONS:
                    raise PolicyError(f"class {name}: rung action {action!r} has no adapter")
                when = tuple(str(w) for w in opt.get("when") or ())
                if set(when) - BLOCKER_CLASSES:
                    raise PolicyError(f"class {name}: unknown blocker {sorted(set(when) - BLOCKER_CLASSES)}")
                params = dict(opt.get("params") or {})
                if set(params) - KNOWN_PARAMS:
                    raise PolicyError(f"class {name}: unknown param {sorted(set(params) - KNOWN_PARAMS)}")
                options.append(Option(action, when, params))
            if not options:
                raise PolicyError(f"class {name}: rung {item.get('rung')} has no option")
            after = _num(item.get("after_sla"), f"{name}.after_sla")
            if after < last_after:
                raise PolicyError(f"class {name}: rungs must not get earlier")
            last_after = after
            rungs.append(
                Rung(
                    int(item.get("rung") or len(rungs) + 1),
                    after,
                    _num(item.get("settle_s", 0), f"{name}.settle_s"),
                    max(1, int(_num(item.get("max_attempts", 1), f"{name}.max_attempts"))),
                    max(1, int(_num(item.get("max_refusals", 2), f"{name}.max_refusals"))),
                    tuple(options),
                )
            )
        if [r.n for r in rungs] != list(range(1, len(rungs) + 1)):
            raise PolicyError(f"class {name}: rungs must be numbered 1..n in order")
        human = body.get("human_rung") or {}
        human_after = _num(human.get("after_sla"), f"{name}.human_rung.after_sla")
        if human_after < last_after:
            raise PolicyError(f"class {name}: the person rung must come last")
        classes[str(name)] = ClassPolicy(
            name=str(name),
            label=str(body.get("label") or name),
            triage_class=str(body.get("triage_class") or ""),
            states=states,
            sla_s=_num(body.get("sla_s"), f"{name}.sla_s", minimum=1.0),
            human=str(body.get("human") or "orchestrator"),
            rungs=tuple(rungs),
            human_n=int(human.get("rung") or len(rungs) + 1),
            human_after_sla=human_after,
            human_settle_s=_num(human.get("settle_s", 0), f"{name}.human_rung.settle_s"),
        )
    digest = hashlib.sha256(json.dumps(raw, sort_keys=True, separators=(",", ":")).encode()).hexdigest()[:12]
    return Policy(classes=classes, caps=caps, digest=digest, person_digest=person_digest)


_POLICY_ERRORS_LOGGED: set[str] = set()


def load_policy(env: Mapping[str, str] | None = None) -> tuple[Policy, str]:
    """``(policy, error)``: the file named by ``HIVE_CP_ESCALATION_POLICY``, else the packaged one, else defaults.

    A file that cannot be read or does not validate yields the built-in defaults and the reason, which the
    tick's summary records; the loop is never left without a table.
    """
    source = os.environ if env is None else env
    path = Path(str(source.get(POLICY_ENV) or "").strip() or DEFAULT_POLICY_PATH)
    try:
        return parse_policy(json.loads(path.read_text(encoding="utf-8"))), ""
    except (OSError, ValueError) as exc:
        reason = f"{path}: {type(exc).__name__}: {exc}"[:300]
        if reason not in _POLICY_ERRORS_LOGGED:
            _POLICY_ERRORS_LOGGED.add(reason)
            LOGGER.error("escalation policy invalid, the built-in defaults are in force: %s", reason)
        return parse_policy(DEFAULT_POLICY), reason


def mode(env: Mapping[str, str] | None = None) -> str:
    raw = str((os.environ if env is None else env).get(MODE_ENV) or "").strip().lower()
    return raw if raw in (MODE_OFF, MODE_ON) else MODE_DRY_RUN


def cap(policy: Policy, name: str, env: Mapping[str, str] | None = None) -> int:
    source = os.environ if env is None else env
    try:
        value = int(str(source.get(CAP_ENVS[name]) or "").strip())
        if value >= 0:
            return value
    except ValueError:
        pass
    return int(policy.caps.get(name, 0))


# ---------------------------------------------------------------------------
# History: what the ladder already did, from its own durable decisions.
# ---------------------------------------------------------------------------


@dataclass
class RowHistory:
    """What the ladder did for one row since it entered its current state.

    ``executed`` / ``refused`` / ``asked`` are LIVE facts. ``refused`` counts every try that did not execute and
    that says something about the rung (a failed call, a handler refusal, a persistent gate refusal); each try
    is spaced by :func:`retry_s`, longer than the recorder's hourly dedupe, so every try is recorded and counted.
    The ``sim_*`` fields are the SIMULATED attempts of a ``dry_run`` pass (the would-records): ``dry_run`` walks the
    ladder with them, the live ladder never sees them (:meth:`for_mode`).
    """

    executed: Counter = field(default_factory=Counter)  # rung -> live attempts that went out
    refused: Counter = field(default_factory=Counter)  # rung -> failed or refused tries
    last_exec_at: float = 0.0
    last_fail_at: dict[int, float] = field(default_factory=dict)  # rung -> its newest failed try
    asked: bool = False
    routes: set[str] = field(default_factory=set)  # routes an executed review went to
    families: set[str] = field(default_factory=set)
    fix_rounds: set[tuple[str, int]] = field(default_factory=set)  # (head12, round) executed
    last: dict[str, Any] | None = None  # the newest escalation decision (any mode), summarised
    sim_executed: Counter = field(default_factory=Counter)
    sim_last_at: float = 0.0
    sim_asked: bool = False
    sim_routes: set[str] = field(default_factory=set)
    sim_families: set[str] = field(default_factory=set)
    sim_fix_rounds: set[tuple[str, int]] = field(default_factory=set)
    #: the digest key that covers this row (a real, asked digest); ``sim_digested`` = a dry_run would-digest
    digested: str = ""
    sim_digested: str = ""
    #: the live ladder's FIRST sight of the row in this state entry: when, how old the row was, in which mode
    #: (a dry_run stamp is replaced by the first ``on`` tick: the flip is the moment that decides backlog vs news)
    first_seen_at: float = 0.0
    first_age_s: float | None = None
    first_mode: str = ""

    def note_last(self, at: float, rung: int, action: str, klass: str, would: bool, mode_: str) -> None:
        if self.last is None or at >= self.last["at"]:
            self.last = {"at": at, "rung": rung, "action": action, "class": klass, "would": would, "mode": mode_}

    def for_mode(self, mode_: str) -> RowHistory:
        """The history a pass in ``mode_`` decides on: ``on`` sees live facts only, ``dry_run`` adds its simulation."""
        if mode_ == MODE_ON:
            return self
        merged = RowHistory(
            executed=self.executed + self.sim_executed,
            refused=Counter(self.refused),
            last_exec_at=max(self.last_exec_at, self.sim_last_at),
            last_fail_at=dict(self.last_fail_at),
            asked=self.asked or self.sim_asked,
            routes=self.routes | self.sim_routes,
            families=self.families | self.sim_families,
            fix_rounds=self.fix_rounds | self.sim_fix_rounds,
            last=self.last,
            sim_executed=self.sim_executed,
            sim_last_at=self.sim_last_at,
            sim_asked=self.sim_asked,
            digested=self.digested or self.sim_digested,
            sim_digested=self.sim_digested,
            first_seen_at=self.first_seen_at,
            first_age_s=self.first_age_s,
            first_mode=self.first_mode,
        )
        return merged

    def to_json(self) -> dict[str, Any]:
        """The live facts, for the ledger that outlives the decisions prune."""
        return {
            "executed": {str(k): v for k, v in self.executed.items()},
            "refused": {str(k): v for k, v in self.refused.items()},
            "last_exec_at": self.last_exec_at,
            "last_fail_at": {str(k): v for k, v in self.last_fail_at.items()},
            "asked": self.asked,
            "routes": sorted(self.routes),
            "families": sorted(self.families),
            "fix_rounds": sorted([h, n] for h, n in self.fix_rounds),
            **({"digested": self.digested} if self.digested else {}),
            **(
                {"first_seen_at": self.first_seen_at, "first_age_s": self.first_age_s, "first_mode": self.first_mode}
                if self.first_seen_at
                else {}
            ),
        }

    def absorb(self, saved: Mapping[str, Any]) -> None:
        """Merge a ledger record of the SAME state entry into this history (the larger fact wins)."""
        for name in ("executed", "refused"):
            counter = getattr(self, name)
            for rung, count in (saved.get(name) or {}).items():
                counter[int(rung)] = max(counter[int(rung)], int(count))
        self.last_exec_at = max(self.last_exec_at, float(saved.get("last_exec_at") or 0.0))
        for rung, at in (saved.get("last_fail_at") or {}).items():
            self.last_fail_at[int(rung)] = max(self.last_fail_at.get(int(rung), 0.0), float(at))
        self.asked = self.asked or bool(saved.get("asked"))
        self.routes |= set(saved.get("routes") or ())
        self.families |= set(saved.get("families") or ())
        self.fix_rounds |= {(str(h), int(n)) for h, n in saved.get("fix_rounds") or ()}
        self.digested = self.digested or str(saved.get("digested") or "")
        if saved.get("first_seen_at") and not self.first_seen_at:
            self.first_seen_at = float(saved["first_seen_at"])
            self.first_age_s = float(saved.get("first_age_s") or 0.0)
            self.first_mode = str(saved.get("first_mode") or "")

    def stamp_first_sight(self, now: float, entered_at: float, mode_: str) -> None:
        """Record the first sight of the row (age then, and the mode); the first ``on`` tick replaces a dry_run stamp."""
        if self.first_seen_at and not (mode_ == MODE_ON and self.first_mode != MODE_ON):
            return
        self.first_seen_at = float(now)
        self.first_age_s = max(float(now) - float(entered_at), 0.0)
        self.first_mode = mode_


def _loads(raw: Any) -> dict[str, Any]:
    if isinstance(raw, Mapping):
        return dict(raw)
    try:
        value = json.loads(raw or "{}")
    except (TypeError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}


def _counts_against_rung(reason: Any) -> bool:
    """Whether a recorded refusal is a failed try of the rung (a handler's, or a gate that will not change)."""
    text = str(reason or "")
    return bool(text) and not text.startswith(TRANSIENT_REFUSALS)


def retry_s(policy: Policy) -> float:
    """The wait after a failed try: the policy's, and always longer than the recorder's hourly dedupe window.

    The recorder keeps ONE row per ``(job, rule, action)`` per hour, so a second refusal inside that hour is not
    written, the count stays at one and the handler runs again every tick. A retry spaced past the window is
    recorded, counted, and called at most once an hour per row.
    """
    return max(float(policy.caps.get("retry_s", 0.0)), WINDOW_SECONDS + 60.0)


def fold_history(decisions: Iterable[Mapping[str, Any]], entered_at: Mapping[str, float]) -> dict[str, RowHistory]:
    """Per row, the ladder's own decisions made since the row entered its state (a state change restarts it)."""
    out: dict[str, RowHistory] = {}
    for d in sorted(decisions, key=lambda x: float(x.get("created_at") or 0.0)):
        if not str(d.get("rule") or "").startswith(RULE_PREFIX):
            continue
        outcome = d.get("outcome") if isinstance(d.get("outcome"), Mapping) else _loads(d.get("outcome"))
        inputs = d.get("inputs") if isinstance(d.get("inputs"), Mapping) else _loads(d.get("inputs"))
        info = outcome.get("ladder") if isinstance(outcome.get("ladder"), Mapping) else None
        if not info:
            continue
        row = str(info.get("row") or d.get("job_id") or "")
        at = float(d.get("created_at") or 0.0)
        if not row or row not in entered_at or at < float(entered_at[row]):
            continue
        hist = out.setdefault(row, RowHistory())
        rung = int(info.get("rung") or 0)
        action = str(info.get("action") or d.get("action") or "")
        would = bool(info.get("would"))
        hist.note_last(at, rung, action, str(info.get("class") or ""), would, str(d.get("mode") or ""))
        asked = action == ACT_ASK  # the person record, whatever the decision logic's intake made of its action
        live = str(d.get("mode")) == "live" and outcome.get("executed") is True
        failed = outcome.get("executed") is False and bool(outcome.get("error"))
        refusal = outcome.get("live_refused")
        if asked:
            if would:
                hist.sim_asked = True
            else:
                hist.asked = True
        elif would or not (live or failed or refusal):
            # a would-record, or a real action recorded by a loop that was not live (no executor answer): simulated
            hist.sim_executed[rung] += 1
            hist.sim_last_at = max(hist.sim_last_at, at)
            _note_route(hist.sim_routes, hist.sim_families, hist.sim_fix_rounds, action, inputs)
        elif live:
            hist.executed[rung] += 1
            hist.last_exec_at = max(hist.last_exec_at, at)
            _note_route(hist.routes, hist.families, hist.fix_rounds, action, inputs)
        elif failed or _counts_against_rung(refusal):
            hist.refused[rung] += 1
            hist.last_fail_at[rung] = max(hist.last_fail_at.get(rung, 0.0), at)
    return out


@dataclass
class DigestSide:
    """What the digests asked so far say, per owner: the newest sequence number, when, and the rows they cover."""

    seq: dict[str, int] = field(default_factory=dict)
    last: dict[str, float] = field(default_factory=dict)
    #: owner -> job id -> the ``entered_at`` of the state entry the digest covered (a new entry is a new row)
    covered: dict[str, dict[str, float]] = field(default_factory=dict)

    def note(self, owner: str, seq: int, at: float, covered: Mapping[str, float]) -> None:
        self.seq[owner] = max(self.seq.get(owner, 0), int(seq))
        self.last[owner] = max(self.last.get(owner, 0.0), float(at))
        self.covered.setdefault(owner, {}).update({k: float(v) for k, v in covered.items()})

    def merged(self, other: DigestSide) -> DigestSide:
        out = DigestSide({**self.seq}, {**self.last}, {o: dict(c) for o, c in self.covered.items()})
        for owner in set(other.seq) | set(other.last) | set(other.covered):
            out.note(owner, other.seq.get(owner, 0), other.last.get(owner, 0.0), other.covered.get(owner, {}))
        return out


@dataclass
class DigestFacts:
    """The digests the decisions record: ``real`` (a question was asked) and ``sim`` (a dry_run would-record)."""

    real: DigestSide = field(default_factory=DigestSide)
    sim: DigestSide = field(default_factory=DigestSide)

    def for_mode(self, mode_: str) -> DigestSide:
        """A ``dry_run`` pass sees both; ``on`` only the real ones (a simulation never keeps the live digest away)."""
        return self.real if mode_ == MODE_ON else self.real.merged(self.sim)


def digest_key_for(owner: str, seq: int) -> str:
    """``digest:<owner>:<n>``: a stable id per owner, not a function of the date or the policy digest."""
    return f"digest:{owner}:{int(seq)}"


_DIGEST_KEY_RE = re.compile(r"^digest:(.+):(\d+)$")


def parse_digest_key(key: Any) -> tuple[str, int] | None:
    found = _DIGEST_KEY_RE.match(str(key or ""))
    return (found.group(1), int(found.group(2))) if found else None


def fold_digests(
    decisions: Iterable[Mapping[str, Any]], entered: Mapping[str, float], history: dict[str, RowHistory]
) -> DigestFacts:
    """Mark the rows each recorded digest covers, and answer what the digests say per owner.

    A digest covers the rows it lists that are still in the state entry they were in when it was recorded. The
    decision (the question) is the source of truth, so a tick that finds the question but not its ledger entry (the
    write failed) re-derives the covered set from it and the next ledger write completes the marking.
    """
    facts = DigestFacts()
    for d in sorted(decisions, key=lambda x: float(x.get("created_at") or 0.0)):
        if d.get("rule") != RULE_DIGEST:
            continue
        outcome = d.get("outcome") if isinstance(d.get("outcome"), Mapping) else _loads(d.get("outcome"))
        info = outcome.get("ladder") if isinstance(outcome.get("ladder"), Mapping) else {}
        body = outcome.get("digest") if isinstance(outcome.get("digest"), Mapping) else {}
        key = str(body.get("key") or info.get("digest") or d.get("job_id") or "")
        parsed = parse_digest_key(key)
        if not parsed:
            continue  # a key this version did not mint (the date-keyed one of the first revision): no standing claim
        at = float(d.get("created_at") or 0.0)
        would = bool(info.get("would"))
        covered: dict[str, float] = {}
        listed = body.get("ids") if isinstance(body.get("ids"), list) else body.get("rows") or ()
        for item in listed:
            job = str(item.get("job") or "") if isinstance(item, Mapping) else str(item or "")
            if job in entered and at >= float(entered[job]):
                covered[job] = float(entered[job])
                hist = history.setdefault(job, RowHistory())
                if would:
                    hist.sim_digested = key
                else:
                    hist.digested = key
        (facts.sim if would else facts.real).note(parsed[0], parsed[1], at, covered)
    return facts


DIGEST_LEDGER_PREFIX = "digest-owner:"
#: a covered row that is no candidate any more is remembered this long (it can come back: an open question lifted)
DIGEST_COVERED_KEEP_S = 30 * 86400.0


def digest_covered_hash(covered: Mapping[str, float]) -> str:
    blob = json.dumps(sorted((k, round(float(v), 3)) for k, v in covered.items()), separators=(",", ":"))
    return hashlib.sha256(blob.encode()).hexdigest()[:16]


async def sync_digest_ledger(
    conn: Any, facts: DigestFacts, entered: Mapping[str, float], *, now: float, mode_: str
) -> DigestSide:
    """Merge the per-owner digest ledger (``escalation_ledger``, ``digest-owner:<owner>``) with the recorded digests.

    The ledger row of an owner keeps the sequence number, when the last digest was asked and the UNION of every
    row any digest covered (``{job: [entered_at, last seen day]}``), so the covered set outlives the decisions
    prune. It is written from the real digests only. A store that cannot be read or written leaves the answer as the
    decisions give it: the question is re-derived from its own record on the next tick, never asked twice.
    """
    side = facts.for_mode(mode_)
    try:
        await conn.execute(LEDGER_DDL)
        cursor = await conn.execute(
            "SELECT job_id, state_json FROM escalation_ledger WHERE job_id LIKE ?", (DIGEST_LEDGER_PREFIX + "%",)
        )
        fetched = cursor.fetchall()
        if inspect.isawaitable(fetched):
            fetched = await fetched
        saved: dict[str, dict[str, Any]] = {
            str(j)[len(DIGEST_LEDGER_PREFIX) :]: _loads(raw) for j, raw in fetched or ()
        }
        day = float(int(now // 86400) * 86400)
        owners = set(saved) | set(facts.real.seq) | set(facts.real.covered)
        stored = DigestSide()
        for owner in sorted(owners):
            state = saved.get(owner) or {}
            covered: dict[str, list[float]] = {}
            for job, pair in (state.get("covered") or {}).items():
                try:
                    at, seen = float(pair[0]), float(pair[1])
                except (TypeError, ValueError, IndexError, KeyError):
                    LOGGER.warning("escalation: digest ledger entry %s/%s skipped", owner, job)
                    continue
                if job in entered and abs(float(entered[job]) - at) > 1e-6:
                    continue  # the row re-entered its state: a new row
                if job not in entered and float(now) - seen > DIGEST_COVERED_KEEP_S:
                    continue
                covered[str(job)] = [at, seen]
            for job, at in facts.real.covered.get(owner, {}).items():
                covered.setdefault(job, [at, day])
            for job in covered:
                if job in entered:
                    covered[job][1] = day
            try:
                seq = max(int(state.get("seq") or 0), facts.real.seq.get(owner, 0))
                asked = max(float(state.get("asked_at") or 0.0), facts.real.last.get(owner, 0.0))
            except (TypeError, ValueError):
                seq, asked = facts.real.seq.get(owner, 0), facts.real.last.get(owner, 0.0)
            body = {
                "owner": owner,
                "seq": seq,
                "key": digest_key_for(owner, seq) if seq else "",
                "asked_at": asked,
                "covered": covered,
                "covered_hash": digest_covered_hash({k: v[0] for k, v in covered.items()}),
            }
            await _write_digest_ledger(conn, owner, body, state, now)
            stored.note(owner, seq, asked, {k: v[0] for k, v in covered.items()})
        return stored if mode_ == MODE_ON else stored.merged(facts.sim)
    except Exception as exc:  # noqa: BLE001 - no ledger: the decisions' own record stands
        LOGGER.warning("escalation: digest ledger not synced: %s: %s", type(exc).__name__, exc)
        return side


async def _write_digest_ledger(
    conn: Any, owner: str, body: dict[str, Any], state: Mapping[str, Any], now: float
) -> None:
    if state and json.dumps(state, sort_keys=True) == json.dumps(body, sort_keys=True):
        return
    await conn.execute(
        "INSERT INTO escalation_ledger (job_id, entered_at, state_json, updated_at) VALUES (?, 0, ?, ?) "
        "ON CONFLICT(job_id) DO UPDATE SET state_json = excluded.state_json, updated_at = excluded.updated_at",
        (DIGEST_LEDGER_PREFIX + owner, json.dumps(body, sort_keys=True), float(now)),
    )


def _note_route(routes: set, families: set, fix_rounds: set, action: str, inputs: Mapping[str, Any]) -> None:
    if inputs.get("route"):
        routes.add(str(inputs["route"]))
    if inputs.get("route_family"):
        families.add(str(inputs["route_family"]))
    if action == ACT_FIX_ROUND:
        fix_rounds.add((str(inputs.get("delivered_head") or "")[:12], int(inputs.get("next_round") or 0)))


def hour_counts(decisions: Iterable[Mapping[str, Any]], now: float) -> dict[str, int]:
    """The ladder's own live actions and questions of the last hour (the budgets' use).

    A question is counted once: the ladder's ``escalation:*`` record. The decision logic's resolution row for it
    is recorded under the same loop (rule ``decision_logic:*``) and is not another question.
    """
    since = float(now) - HOUR_S
    actions = questions = 0
    for d in decisions:
        if not str(d.get("rule") or "").startswith(RULE_PREFIX) or float(d.get("created_at") or 0.0) < since:
            continue
        if d.get("rule") == RULE_DIGEST:
            continue  # one digest a day is not one of the individual questions the hourly cap counts
        outcome = d.get("outcome") if isinstance(d.get("outcome"), Mapping) else {}
        if str(d.get("action")) in (ACT_ASK, "decision_pending"):
            questions += 0 if (outcome.get("ladder") or {}).get("would") else 1
        elif d.get("mode") == "live" and outcome.get("executed") is True:
            actions += 1
    return {"actions": actions, "questions": questions}


LEDGER_DDL = (
    "CREATE TABLE IF NOT EXISTS escalation_ledger ("
    " job_id TEXT PRIMARY KEY, entered_at REAL NOT NULL, state_json TEXT NOT NULL, updated_at REAL NOT NULL)"
)
#: a ledger row of a job that is no longer a candidate is kept this long (a row can come back), then dropped
LEDGER_KEEP_S = 30 * 86400.0


async def sync_ledger(
    conn: Any, history: dict[str, RowHistory], entered: Mapping[str, float], *, now: float, mode_: str = MODE_DRY_RUN
) -> dict[str, RowHistory]:
    """Merge the ladder's durable progress into ``history`` and write it back.

    The decisions table is pruned (default 7 days) and a row stuck past that lost its history: rung 1 fired again
    and the person was asked again. The ledger keeps the LIVE facts per row for the state entry they belong to
    (a new ``entered_at`` starts over), refreshed from the decisions every tick, so a prune never re-fires a rung.
    It also keeps the FIRST SIGHT of every candidate row (when, how old the row was, in which mode): the digest
    rule needs it to tell the backlog the ladder met on its first live tick from a row that became stuck since.
    A store that cannot be read or written leaves the history as the decisions gave it (and the first sight is
    then this tick's).
    """
    try:
        await conn.execute(LEDGER_DDL)
        ids = sorted(entered)
        saved: dict[str, tuple[float, dict[str, Any]]] = {}
        for start in range(0, len(ids), 400):
            chunk = ids[start : start + 400]
            marks = ", ".join("?" for _ in chunk)
            cursor = await conn.execute(
                f"SELECT job_id, entered_at, state_json FROM escalation_ledger WHERE job_id IN ({marks})", chunk
            )
            fetched = cursor.fetchall()
            if inspect.isawaitable(fetched):
                fetched = await fetched
            for job_id, at, raw in fetched or ():
                try:
                    saved[str(job_id)] = (float(at), _loads(raw))
                except (TypeError, ValueError) as exc:  # one corrupt row must not abort the whole sync
                    LOGGER.warning("escalation: ledger row %s skipped: %s: %s", job_id, type(exc).__name__, exc)
        for job_id, (at, state) in saved.items():
            if abs(at - float(entered.get(job_id, -1.0))) < 1e-6:
                try:
                    RowHistory().absorb(state)  # parse it all first: a corrupt value must not half-apply
                    history.setdefault(job_id, RowHistory()).absorb(state)
                except (TypeError, ValueError, AttributeError) as exc:
                    LOGGER.warning("escalation: ledger row %s skipped: %s: %s", job_id, type(exc).__name__, exc)
        _stamp_first_sights(history, entered, now, mode_)
        for job_id, hist in history.items():
            if job_id not in entered or not (
                hist.executed or hist.refused or hist.asked or hist.last_exec_at or hist.digested or hist.first_seen_at
            ):
                continue
            blob = json.dumps(hist.to_json(), sort_keys=True)
            known = saved.get(job_id)
            if (
                known is not None
                and abs(known[0] - entered[job_id]) < 1e-6
                and json.dumps(known[1], sort_keys=True) == blob
            ):
                continue
            await conn.execute(
                "INSERT INTO escalation_ledger (job_id, entered_at, state_json, updated_at) VALUES (?, ?, ?, ?) "
                "ON CONFLICT(job_id) DO UPDATE SET entered_at = excluded.entered_at, "
                "state_json = excluded.state_json, updated_at = excluded.updated_at",
                (job_id, float(entered[job_id]), blob, float(now)),
            )
        # a current candidate is refreshed (a still-stuck row never changes state, so its stamp would otherwise
        # age out and the ladder restart); only a row that LEFT is dropped, after the keep window
        ours = [job_id for job_id in ids if job_id in saved]
        for start in range(0, len(ours), 400):
            chunk = ours[start : start + 400]
            marks = ", ".join("?" for _ in chunk)
            await conn.execute(
                f"UPDATE escalation_ledger SET updated_at = ? WHERE job_id IN ({marks}) AND updated_at < ?",
                (float(now), *chunk, float(now) - 86400.0),
            )
        cursor = await conn.execute(
            "SELECT job_id FROM escalation_ledger WHERE updated_at < ? AND job_id NOT LIKE ?",
            (float(now) - LEDGER_KEEP_S, DIGEST_LEDGER_PREFIX + "%"),
        )
        old = cursor.fetchall()
        if inspect.isawaitable(old):
            old = await old
        for (job_id,) in old or ():
            if str(job_id) not in entered:
                await conn.execute("DELETE FROM escalation_ledger WHERE job_id = ?", (str(job_id),))
    except Exception as exc:  # noqa: BLE001 - no ledger: the decisions' own history stands
        LOGGER.warning("escalation: ledger not synced: %s: %s", type(exc).__name__, exc)
    _stamp_first_sights(history, entered, now, mode_)  # a no-op when the ledger path already did it
    return history


def _stamp_first_sights(history: dict[str, RowHistory], entered: Mapping[str, float], now: float, mode_: str) -> None:
    for job_id, at in entered.items():
        history.setdefault(job_id, RowHistory()).stamp_first_sight(now, at, mode_)


async def read_decisions(conn: Any, *, now: float) -> list[dict[str, Any]]:
    """The ladder's own decisions of the last :data:`HISTORY_WINDOW_S`; ``[]`` on any read error."""
    try:
        cursor = await conn.execute(
            "SELECT job_id, rule, action, mode, inputs_json, outcome_json, created_at FROM decisions "
            "WHERE loop = ? AND created_at >= ? ORDER BY created_at DESC LIMIT ?",
            (LOOP, float(now) - HISTORY_WINDOW_S, HISTORY_LIMIT),
        )
        fetched = cursor.fetchall()
        if inspect.isawaitable(fetched):
            fetched = await fetched
    except Exception as exc:  # noqa: BLE001 - no history means rung 1 again, which the executor's gates bound
        LOGGER.warning("escalation: history not read: %s: %s", type(exc).__name__, exc)
        return []
    return [
        {
            "job_id": j,
            "rule": r,
            "action": a,
            "mode": m,
            "inputs": _loads(i),
            "outcome": _loads(o),
            "created_at": c,
        }
        for j, r, a, m, i, o, c in fetched or ()
    ]


# ---------------------------------------------------------------------------
# What the adapters need: all injected, so the plan is a pure function.
# ---------------------------------------------------------------------------

#: ``pick(row, exclude_routes=, exclude_families=, strong_only=, floor=) -> inputs dict | None``
Picker = Callable[..., "Mapping[str, Any] | None"]


@dataclass
class Context:
    now: float
    policy: Policy
    mode: str = MODE_DRY_RUN
    history: Mapping[str, RowHistory] = field(default_factory=dict)
    pick: Picker | None = None
    #: (repo, target) -> the target branch's tip, ``None`` when unreadable; empty = no git port
    tips: Mapping[tuple[str, str], str | None] = field(default_factory=dict)
    git_port: bool = False
    #: (repo, branch) -> refreshes submitted in the last 24 h (merge train + closure sweep + this loop)
    refreshes: Mapping[tuple[str, str], int] = field(default_factory=dict)
    refresh_cap: int = 3
    #: parent job id -> its bus child rows; ``None`` = the bus listing was not read (fail closed)
    children: Mapping[str, Sequence[Mapping[str, Any]]] | None = None
    #: job id -> ``(class, why)`` of a merge_ready row's blocker
    blockers: Mapping[str, tuple[str, str]] = field(default_factory=dict)
    held: Mapping[str, str] = field(default_factory=dict)
    open_questions: frozenset[str] = frozenset()
    #: job id -> when the merge train last ATTEMPTED something on it (a live, executed call)
    merge_active: Mapping[str, float] = field(default_factory=dict)
    #: jobs whose latest merge train decision names a hold
    merge_hold: frozenset[str] = frozenset()
    #: the digests asked so far (``dry_run`` also counts its would-digests): owner -> newest sequence number,
    #: owner -> when the newest was asked, owner -> {job id: entered_at} of every row any digest covered
    digest_seq: Mapping[str, int] = field(default_factory=dict)
    digest_last: Mapping[str, float] = field(default_factory=dict)
    digest_covered: Mapping[str, Mapping[str, float]] = field(default_factory=dict)
    #: executed live decisions / questions in the last hour (all rows)
    hour_actions: int = 0
    hour_questions: int = 0
    per_tick: int = 5
    per_hour: int = 20
    per_repo: int = 2
    questions_per_tick: int = 2
    questions_per_hour: int = 6
    strong_min: float = 0.8
    max_rounds: int = 2
    #: why the tick's bus listing was not read (short, secrets-free); empty = it was read
    bus_error: str = ""


@dataclass(frozen=True)
class Step:
    """One concrete action a rung chose: what the entry is built from."""

    action: str
    job_id: str  # the entry's job (the row, or its review child for a reroute)
    inputs: Mapping[str, Any]


@dataclass(frozen=True)
class Skip:
    reason: str


def _text(value: Any) -> str:
    return str(value or "").strip()


def _head(row: Mapping[str, Any]) -> str:
    from hive.cp import heads

    return heads.judged_head(row)


def _strong_request_changes_at_head(row: Mapping[str, Any], strong_min: float) -> bool:
    """A request-changes verdict of a strong reviewer on exactly the row's current head."""
    from hive import review_policy, review_queue, review_verdict

    head = _head(row)
    if not head or not review_verdict.same_sha(row.get("verdict_head"), head):
        return False
    if review_queue.verdict_word(row.get("review_verdict")) not in CHANGES_WORDS:
        return False
    score = review_policy.strength(row.get("review_model"))
    return score is not None and score >= strong_min


def _authors(row: Mapping[str, Any]) -> list[str]:
    from hive.cp import runner

    author = runner.review_author(row, {})
    return [author] if author else []


def _self_target(row: Mapping[str, Any]) -> bool:
    """The row IS its lane's branch (``target_branch == head_branch``): no fix round, review or refresh applies.

    A same-branch fix child would push straight onto the integration branch, bypassing review and the merge train;
    the bus refuses every review of it (``review_base_is_head``). The person decides.
    """
    target = _text(row.get("target_branch"))
    return bool(target) and target == _text(row.get("head_branch"))


def adapt_submit_review(row: Mapping[str, Any], opt: Option, ctx: Context, hist: RowHistory) -> Step | Skip:
    """A review on the next healthy route (reroute of a QUEUED child; a fresh review when none runs)."""
    if _self_target(row):
        return Skip("self_target")
    status = _text(row.get("review_child_status"))
    child = _text(row.get("review_child"))
    if status in LIVE_CHILD_STATUSES and status != "queued":
        return Skip(f"review_running:{status}")
    if status == "queued" and not child:
        return Skip("queued_child_unknown")
    if ctx.pick is None:
        return Skip("no_route_picker")
    params = opt.params
    picked = ctx.pick(
        row,
        exclude_routes=frozenset(hist.routes),
        exclude_families=frozenset(hist.families) if params.get("fresh_family") else frozenset(),
        strong_only=bool(params.get("strong_only")),
        floor=bool(params.get("floor")),
        strong_min=ctx.strong_min,
    )
    if not picked or not picked.get("route"):
        return Skip("no_route")
    inputs = {
        "route": picked["route"],
        "route_launch": picked.get("route_launch") or picked["route"],
        "route_family": picked.get("route_family") or "",
        "authors": list(picked.get("authors") or _authors(row)),
        "repo": row.get("repo"),
        "head_branch": row.get("head_branch"),
        "delivered_head": _head(row),
    }
    if status == "queued":
        return Step(ACT_REROUTE_REVIEW, child, {**inputs, "parent_job_id": _text(row.get("job_id")), "kind": "review:"})
    return Step(ACT_SUBMIT_REVIEW, _text(row.get("job_id")), inputs)


def adapt_fix_round(row: Mapping[str, Any], opt: Option, ctx: Context, hist: RowHistory) -> Step | Skip:
    """A same-branch fix round when a STRONG request_changes sits at the current head and no fix child runs.

    The parent's bus status does not matter (a ``done`` row is fixed like a ``needs-review`` one); a fix child the
    bus no longer has (purged) counts as none.
    """
    from hive.cp import reviewer

    job_id = _text(row.get("job_id"))
    branch = _text(row.get("head_branch"))
    if _self_target(row):
        return Skip("self_target")
    if not branch or reviewer.is_sibling_branch(branch):
        return Skip("no_same_branch")
    if ctx.children is None:
        return Skip("bus_rows_unavailable")
    for child in ctx.children.get(job_id, ()):
        kind = _text(child.get("kind")).lower()
        if kind.startswith(REPORT_PREFIXES) or _text(child.get("base_branch")) != branch:
            continue
        if _text(child.get("status")) in LIVE_CHILD_STATUSES:
            return Skip(f"fix_child_running:{_text(child.get('status'))}")
    if not _strong_request_changes_at_head(row, ctx.strong_min):
        return Skip("no_strong_request_changes_at_head")
    try:
        rounds = int(row.get("review_rounds") or 0)
    except (TypeError, ValueError):
        rounds = 0
    out = reviewer.review_convergence(
        rounds, (), verdict="request_changes", max_rounds=ctx.max_rounds, job_id=job_id, head_branch=branch
    )
    if out.action != reviewer.ACT_FIX_ROUND or not out.next_round:
        return Skip(f"round_cap:{out.action}")
    head = _head(row)
    if (head[:12], out.next_round) in hist.fix_rounds:
        return Skip("fix_round_already_dispatched")
    return Step(
        ACT_FIX_ROUND,
        job_id,
        {
            "repo": row.get("repo"),
            "branch": branch,
            "head_branch": branch,
            "delivered_head": head,
            "next_round": out.next_round,
            "max_rounds": out.max_rounds,
        },
    )


def adapt_refresh(row: Mapping[str, Any], opt: Option, ctx: Context, hist: RowHistory) -> Step | Skip:
    """The merge train's own refresh onto the current target tip (a conflict blocker only)."""
    if _self_target(row):
        return Skip("self_target")
    repo, target = _text(row.get("repo")), _text(row.get("target_branch"))
    branch, head = _text(row.get("head_branch")), _head(row)
    if not (repo and target and branch and head):
        return Skip("not_refreshable")
    if not ctx.git_port:
        return Skip("no_git_port")
    tip = ctx.tips.get((repo, target))
    if not tip:
        return Skip("target_unreadable")
    count = int(ctx.refreshes.get((repo, branch), 0))
    if count >= ctx.refresh_cap:
        return Skip("refresh_cap")
    return Step(
        ACT_REFRESH,
        _text(row.get("job_id")),
        {
            "repo": repo,
            "target_branch": target,
            "target_tip": tip,
            "head_branch": branch,
            "head_sha": head,
            "status": _text(row.get("status")),
            "refreshes_24h": count,
        },
    )


ADAPTERS: dict[str, Callable[[Mapping[str, Any], Option, Context, RowHistory], Step | Skip]] = {
    ACT_SUBMIT_REVIEW: adapt_submit_review,
    ACT_FIX_ROUND: adapt_fix_round,
    ACT_REFRESH: adapt_refresh,
}


# ---------------------------------------------------------------------------
# The plan: rung selection, budgets, entries.
# ---------------------------------------------------------------------------


@dataclass
class Verdict:
    kind: str  # act | ask | wait
    why: str = ""
    rung: int = 0
    step: Step | None = None
    next_at: float | None = None
    skips: list[tuple[int, str, str]] = field(default_factory=list)


def _blocker(row: Mapping[str, Any], ctx: Context) -> str:
    return ctx.blockers.get(_text(row.get("job_id")), ("", ""))[0]


def evaluate(row: Mapping[str, Any], cp: ClassPolicy, ctx: Context) -> Verdict:
    """The next rung for one row: an action, the person question, or a reasoned wait. Pure.

    A failed or refused try is a try: it counts toward the rung (``max_refusals``), is retried only after
    :func:`retry_s`, and a rung whose tries are spent hands over to the next one and finally to the person. A
    ``dry_run`` pass decides on the live history plus its own simulated attempts (:meth:`RowHistory.for_mode`),
    spaced past the recorder's dedupe window so every simulated record is written.
    """
    job_id = _text(row.get("job_id"))
    hist = (ctx.history.get(job_id) or RowHistory()).for_mode(ctx.mode)
    entered = float(row.get("entered_at") or ctx.now)
    skips: list[tuple[int, str, str]] = []
    blocker = _blocker(row, ctx) if cp.name == "ready_to_merge" else ""
    retry = retry_s(ctx.policy)
    floor = 0.0 if ctx.mode == MODE_ON else WINDOW_SECONDS + 60.0  # a simulated record must not be deduped away
    for rung in cp.rungs:
        due_at = entered + rung.after_sla * cp.sla_s
        if ctx.now < due_at:
            return Verdict("wait", "not_due", rung.n, next_at=due_at, skips=skips)
        if hist.executed[rung.n] >= rung.max_attempts or hist.refused[rung.n] >= rung.max_refusals:
            continue  # spent
        failed_at = hist.last_fail_at.get(rung.n, 0.0)
        if failed_at and ctx.now - failed_at < retry:
            return Verdict("wait", "retrying", rung.n, next_at=failed_at + retry, skips=skips)
        settle = max(rung.settle_s, floor if hist.last_exec_at else 0.0)
        if hist.last_exec_at and ctx.now - hist.last_exec_at < settle:
            return Verdict("wait", "settling", rung.n, next_at=hist.last_exec_at + settle, skips=skips)
        for opt in rung.options:
            if opt.when and blocker not in opt.when:
                skips.append((rung.n, opt.action, f"blocker:{blocker or 'unknown'}"))
                continue
            got = ADAPTERS[opt.action](row, opt, ctx, hist)
            if isinstance(got, Skip):
                skips.append((rung.n, opt.action, got.reason))
                continue
            return Verdict("act", "rung", rung.n, step=got, skips=skips)
    human_due = entered + cp.human_after_sla * cp.sla_s
    if ctx.now < human_due:
        return Verdict("wait", "exhausted_before_person_window", cp.human_n, next_at=human_due, skips=skips)
    live = ctx.history.get(job_id)
    route = digest_route(row, cp, ctx, hist)
    # a REAL question stands whatever the route; a would-ask (dry_run) only holds a row that is not digest backlog
    if (live is not None and live.asked) or (hist.asked and not route):
        return Verdict("wait", "person_asked", cp.human_n, skips=skips)
    if hist.digested or digest_covers(row, ctx):
        return Verdict("wait", "digested", cp.human_n, skips=skips)  # a digest covers it: never asked on its own
    settle = max(cp.human_settle_s, floor if hist.last_exec_at else 0.0)
    if hist.last_exec_at and ctx.now - hist.last_exec_at < settle:
        return Verdict("wait", "settling", cp.human_n, next_at=hist.last_exec_at + settle, skips=skips)
    if route:
        return Verdict("digest", route, cp.human_n, skips=skips)
    return Verdict("ask", "ladder_exhausted", cp.human_n, skips=skips)


def digest_covers(row: Mapping[str, Any], ctx: Context) -> bool:
    """A digest of ANY owner already covered this row in its current state entry (the ledger's covered set)."""
    job_id = _text(row.get("job_id"))
    entered = float(row.get("entered_at") or ctx.now)
    return any(abs(float(c.get(job_id, -1.0)) - entered) < 1e-6 for c in ctx.digest_covered.values())


def train_draining(row: Mapping[str, Any], ctx: Context) -> bool:
    """The merge train attempted something on the row inside ``person_digest.merge_active_s``."""
    at = ctx.merge_active.get(_text(row.get("job_id")))
    return at is not None and 0.0 <= ctx.now - float(at) <= ctx.policy.person_digest.merge_active_s


def digest_route(row: Mapping[str, Any], cp: ClassPolicy, ctx: Context, hist: RowHistory) -> str:
    """Why the person rung is a DIGEST member for this row, or ``""`` (it is news: a question of its own).

    ``<blocker>`` / ``draining``: a READY TO MERGE row the merge train blocks for a classified reason or is draining
    is not a person question at all (the train, or its owner's lane decision, answers it). ``aged``: the live
    ladder first saw the row already past ``person_digest.age_s``: backlog, one digest for all of it.
    """
    label = merge_label(row, cp, ctx)
    if label in ctx.policy.person_digest.blocker_classes:
        return label
    if hist.first_age_s is not None and hist.first_age_s >= ctx.policy.person_digest.age_s:
        return "aged"
    return ""


def merge_label(row: Mapping[str, Any], cp: ClassPolicy, ctx: Context) -> str:
    """What holds a READY TO MERGE row, in the digest's terms: its blocker class, ``draining`` while the merge train is
    working on it (a classified blocker wins), a ``hold`` the train names, else ``none``; ``""`` for every other
    class. The label is the digest's only: the rungs keep reading the train's own blocker class."""
    if cp.name != "ready_to_merge":
        return ""
    blocker = _blocker(row, ctx)
    if blocker and blocker in ctx.policy.person_digest.blocker_classes:
        return blocker
    if "hold" in ctx.policy.person_digest.blocker_classes and _text(row.get("job_id")) in ctx.merge_hold:
        return "hold"
    if "draining" in ctx.policy.person_digest.blocker_classes and train_draining(row, ctx):
        return "draining"
    return blocker or "none"


#: READY TO MERGE blockers no ladder rung can lift: what to do about each (lane A orchestrator merge decisions)
BLOCKER_ADVICE: dict[str, str] = {
    "suite_red": "base suite is red at the target tip: fix the base or hold.",
    "target_mismatch": "lane target differs from the branch target: retarget the lane or close as stale.",
    "suite_unknown": "no base suite result is cached: re-verify.",
}


def _question(row: Mapping[str, Any], cp: ClassPolicy, verdict: Verdict, ctx: Context) -> tuple[str, dict[str, Any]]:
    job_id = _text(row.get("job_id"))
    age_h = max(ctx.now - float(row.get("entered_at") or ctx.now), 0.0) / 3600.0
    hist = (ctx.history.get(job_id) or RowHistory()).for_mode(ctx.mode)
    tried = [f"r{n} x{c}" for n, c in sorted(hist.executed.items())] or ["none executed"]
    tried += [f"r{n} failed x{c}" for n, c in sorted(hist.refused.items()) if c]
    why = "; ".join(f"r{n} {a}: {r}" for n, a, r in verdict.skips) or "every rung spent"
    blocker = ctx.blockers.get(job_id, ("", ""))
    advice = BLOCKER_ADVICE.get(blocker[0]) if cp.name == "ready_to_merge" else None
    head = f"{job_id[:13]} {row.get('repo') or '?'}/{row.get('head_branch') or '?'}: {cp.label} for {age_h:.0f} h "
    if advice:
        # a typed blocker names what is blocked (class + the merge train's reason) and the one thing to do. The
        # decision logic keeps only the FIRST sentence, cut at 240: the advice must fit, so the repo, the branch and
        # then the reason yield, and the reason can carry no sentence end of its own.
        where = f"{str(row.get('repo') or '?')[:24]}/{str(row.get('head_branch') or '?')[:40]}"
        lead = f"{job_id[:13]} {where}: {cp.label} for {age_h:.0f} h (SLA {cp.sla_s / 3600:.0f} h), blocked by {blocker[0]} ("
        tail = f"): {advice}"
        reason = re.sub(r"[.?!]", "_", blocker[1])[: max(238 - len(lead) - len(tail), 0)]
        text = f"{lead}{reason}{tail} Automatic rungs: {', '.join(tried)}; not applicable: {why}."
    else:
        text = (
            f"{head}(SLA {cp.sla_s / 3600:.0f} h). Automatic rungs: {', '.join(tried)}; not applicable: {why}"
            + (f"; blocker {blocker[0]} ({blocker[1]})" if blocker[0] else "")
            + ". Decide: retry with a named route, close as stale with the evidence, or hold."
        )
    evidence = {
        "class": cp.name,
        "age_s": round(age_h * 3600.0),
        "sla_s": cp.sla_s,
        "executed": {str(n): c for n, c in sorted(hist.executed.items())},
        "refused": {str(n): c for n, c in sorted(hist.refused.items())},
        "skipped": [{"rung": n, "action": a, "reason": r} for n, a, r in verdict.skips],
        "blocker": blocker[0] or None,
        "policy": ctx.policy.digest,
    }
    return text[:900], evidence


def _entry(row: Mapping[str, Any], cp: ClassPolicy, verdict: Verdict, ctx: Context) -> dict[str, Any]:
    """The decision entry the recorder, the executor and the decision logic all read."""
    job_id = _text(row.get("job_id"))
    age_s = round(max(ctx.now - float(row.get("entered_at") or ctx.now), 0.0))
    base = {"row": job_id, "class": cp.name, "rung": verdict.rung, "age_s": age_s, "sla_s": cp.sla_s}
    rule = f"{RULE_PREFIX}{cp.name}:r{verdict.rung}"
    common_inputs = {"repo": row.get("repo"), "head_branch": row.get("head_branch"), "class": cp.name}
    if verdict.kind == "ask":
        text, evidence = _question(row, cp, verdict, ctx)
        real = ctx.mode == MODE_ON
        return {
            "job_id": job_id,
            "rule": f"{RULE_PREFIX}{cp.name}:person",
            "action": ACT_ASK if real else ACT_DECIDED,
            "tier": "needs_approval" if real else "automatic",
            "inputs": {**common_inputs, "rung": verdict.rung},
            "outcome": {
                "ladder": {**base, "action": ACT_ASK, "would": not real, "simulated": not real, "human": cp.human},
                "question": text,
                "human": cp.human,
                "evidence": evidence,
                **({} if real else {"would_action": ACT_ASK}),
            },
        }
    step = verdict.step
    assert step is not None
    real = ctx.mode == MODE_ON
    inputs = {**common_inputs, **dict(step.inputs), "rung": verdict.rung}
    info = {**base, "action": step.action, "would": not real, "simulated": not real}
    outcome: dict[str, Any] = {"ladder": info, "evidence": {"policy": ctx.policy.digest}}
    if verdict.skips:
        outcome["skipped"] = [{"rung": n, "action": a, "reason": r} for n, a, r in verdict.skips]
    if not real:
        outcome["would_action"] = step.action
    return {
        "job_id": step.job_id,
        "rule": rule,
        "action": step.action if real else ACT_DECIDED,
        "tier": "automatic",
        "inputs": inputs,
        "outcome": outcome,
    }


# ---------------------------------------------------------------------------
# The digest: one question for the backlog (lane B decision 2026-11-14).
# ---------------------------------------------------------------------------

#: rows a digest decision lists in full (the question names ``person_digest.top`` of them)
DIGEST_LIST_MAX = 1000
#: the digest's first sentence: the decision logic keeps the first sentence of a question, cut at 240
DIGEST_LEAD_MAX = 190
#: the person rung's number in every class table (``human_rung.rung``)
PERSON_RUNG = 3


def _member(row: Mapping[str, Any], cp: ClassPolicy, ctx: Context) -> dict[str, Any]:
    """One digest row: the id, class, age, where it is, and what holds it (the merge blocker, ready_to_merge only)."""
    blocker = merge_label(row, cp, ctx)
    return {
        "job": _text(row.get("job_id")),
        "class": cp.name,
        "age_h": round(max(ctx.now - float(row.get("entered_at") or ctx.now), 0.0) / 3600.0, 1),
        "repo": _text(row.get("repo")) or "?",
        "branch": _text(row.get("head_branch")) or "?",
        **({"blocker": blocker} if blocker else {}),
    }


def _digest_text(owner: str, members: list[dict[str, Any]], by_class: Mapping[str, int], by_blocker: Mapping[str, int]):
    classes = ", ".join(f"{k} {v}" for k, v in sorted(by_class.items(), key=lambda kv: (-kv[1], kv[0])))
    blockers = ", ".join(f"{k} {v}" for k, v in sorted(by_blocker.items(), key=lambda kv: (-kv[1], kv[0])))
    oldest = max((m["age_h"] for m in members), default=0.0)
    # the decision logic keeps only the FIRST sentence, cut at 240: the counts must fit in it and it can hold no
    # sentence end of its own (a period, ? or ! followed by a space)
    lead = f"DIGEST for {owner}: {len(members)} stuck rows ({classes}), oldest {oldest:.0f} h"
    lead += f"; held by {blockers}" if blockers else ""
    if len(lead) > DIGEST_LEAD_MAX:
        lead = lead[:DIGEST_LEAD_MAX].rpartition(", ")[0] or lead[:DIGEST_LEAD_MAX]
    return re.sub(r"[.?!](?=\s)", "_", lead)


def _digest_entry(
    owner: str,
    members: list[dict[str, Any]],
    new_ids: set[str],
    ctx: Context,
    key: str,
) -> dict[str, Any]:
    rule = ctx.policy.person_digest
    ranked = sorted(members, key=lambda m: (-m["age_h"], m["job"]))
    by_class = dict(Counter(m["class"] for m in ranked))
    by_blocker = dict(Counter(m["blocker"] for m in ranked if m.get("blocker")))
    top = ranked[: rule.top]
    full = {
        "decision_job_id": key,
        "rule": RULE_DIGEST,
        "field": "outcome.digest.rows",
        "path": "/v1/cp/decisions?" + urllib.parse.urlencode({"loop": LOOP, "job_id": key}),
    }
    lead = _digest_text(owner, ranked, by_class, by_blocker)
    listing = "; ".join(f"{m['job'][:13]} {m['class']} {m['age_h']:.0f} h {m['repo']}/{m['branch']}" for m in top)
    advice = "; ".join(f"{k}: {BLOCKER_ADVICE[k]}" for k in sorted(by_blocker) if k in BLOCKER_ADVICE)
    # the full-list path comes BEFORE the oldest ten: the resolution row keeps only 300 characters of the question
    text = f"{lead}. Full list: {full['path']}. Oldest {len(top)}: {listing}." + (f" {advice}" if advice else "")
    real = ctx.mode == MODE_ON
    evidence = {
        "kind": "digest",
        "digest_key": key,
        "owner": owner,
        "policy": ctx.policy.digest,
        "age_threshold_s": rule.age_s,
        "rows": len(ranked),
        "new_rows": len(new_ids),
        "by_class": by_class,
        "by_blocker": by_blocker,
        "oldest_h": ranked[0]["age_h"] if ranked else 0.0,
        "top": top,
        "full_list": full,
    }
    return {
        "job_id": key,
        "rule": RULE_DIGEST,
        "action": ACT_ASK if real else ACT_DECIDED,
        "tier": "needs_approval" if real else "automatic",
        "inputs": {"digest_key": key, "owner": owner, "class": "digest"},
        "outcome": {
            "ladder": {
                "digest": key,
                "class": "digest",
                "rung": PERSON_RUNG,
                "action": ACT_ASK,
                "would": not real,
                "simulated": not real,
                "human": owner,
            },
            "question": text[:900],
            "human": owner,
            "evidence": evidence,
            "digest": {
                "key": key,
                "seq": (parse_digest_key(key) or ("", 0))[1],
                "covered_hash": digest_covered_hash({m["job"]: 0.0 for m in ranked}),
                "owner": owner,
                "count": len(ranked),
                "by_class": by_class,
                "by_blocker": by_blocker,
                "rows": ranked[:DIGEST_LIST_MAX],
                # every covered id, whatever the detailed list holds: coverage is read from this, so a backlog
                # larger than the display cap is still all marked and never forces a refresh
                "ids": [m["job"] for m in ranked],
            },
            **({} if real else {"would_action": ACT_ASK}),
        },
    }


def digest_seq(ctx: Context, owner: str) -> int:
    """The newest digest number of ``owner``: the ledger's and the decisions', and any row's digested marker."""
    seq = int(ctx.digest_seq.get(owner, 0))
    for hist in ctx.history.values():
        parsed = parse_digest_key(hist.for_mode(ctx.mode).digested)
        if parsed and parsed[0] == owner:
            seq = max(seq, parsed[1])
    return seq


def _digest_pass(
    fresh: list[tuple[Mapping[str, Any], ClassPolicy, str]],
    covered: list[tuple[Mapping[str, Any], ClassPolicy]],
    ctx: Context,
    summary: dict[str, Any],
) -> list[dict[str, Any]]:
    """The digest entries (one per owner with NEW members that no standing digest covers) and the summary's counts."""
    entries: list[dict[str, Any]] = []
    by_class: Counter = Counter()
    by_blocker: Counter = Counter()
    states: set[str] = set()
    refresh_s = ctx.policy.person_digest.refresh_s
    for owner in sorted({cp.human for _, cp, _ in fresh} | {cp.human for _, cp in covered}):
        members = [_member(r, cp, ctx) for r, cp in covered if cp.human == owner]
        new = [_member(r, cp, ctx) for r, cp, _why in fresh if cp.human == owner]
        everyone = members + new
        by_class.update(m["class"] for m in everyone)
        by_blocker.update(m["blocker"] for m in everyone if m.get("blocker"))
        if not new:
            states.add("standing")  # every member is covered by a digest already asked
            continue
        last = ctx.digest_last.get(owner)
        if last is not None and 0.0 <= ctx.now - last < refresh_s:
            summary["deferred"]["digest_refresh"] += len(new)  # new rows queue for the next refresh, >= refresh_s on
            states.add("refresh_wait")
            continue
        # a NEW id only because rows exist that no earlier digest covered (the date and the policy are not in it)
        key = digest_key_for(owner, digest_seq(ctx, owner) + 1)
        entries.append(_digest_entry(owner, everyone, {m["job"] for m in new}, ctx, key))
        summary["digest_key"] = key
        states.add("asked" if ctx.mode == MODE_ON else "would_ask")
    summary["digest"] = next((x for x in ("asked", "would_ask", "refresh_wait", "standing") if x in states), "none")
    summary["digest_rows"] = sum(by_class.values())
    summary["digest_by_class"] = dict(sorted(by_class.items()))
    summary["digest_by_blocker"] = dict(sorted(by_blocker.items()))
    return entries


def plan(rows: Sequence[Mapping[str, Any]], ctx: Context) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Every candidate row's next rung under the caps: ``(entries, summary)``. Pure over ``ctx``.

    Rows are taken oldest first, ONE class at a time in turn, so a long queue of one class cannot starve the
    others. An action stops at ``per_tick`` / the hour's remaining budget / ``per_repo`` per repository; a
    question at ``questions_per_tick`` / the hour's remaining questions. What the caps hold back waits for the
    next tick (``deferred``): never dropped, never decided twice.
    """
    summary: dict[str, Any] = {
        "mode": ctx.mode,
        "policy": ctx.policy.digest,
        "candidates": 0,
        "by_class": {},
        "acted": 0,
        "asked": 0,
        "waits": Counter(),
        "skips": Counter(),
        "ignored": Counter(),
        "deferred": Counter(),
        # the person rung's backlog digest (lane B decision 2026-11-14): rows covered by ONE question per owner
        "digest": "none",
        "digest_rows": 0,
        "digest_by_class": {},
        "digest_by_blocker": {},
    }
    if ctx.bus_error:
        summary["bus_error"] = ctx.bus_error  # fail closed (bus_rows_unavailable), and say why
    groups: dict[str, list[tuple[Mapping[str, Any], ClassPolicy]]] = {}
    for row in rows:
        cp = ctx.policy.class_of_state(_text(row.get("state")))
        if cp is None:
            continue
        job_id = _text(row.get("job_id"))
        kind = _text(row.get("kind")).lower()
        if kind.startswith(REPORT_PREFIXES):
            summary["ignored"]["report_row"] += 1
        elif row.get("lane_b_excluded") is True or bus_client.exclusion_reason(row):
            summary["ignored"]["lane_b"] += 1  # never acted on, never asked
        elif row.get("closure_reason"):
            summary["ignored"]["settled"] += 1
        elif row.get("head_merged_into_target") is True and _text(row.get("target_branch")) != _text(
            row.get("head_branch")
        ):
            summary["ignored"]["already_in_target"] += 1  # the supersession pass owns the proof and the close
        elif job_id in ctx.held:
            summary["ignored"][f"held:{ctx.held[job_id]}"] += 1
        elif job_id in ctx.open_questions:
            summary["ignored"]["open_question"] += 1
        else:
            groups.setdefault(cp.name, []).append((row, cp))
            summary["candidates"] += 1
            summary["by_class"][cp.name] = summary["by_class"].get(cp.name, 0) + 1
    for members in groups.values():
        members.sort(key=lambda m: (float(m[0].get("entered_at") or ctx.now), _text(m[0].get("job_id"))))
    actions_left = max(min(ctx.per_tick, ctx.per_hour - ctx.hour_actions), 0)
    questions_left = max(min(ctx.questions_per_tick, ctx.questions_per_hour - ctx.hour_questions), 0)
    per_repo: Counter = Counter()
    entries: list[dict[str, Any]] = []
    fresh_digest: list[tuple[Mapping[str, Any], ClassPolicy, str]] = []
    covered_digest: list[tuple[Mapping[str, Any], ClassPolicy]] = []
    queues = [list(members) for _, members in sorted(groups.items())]
    while queues:
        for queue in list(queues):
            if not queue:
                queues.remove(queue)
                continue
            row, cp = queue.pop(0)
            verdict = evaluate(row, cp, ctx)
            for _n, action, reason in verdict.skips:
                summary["skips"][f"{action}:{reason.split(':')[0]}"] += 1
            if verdict.kind == "wait":
                summary["waits"][verdict.why] += 1
                if verdict.why == "digested":
                    covered_digest.append((row, cp))
                continue
            if verdict.kind == "digest":
                fresh_digest.append((row, cp, verdict.why))  # no question cap: one digest asks for all of them
                continue
            repo = _text(row.get("repo"))
            if verdict.kind == "ask":
                if questions_left <= 0:
                    summary["deferred"]["question_cap"] += 1
                    continue
                questions_left -= 1
                summary["asked"] += 1
            else:
                if actions_left <= 0:
                    summary["deferred"]["action_cap"] += 1
                    continue
                if per_repo[repo] >= ctx.per_repo:
                    summary["deferred"]["repo_cap"] += 1
                    continue
                actions_left -= 1
                per_repo[repo] += 1
                summary["acted"] += 1
            entries.append(_entry(row, cp, verdict, ctx))
    entries[:0] = _digest_pass(fresh_digest, covered_digest, ctx, summary)
    for key in ("waits", "skips", "ignored", "deferred"):
        summary[key] = dict(sorted(summary[key].items()))
    return entries, summary


def summary_entry(summary: Mapping[str, Any], *, reason: str = "", policy_error: str = "") -> dict[str, Any]:
    """The loop-level record: stable inputs (so it dedupes), the accounting in the outcome."""
    return {
        "job_id": None,
        "rule": RULE_SUMMARY,
        "action": ACT_DECIDED,
        "tier": "automatic",
        "inputs": {
            "mode": summary.get("mode"),
            "policy": summary.get("policy"),
            # a refused listing is a different tick from a clean one: it must not dedupe away
            **({"bus_error": summary["bus_error"]} if summary.get("bus_error") else {}),
        },
        "outcome": {
            **dict(summary),
            **({"reason": reason} if reason else {}),
            **({"policy_error": policy_error} if policy_error else {}),
        },
    }


# ---------------------------------------------------------------------------
# The decide: reads, then the pure plan.
# ---------------------------------------------------------------------------


def _bus_children(bus: Any) -> dict[str, list[Mapping[str, Any]]] | None:
    """parent job id -> bus child rows, or ``None`` when the tick's bus listing was not read."""
    if bus is None or not getattr(bus, "jobs_ok", True) or getattr(bus, "jobs_error", None) is not None:
        return None
    rows = getattr(bus, "rows", None)
    if rows is None:
        rows = getattr(bus, "jobs", None)
    if rows is None:
        return None
    out: dict[str, list[Mapping[str, Any]]] = {}
    for job in rows:
        if isinstance(job, Mapping) and _text(job.get("parent_job_id")):
            out.setdefault(_text(job["parent_job_id"]), []).append(job)
    return out


BUS_ERROR_MAX = 200
#: the error text is cut to this BEFORE any pattern runs (every pattern below, and the issuer filter, is then
#: bounded work however long or hostile the exception message is); the output keeps its own cap after redaction
BUS_ERROR_SCAN_MAX = 1000
# After the repo's issuer-shape filter (``hive.core.secrets.redact``): userinfo of any URL, an Authorization header
# with its scheme word, ``key = value`` / JSON ``"key": "value"`` pairs (a quoted value is taken to its closing
# quote), ``token <value>`` and a bare bearer, query strings, and long opaque runs (hex, base64) that no issuer shape
# named. Every quantifier that could nest is bounded or possessive: no pattern backtracks more than linearly.
_USERINFO_RE = re.compile(r"(?i)\b([a-z][a-z0-9+.-]{0,19}://)[^/\s]*@")
_AUTH_RE = re.compile(
    r"""(?i)\bauthorization\b["']?\s{0,8}[=:]\s{0,8}["']?(?:(?:bearer|basic|token)\s{1,8})?[^\s"',;}]{1,500}"""
)
_KEY_VALUE_RE = re.compile(
    r"""(?i)(?:token|secret|passw(?:or)?d|pwd|api[_-]?key|access[_-]?key|private[_-]?key|credential|cookie)"""
    r"""[\w.-]{0,40}+["']?\s{0,8}[=:]\s{0,8}"""
    r"""(?:(?:bearer|basic|token)\s{1,8})?"""
    r"""(?:"[^"]{0,300}"|'[^']{0,300}'|["']?[^\s"',;}&]{1,500})"""
)
_SPACED_RE = re.compile(r"(?i)\b(?:token|secret|password|passwd|key)\s{1,4}(?=[^\s\"',;}]{0,300}\d)[^\s\"',;}]{8,500}")
_BEARER_RE = re.compile(r"(?i)\bbearer\s{1,8}[^\s\"',;}]{1,500}")
_QUERY_RE = re.compile(r"[?&][^\s=&]{1,100}=[^\s&]{1,500}")
_OPAQUE_RE = re.compile(r"[0-9a-fA-F]{32,}|[A-Za-z0-9+/_-]{40,}={0,2}")
#: the generic passes, in order; the issuer filter runs before all of them and URL userinfo before these
_PASSES = (_AUTH_RE, _KEY_VALUE_RE, _SPACED_RE, _BEARER_RE, _QUERY_RE, _OPAQUE_RE)


def _scrub(text: str) -> str:
    """``text`` with credential shapes replaced; bounded input, the issuer filter first, then the generic pairs.

    Matching runs on the percent-decoded, NFKC-normalised text, so ``pass%77ord=x`` and full-width look-alikes are
    seen. Not handled: look-alikes from another script (a Cyrillic ``о`` in ``passw`` + ``о`` + ``rd``): NFKC does not
    fold them to Latin, and the error text is short and local, so this is documented rather than chased.
    """
    from hive.core import secrets as core_secrets

    text = str(text)
    if len(text) > BUS_ERROR_SCAN_MAX:
        text = text[:BUS_ERROR_SCAN_MAX].rpartition(" ")[0] or text[:BUS_ERROR_SCAN_MAX]  # never end in half a token
    text = " ".join(unicodedata.normalize("NFKC", urllib.parse.unquote(text)).split())
    out = core_secrets.redact(text)
    out = _USERINFO_RE.sub(r"\1<redacted>@", out)
    for pattern in _PASSES:
        out = pattern.sub("<redacted>", out)
    return out


def _bus_error(bus: Any) -> str:
    """Why the tick's bus listing was not read, as short secrets-free text; ``""`` when it was (or no bus is given)."""
    if bus is None:
        return ""
    exc = getattr(bus, "jobs_error", None)
    if exc is None:
        return "" if getattr(bus, "jobs_ok", True) else "jobs listing not read"
    try:
        text = f"{type(exc).__name__}: {exc}"
    except Exception:  # noqa: BLE001 - an exception whose __str__ raises must not take the tick down with it
        text = type(exc).__name__
    return _scrub(text)[:BUS_ERROR_MAX]  # the cap comes AFTER the redaction


_HOLD_WORDS = frozenset({"hold", "held"})


def _hold_named(latest: Mapping[str, Any] | None) -> bool:
    """The merge train's latest decision names a hold (a word of its rule or of its refusal), e.g. ``operator_hold``."""
    if not isinstance(latest, Mapping):
        return False
    outcome = latest.get("outcome") if isinstance(latest.get("outcome"), Mapping) else {}
    inputs = latest.get("inputs") if isinstance(latest.get("inputs"), Mapping) else {}
    text = " ".join(
        str(v) for v in (latest.get("rule"), outcome.get("live_refused"), inputs.get("standing_refused")) if v
    )
    return bool(_HOLD_WORDS & set(re.split(r"[^a-z0-9]+", text.lower())))


def _live_attempt(d: Mapping[str, Any]) -> bool:
    """The merge train really ATTEMPTED something: a LIVE decision whose call executed.

    A ``dry_run`` record, a refused call (``live_refused``: the allow-list, the budget, lane B ...) and a call that
    failed (``executed`` false) did not move the row: a row the train only re-proposes every hour is not draining.
    """
    outcome = d.get("outcome") if isinstance(d.get("outcome"), Mapping) else {}
    return d.get("mode") == "live" and outcome.get("executed") is True and not outcome.get("live_refused")


async def _merge_facts(
    conn: Any, rows: Sequence[Mapping[str, Any]], now: float
) -> tuple[dict[str, tuple[str, str]], dict[str, float], frozenset[str]]:
    """``(blockers, activity, holds)`` for the merge_ready candidates, from the merge train's own decisions.

    ``blockers``: ``job -> (class, why)`` of the train's latest decision, exactly as ``classify_merge_block`` says
    (the ladder's rungs read it: a ``needs_approval`` row still gets its review);
    ``activity``: ``job -> when the train last ATTEMPTED something`` (a live, executed call; observations, dry_run
    records and refused calls are not activity), the "actively draining" fact;
    ``holds``: the jobs whose latest train decision names a hold (the digest's label only, never a rung's input).
    """
    from hive.cp import closure_sweep, flow_state, supersede

    ids = [_text(r.get("job_id")) for r in rows if _text(r.get("state")) == "merge_ready"]
    if not ids:
        return {}, {}, frozenset()
    read = await flow_state.read_job_decisions(conn, ids, now=now)
    out: dict[str, tuple[str, str]] = {}
    active: dict[str, float] = {}
    holds: set[str] = set()
    for job_id in ids:
        ours = [d for d in (read or {}).get(job_id, []) if d.get("loop") == "merge_train"]
        latest = max(ours, key=lambda d: float(d.get("created_at") or 0.0)) if ours else None
        out[job_id] = supersede.classify_merge_block(latest)
        if _hold_named(latest):
            holds.add(job_id)
        attempts = [
            float(d.get("created_at") or 0.0)
            for d in ours
            if str(d.get("action") or "") not in closure_sweep._OBSERVATIONS and _live_attempt(d)
        ]
        if attempts:
            active[job_id] = max(attempts)
    return out, active, frozenset(holds)


async def _blockers(conn: Any, rows: Sequence[Mapping[str, Any]], now: float) -> dict[str, tuple[str, str]]:
    """``job -> (class, why)`` for merge_ready candidates, from the merge train's latest decision for each."""
    return (await _merge_facts(conn, rows, now))[0]


async def _open_question_ids(conn: Any) -> frozenset[str]:
    try:
        from hive.cp import decision_logic

        return frozenset(q.job_id for q in await decision_logic.open_questions(conn) if q.job_id)
    except Exception as exc:  # noqa: BLE001 - unread questions: the ladder still asks at most once per row
        LOGGER.warning("escalation: open questions not read: %s: %s", type(exc).__name__, exc)
        return frozenset()


async def _picker(conn: Any, now: float) -> Picker | None:
    """The reviewer loop's own route assembly (ledger, breakers, engine room) and candidate order."""
    from hive import review_policy, review_queue
    from hive.cp import closure_sweep, reviewer
    from hive.cp import routes as routes_mod

    try:
        built = await closure_sweep.ledger_routes(conn, now)
    except Exception as exc:  # noqa: BLE001 - no route means "no route" recorded, never a bypass
        LOGGER.warning("escalation: routes not built: %s: %s", type(exc).__name__, exc)
        return None
    if built is None:
        return None
    state = {"routes": built[0]}
    engine_ok = built[1]

    def pick(
        row, *, exclude_routes=frozenset(), exclude_families=frozenset(), strong_only=False, floor=False, strong_min=0.0
    ):
        authors = _authors(row)
        tier = review_policy.tier_of(row)
        blocked = reviewer.blocked_families(authors)
        min_strength = None
        if floor and tier:
            approving = [str(m) for m in row.get("approve_models_at_head") or [] if str(m or "").strip()]
            try:
                min_strength = review_policy.next_review_floor(
                    approving, tier, family_of=review_queue.family_of, author_families=sorted(blocked)
                )
            except Exception:  # noqa: BLE001 - no floor: the strong-only filter still applies
                min_strength = None
        if strong_only:
            # "strong reviewers only" is the pick's own floor, whatever the review policy says (it only filters
            # when the cp policy is on): an unscored route never qualifies
            min_strength = max(float(min_strength or 0.0), float(strong_min or 0.0)) or None
        candidates = reviewer.candidate_routes(
            [r for r in state["routes"] if r.id not in exclude_routes],
            automatic=mode() == MODE_ON,
            authors=authors,
            now=now,
            repo=_text(row.get("repo")) or None,
            exclude_families=exclude_families,
            engine_ok=engine_ok,
            tier=tier,
            strong_only=strong_only,
            min_strength=min_strength,
        )
        if not candidates:
            return None
        chosen = candidates[0]
        # one pass must not send every escalated review to the same route
        state["routes"] = [
            routes_mod.with_in_flight(r, r.in_flight + 1) if r.id == chosen.id else r for r in state["routes"]
        ]
        return {
            "route": chosen.id,
            "route_launch": chosen.launch or chosen.id,
            "route_family": chosen.family,
            "authors": authors,
        }

    return pick


async def _refresh_counts(conn: Any, rows: Sequence[Mapping[str, Any]], now: float) -> dict[tuple[str, str], int]:
    from hive.cp import branch_items

    out: dict[tuple[str, str], int] = {}
    for loop in ("merge_train", "closure_sweep", LOOP):
        try:
            history = await branch_items.refresh_history(conn, rows, now=now, window_s=86400.0, loop=loop)
        except Exception as exc:  # noqa: BLE001 - an unread history only means the handler's own cap holds alone
            LOGGER.warning("escalation: refresh history (%s) not read: %s", loop, exc)
            continue
        for key, past in history.items():
            out[key] = out.get(key, 0) + int(getattr(past, "count", 0) or 0)
    return out


async def decide(
    conn: Any,
    rows: Sequence[Mapping[str, Any]],
    *,
    now: float,
    bus: Any = None,
    get: Any = None,
    git_proof: Any = None,
    **_kwargs: Any,
) -> tuple[list[dict[str, Any]], str | None]:
    """One escalation pass over the lifecycle rows: ``(entries, skip_reason)``. Writes only its own progress ledger."""
    current = mode()
    if current == MODE_OFF:
        return [], f"kill switch {MODE_ENV}=off: the {LOOP} loop is silent"
    policy, policy_error = load_policy()
    candidates = [r for r in rows if isinstance(r, Mapping) and policy.class_of_state(_text(r.get("state")))]
    if not candidates:
        return [
            summary_entry({"mode": current, "policy": policy.digest, "candidates": 0}, policy_error=policy_error)
        ], None
    from hive.cp import branch_items, reviewer

    decisions = await read_decisions(conn, now=now)
    entered = {_text(r.get("job_id")): float(r.get("entered_at") or now) for r in candidates}
    history = fold_history(decisions, entered)
    digest_facts = fold_digests(decisions, entered, history)
    history = await sync_ledger(conn, history, entered, now=float(now), mode_=current)
    digests = await sync_digest_ledger(conn, digest_facts, entered, now=float(now), mode_=current)
    counts = hour_counts(decisions, now)
    hour_actions, hour_questions = counts["actions"], counts["questions"]
    # the route pick is only built when some row has reached its first rung
    due_review = any(
        now - float(r.get("entered_at") or now)
        >= (cp := policy.class_of_state(_text(r.get("state")))).sla_s * (cp.rungs[0].after_sla if cp.rungs else 0.0)
        for r in candidates
    )
    holders = branch_items.holders(rows, now=now)
    held = {job_id: holder.rule for job_id, holder in holders.items()}
    blockers, merge_active, merge_hold = await _merge_facts(conn, candidates, now)
    port = getattr(git_proof, "port", None)
    tips: dict[tuple[str, str], str | None] = {}
    refreshes: dict[tuple[str, str], int] = {}
    if port is not None:
        pairs = sorted(
            {
                (_text(r.get("repo")), _text(r.get("target_branch")))
                for r in candidates
                if blockers.get(_text(r.get("job_id")), ("",))[0] == "conflict"
                and _text(r.get("repo"))
                and _text(r.get("target_branch"))
            }
        )[:8]
        for pair in pairs:
            try:
                tips[pair] = (await asyncio.to_thread(port.current, *pair)) or None
            except Exception as exc:  # noqa: BLE001 - an unreadable tip skips the refresh rung, never the row
                LOGGER.warning("escalation: target tip %s not read: %s", pair, exc)
                tips[pair] = None
        if pairs:
            refreshes = await _refresh_counts(conn, rows, now)
    ctx = Context(
        now=float(now),
        policy=policy,
        mode=current,
        history=history,
        pick=await _picker(conn, float(now)) if due_review else None,
        tips=tips,
        git_port=port is not None,
        refreshes=refreshes,
        children=_bus_children(bus),
        bus_error=_bus_error(bus),
        blockers=blockers,
        held=held,
        open_questions=await _open_question_ids(conn),
        merge_active=merge_active,
        merge_hold=merge_hold,
        digest_seq=digests.seq,
        digest_last=digests.last,
        digest_covered=digests.covered,
        hour_actions=hour_actions,
        hour_questions=hour_questions,
        per_tick=cap(policy, "per_tick"),
        per_hour=cap(policy, "per_hour"),
        per_repo=cap(policy, "per_repo_per_tick"),
        questions_per_tick=cap(policy, "questions_per_tick"),
        questions_per_hour=cap(policy, "questions_per_hour"),
        strong_min=float(policy.caps.get("strong_min", 0.8)),
        max_rounds=reviewer.max_rounds(),
    )
    entries, summary = plan(rows, ctx)
    # Unknown timestamps cannot be aged out safely; surface them in the audit report for operator dating.
    summary["undated_delivered_holders"] = branch_items.undated_delivered_holders(rows)
    entries.append(summary_entry(summary, policy_error=policy_error))
    return entries, None


# ---------------------------------------------------------------------------
# The dashboard's view of the ladder: derived from the same decisions.
# ---------------------------------------------------------------------------


def row_view(hist: RowHistory | None, cp: ClassPolicy | None) -> dict[str, Any] | None:
    """``escalation_rung / action / at / next / would`` for one row, or ``None`` when the ladder never touched it."""
    if hist is None or hist.last is None:
        return None
    last = hist.last
    nxt = None
    if cp is not None:
        later = [r for r in cp.rungs if r.n > last["rung"]]
        if later:
            nxt = later[0].options[0].action
        elif last["action"] != ACT_ASK:
            nxt = ACT_ASK
    return {
        "escalation_rung": last["rung"],
        "escalation_action": last["action"],
        "escalation_at": last["at"],
        "escalation_next": nxt,
        "escalation_would": bool(last["would"]),
    }


async def read_views(conn: Any, rows: Iterable[Mapping[str, Any]], *, now: float) -> dict[str, dict[str, Any]]:
    """``job_id -> row_view`` for the lifecycle rows the ladder has decided about (read-only; ``{}`` on error)."""
    policy, _error = load_policy()
    rows = [r for r in rows if isinstance(r, Mapping)]
    entered = {_text(r.get("job_id")): float(r.get("entered_at") or 0.0) for r in rows}
    history = fold_history(await read_decisions(conn, now=now), entered)
    out: dict[str, dict[str, Any]] = {}
    for r in rows:
        job_id = _text(r.get("job_id"))
        view = row_view(history.get(job_id), policy.class_of_state(_text(r.get("state"))))
        if view is not None:
            out[job_id] = view
    return out


# ---------------------------------------------------------------------------
# The handlers: the existing ones, behind this loop's switch.
# ---------------------------------------------------------------------------


def _gated(handler: Callable[..., Any]) -> Callable[..., Any]:
    @functools.wraps(handler)
    async def wrapper(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Any:
        current = mode()
        if current != MODE_ON:
            raise live_registry.Refused(f"escalation_{current}")
        out = handler(client, entry, row)
        if inspect.isawaitable(out):
            out = await out
        return out

    return wrapper


_REGISTERED = False


def register_handlers() -> None:
    """Register the loop's handlers (once). The runner calls it; the bus, which only READS the ladder's
    decisions for the dashboard, never imports the handlers' modules."""
    global _REGISTERED
    if _REGISTERED:
        return
    from hive.cp import closure_sweep, live_reviewer

    live_registry.register(LOOP, ACT_SUBMIT_REVIEW, _gated(live_reviewer.submit_review))
    live_registry.register(LOOP, ACT_REROUTE_REVIEW, _gated(live_reviewer.reroute_review))
    live_registry.register(LOOP, ACT_FIX_ROUND, _gated(live_reviewer.fix_round))
    live_registry.register(LOOP, ACT_REFRESH, _gated(closure_sweep.request_refresh_core))
    _REGISTERED = True
