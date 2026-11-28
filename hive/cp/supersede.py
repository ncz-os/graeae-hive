"""Deterministic supersession proofs and hard age limits for the review/merge chain (operator 2026-11-13).

"The older the backlog gets the higher the risk of the code being superseded. We need a process that checks for
superseded code so we can remove older code from the review chain." and "We cannot have hours long and days long
gaps on review and merge."

Measured the same day (``GET /v1/cp/lifecycle``): awaiting_review 52 rows (oldest 157 h, SLA 2 h),
review_changes_requested 50 (43 h), merge_ready 70 (50 h, SLA 1 h), stale_approval 9 (15 h). The head of the line
moves; the OLD TAIL is stuck, and the older a row is the likelier its code was landed or replaced meanwhile.

This module is the pure half of the answer; ``hive.cp.closure_sweep`` runs it inside the closure sweep (no new loop)
and owns the live handlers. Everything here is deterministic -- no LLM -- and every git fact comes through ONE seam,
:class:`GitFacts`, over the ``run_git(repo, *args)`` port the merge train already uses
(``hive.cp.live_mergetrain.SshMergePort``: only the commands the repository host's forced command accepts).

The proofs (each returns ``{"kind", "evidence"}`` or ``None`` when refuted; a fact that cannot be read raises
:class:`ProofUnavailable` and the row FAILS OPEN -- it stays, parked with the reason):

* ``already_in_target`` -- every file the row changed (merge-base..head) has the same blob at the target tip, and
  merging the head into the tip changes nothing (the merge-tree result IS the tip's tree: the second check closes
  the rename/copy edge a path list alone cannot see); a head that is an ancestor of the tip is in it outright;
  A head whose changed paths differ from the target's blobs is ALSO proved when merging it into the tip is clean and
  the result IS the tip's tree (``via: tree_equivalent``): the target already carries every change under other
  commits and has edited the same files since, so a path-by-path blob comparison refutes what the merge shows to be
  a no-op (2026-11-15). The merge result, not a list of paths, is what "nothing left to land" means;
* ``already_in_lane_target`` -- the same proof as ``already_in_target``, made against the LANE's configured target
  (``Lane.target``) when the row's OWN base is not the lane's target (a retired branch, an integration line no lane
  merges into, ``main`` of a repository whose lane merges into another branch). Nothing merges into the row's own
  base, so the row can never "merge" there, but its work is in the lane target and nothing is lost by closing it
  (2026-11-14: 9 cix-installer rows, ``merge_train`` ``target_mismatch:head_in_target`` only ever *waited* for it);
* ``newer_sibling`` -- another non-closed row on the SAME repo and target, delivered later, whose changed-file set
  is a superset and whose tip contains this row's head OR whose files have identical blobs for every file this row
  changed;
* ``base_stale`` -- ``git merge-tree --write-tree`` conflicts with the target AND the row is older than
  ``HIVE_CP_STALE_BASE_AGE_S``: a CLASSIFICATION; the action is a refresh onto the current base, never a close;
* the branch-tip proofs (the closure sweep's existing ``superseded_on_branch`` extended to every review-chain
  phase): ``merged_via_tip`` (head inside the branch tip, the tip inside the target) and ``on_branch_tip`` (head
  inside the branch tip, the tip not merged and delivered by a newer open row).

The hard age limits are escalations, not alerts: an ``awaiting_review`` row past ``HIVE_CP_REVIEW_ESCALATE_S``
with no live review child gets a review on the best non-author route (the reviewer loop's own pick and gates);
past ``HIVE_CP_REVIEW_STALE_S`` with no verdict it is re-derived on the CURRENT base instead of waiting for a
review of old code; a ``merge_ready`` row past ``HIVE_CP_MERGE_ESCALATE_S`` gets its blocking reason classified
(``suite_unknown`` / ``needs_approval`` / ``target_mismatch`` / ``suite_red`` / ``conflict``), one decision per row
per hour, and a conflict is ``stale_base``.

``HIVE_CP_SUPERSEDE=off|dry_run|on`` (default ``dry_run``): ``off`` decides nothing, ``dry_run`` records every
decision as an observation naming the action it WOULD take, ``on`` emits the real actions (still behind the loop's
``HIVE_CP_LIVE_ACTIONS_CLOSURE_SWEEP`` allow-list and the handlers' own refusals). At most
``HIVE_CP_SUPERSEDE_MAX_PER_TICK`` (default 10) actions per tick. Lane B rows are never examined.
"""

from __future__ import annotations

import logging
import math
import os
import re
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from hive.core import lane_b
from hive.cp import sweep_kit

LOGGER = logging.getLogger("hive.cp.supersede")

LOOP = "closure_sweep"
ACTION_EXPLAINED = "decided"

MODE_ENV = "HIVE_CP_SUPERSEDE"
MODE_OFF, MODE_DRY_RUN, MODE_ON = "off", "dry_run", "on"
MODES = (MODE_OFF, MODE_DRY_RUN, MODE_ON)
STALE_BASE_AGE_ENV = "HIVE_CP_STALE_BASE_AGE_S"
REVIEW_ESCALATE_ENV = "HIVE_CP_REVIEW_ESCALATE_S"
REVIEW_STALE_ENV = "HIVE_CP_REVIEW_STALE_S"
MERGE_ESCALATE_ENV = "HIVE_CP_MERGE_ESCALATE_S"
MAX_PER_TICK_ENV = "HIVE_CP_SUPERSEDE_MAX_PER_TICK"
PROOFS_PER_TICK_ENV = "HIVE_CP_SUPERSEDE_PROOFS_PER_TICK"
TIME_BUDGET_ENV = "HIVE_CP_SUPERSEDE_TIME_BUDGET_S"
MERGE_WINDOW_ENV = "HIVE_CP_SUPERSEDE_MERGE_WINDOW_S"
#: a row left unproved (the per-tick proof or time budget ran out before it) longer than this is RECORDED as
#: overdue, once an hour, naming how long and why (default 24 h): a deferral is never silent past the ceiling
DEFER_MAX_ENV = "HIVE_CP_SUPERSEDE_DEFER_MAX_S"
#: the ``already_in_lane_target`` kind has its OWN switch (default OFF; only ``on``/``1``/``true``/``yes`` turn it on),
#: its own per-repository allow-list (default EMPTY = no repository) and its own per-tick cap
LANE_KIND_ENV = "HIVE_CP_SUPERSEDE_LANE_TARGET"
LANE_KIND_REPOS_ENV = "HIVE_CP_SUPERSEDE_LANE_TARGET_REPOS"
LANE_KIND_MAX_ENV = "HIVE_CP_SUPERSEDE_LANE_TARGET_MAX_PER_TICK"
#: the bus endpoint and the capability field a bus that knows the lane kind answers (``hive.bus.routers.system``)
BUS_VERSION_PATH = "/v1/version"

DEFAULT_STALE_BASE_AGE_S = 21600.0
DEFAULT_REVIEW_ESCALATE_S = 7200.0
DEFAULT_REVIEW_STALE_S = 21600.0
DEFAULT_MERGE_ESCALATE_S = 3600.0
DEFAULT_MAX_PER_TICK = 10
DEFAULT_PROOFS_PER_TICK = 40
DEFAULT_LANE_KIND_MAX_PER_TICK = 2
#: wall-clock seconds one tick may spend on git proofs (each is several ssh round trips; the runner's loops are
#: sequential, so a slow repository host must cost this pass rows, never the other loops their cadence)
DEFAULT_TIME_BUDGET_S = 45.0
#: a row the merge train took an action on this recently is left alone (a merge in progress does not change the bus
#: status, so the close's ``expected_status`` guard cannot see it)
DEFAULT_MERGE_WINDOW_S = 900.0
DEFAULT_DEFER_MAX_S = 86400.0

#: the review chain's phases this pass sweeps (``stale_base`` is the lifecycle's own phase for the (c) class)
PHASES = frozenset({"awaiting_review", "review_changes_requested", "stale_approval", "merge_ready", "stale_base"})
#: the states a row may hold and still be a superseding "owner" or sibling (delivered, not closed, not merged)
OWNER_STATES = PHASES | {"checking", "in_review", "needs_human", "blocked_infra"}
#: bus statuses of a delivered row (``done`` = the worker finished; the lifecycle holds it unmerged)
DELIVERED_STATUSES = frozenset({"needs-review", "done"})
#: the states a row may be in to SUPERSEDE another (a newer sibling or the owner of a branch tip), and how far along
#: the review chain each is: a row is only ever superseded by one at least as far along. Everything else
#: (changes requested, needs_human, blocked_infra, checking, stale_base) can supersede nothing.
RANKS: dict[str, int] = {"awaiting_review": 1, "in_review": 1, "stale_approval": 2, "merge_ready": 3}
SIBLING_STATES = frozenset(RANKS)
REPORT_KIND_PREFIXES = ("review:", "verify:", "triage:")
LIVE_CHILD_STATUSES = frozenset({"queued", "offered", "claimed", "running"})

KIND_ALREADY_IN_TARGET = "already_in_target"
KIND_NEWER_SIBLING = "newer_sibling"
KIND_BASE_STALE = "base_stale"
KIND_MERGED_VIA_TIP = "merged_via_tip"
KIND_ON_BRANCH_TIP = "on_branch_tip"
KIND_ALREADY_IN_LANE_TARGET = "already_in_lane_target"
#: the kinds that CLOSE a row (``base_stale`` never does)
CLOSE_KINDS = (
    KIND_ALREADY_IN_TARGET,
    KIND_NEWER_SIBLING,
    KIND_MERGED_VIA_TIP,
    KIND_ON_BRANCH_TIP,
    KIND_ALREADY_IN_LANE_TARGET,
)
#: the one ``git_proven`` value every close carries (the bus checks it)
PROVEN = "supersession proof"
#: per kind, the evidence fields a close must name (the handler and the bus both refuse a proof without them)
REQUIRED_FIELDS: dict[str, tuple[str, ...]] = {
    KIND_ALREADY_IN_TARGET: ("head_sha", "target_tip"),
    KIND_MERGED_VIA_TIP: ("head_sha", "target_tip", "branch_tip"),
    KIND_NEWER_SIBLING: ("head_sha", "superseded_by", "sibling_head"),
    KIND_ON_BRANCH_TIP: ("head_sha", "superseded_by", "branch_tip"),
    # the proof names the lane target it was made against (the handler re-reads THAT tip before the close)
    KIND_ALREADY_IN_LANE_TARGET: ("head_sha", "target_tip", "target_branch", "lane_target"),
}
#: the evidence fields copied into the bus row's ``closure_evidence``
EVIDENCE_FIELDS = (
    "head_sha",
    "judged_head",
    "own_state",
    "proved_at",
    "cache_hit",
    "files",
    "tree",
    "target_tree",
    "review_children",
    "sibling_state",
    "sibling_rank",
    "owner_state",
    "owner_rank",
    "target_tip",
    "target_branch",
    "merge_base",
    "files_checked",
    "via",
    "branch_tip",
    "head_branch",
    "superseded_by",
    "sibling_head",
    "tip_unmerged",
    "lane_target",
    "own_target",
)

ACT_CLOSE = "close_superseded_by_proof"
ACT_CANCEL_CHILD = "cancel_superseded_review_child"
ACT_REFRESH = "request_refresh"
ACT_SUBMIT_REVIEW = "submit_review"

RULE_SUPERSEDED = "closure_sweep:superseded:"  # + kind
RULE_BASE_STALE = "closure_sweep:base_stale"
RULE_REVIEW_ESCALATE = "closure_sweep:review_escalate"
RULE_REVIEW_REDERIVE = "closure_sweep:review_rederive"
RULE_MERGE_BLOCKED = "closure_sweep:merge_blocked"
RULE_UNAVAILABLE = "closure_sweep:supersede_unavailable"
RULE_HEAD_MISMATCH = "closure_sweep:supersede_head_mismatch"
RULE_MERGE_ACTIVE = "closure_sweep:supersede_merge_active"
RULE_UNDONE = "closure_sweep:supersede_undone"
#: the lane proof holds but one of the kind's gates (switch, repository allow-list, bus capability) is closed: an
#: OBSERVATION naming what a close would be and which gate refuses it, never an action (2026-11-15)
RULE_LANE_GATED = "closure_sweep:supersede_lane_gated"
#: a row left unproved past ``Config.defer_max_s``: the recorded reason (per row, hourly)
RULE_DEFERRED_OVERDUE = "closure_sweep:supersede_deferred_overdue"
#: a row whose target IS its own branch (a fix-round child: base == head) is not "in" a target it owns
RULE_SELF_TARGET = "closure_sweep:supersede_self_target"
#: a target that is not a merge lane's target (nothing merges into it, so nothing is "merged" there)
RULE_TARGET_NOT_LANE = "closure_sweep:supersede_target_not_lane"
#: a target ref that does not exist in the repository (a retired integration branch)
RULE_STALE_TARGET = "closure_sweep:supersede_stale_target"
#: a target that is not a valid branch name (a revision suffix such as ``hv/x~0`` or ``hv/x^{}`` resolves to the row's
#: own tip through ``rev-parse``)
RULE_BAD_TARGET = "closure_sweep:supersede_bad_target"
#: the ``closure_evidence.by`` of the close handler: the only close an undo or a child's cancel recognises
CLOSE_BY = "closure_sweep/close_superseded_by_proof"

#: a proof answer (a definite one: never a transport failure) is reused this long, so the per-tick proof budget
#: reaches the rows behind the oldest ones instead of re-proving the same unprovable head every tick
PROOF_TTL_S = 1800.0
PROOF_CACHE_MAX = 4096
#: the newest N newer siblings one row is compared against
MAX_SIBLINGS = 12
#: how many compared paths a close's evidence names
FILES_RECORDED = 50
#: how many already-closed parents one tick follows up (their still-open review children are cancelled)
MAX_CHILD_FOLLOWUPS = 25
#: a closed parent found to have no open review child is not read again for this long (in process memory)
FOLLOWUP_RECHECK_S = 3600.0
#: the in-memory "no open child" set keeps entries this long and this many
NO_CHILDREN_TTL_S = 86400.0
NO_CHILDREN_MAX = 5000
#: the merge train's refresh cap (``hive.cp.live_mergetrain.REFRESH_CAP_PER_DAY``): never exceeded from here either
REFRESH_CAP_PER_DAY = 3

_SHA = re.compile(r"^(?:[0-9a-f]{40}|[0-9a-f]{64})$")
_PROOFS: dict[tuple, tuple[float, dict]] = {}
#: ``job id -> when a definite verdict (a proof, a cached proof or a classification) last covered it``: the pass
#: proves the least recently covered rows first, so the proof budget walks the whole backlog instead of re-serving
#: the oldest rows (a ceiling of ceil(rows / proofs_per_tick) passes for a row to be reached)
_LAST_PROVED: dict[str, float] = {}
#: ``job id -> since when it has been deferred`` (process memory; cleared when a verdict covers it)
_DEFERRED_SINCE: dict[str, float] = {}
STATE_MAX = 20000


# ---------------------------------------------------------------------------
# switches
# ---------------------------------------------------------------------------


def mode(env: Mapping[str, str] | None = None) -> str:
    """``off`` / ``dry_run`` / ``on``; anything else (and unset) is ``dry_run``: never silently live."""
    source = os.environ if env is None else env
    raw = str(source.get(MODE_ENV) or "").strip().lower()
    return raw if raw in MODES else MODE_DRY_RUN


def _number(env: Mapping[str, str], name: str, default: float) -> float:
    try:
        value = float(str(env.get(name) or "").strip() or default)
    except (TypeError, ValueError):
        return default
    # ``inf`` / ``nan`` are not settings (``int(inf)`` raises in ``config()``)
    return value if math.isfinite(value) and value > 0 else default


@dataclass(frozen=True)
class Config:
    mode: str = MODE_DRY_RUN
    stale_base_age_s: float = DEFAULT_STALE_BASE_AGE_S
    review_escalate_s: float = DEFAULT_REVIEW_ESCALATE_S
    review_stale_s: float = DEFAULT_REVIEW_STALE_S
    merge_escalate_s: float = DEFAULT_MERGE_ESCALATE_S
    max_per_tick: int = DEFAULT_MAX_PER_TICK
    proofs_per_tick: int = DEFAULT_PROOFS_PER_TICK
    time_budget_s: float = DEFAULT_TIME_BUDGET_S
    merge_active_window_s: float = DEFAULT_MERGE_WINDOW_S
    defer_max_s: float = DEFAULT_DEFER_MAX_S
    #: ``already_in_lane_target`` is proposed only when ALL hold: this switch, the repository in ``lane_kind_repos``
    #: and a bus that advertises the kind (``Context.bus_lane_kind``); closes of the kind are capped separately
    lane_kind_on: bool = False
    lane_kind_repos: frozenset[str] = frozenset()
    lane_kind_max_per_tick: int = DEFAULT_LANE_KIND_MAX_PER_TICK


def lane_kind_switch(env: Mapping[str, str] | None = None) -> bool:
    """``HIVE_CP_SUPERSEDE_LANE_TARGET``: ON only for ``on`` / ``1`` / ``true`` / ``yes``; anything else is off."""
    source = os.environ if env is None else env
    return str(source.get(LANE_KIND_ENV) or "").strip().lower() in ("on", "1", "true", "yes")


def lane_kind_repo_set(env: Mapping[str, str] | None = None) -> frozenset[str]:
    """``HIVE_CP_SUPERSEDE_LANE_TARGET_REPOS``: comma-separated repository names (lower-cased); unset = none."""
    source = os.environ if env is None else env
    return frozenset(p.strip().lower() for p in str(source.get(LANE_KIND_REPOS_ENV) or "").split(",") if p.strip())


def lane_kind_allowed(repo: str, env: Mapping[str, str] | None = None) -> bool:
    """Whether the lane kind may be proposed or executed for ``repo`` (the switch AND the allow-list)."""
    return lane_kind_switch(env) and str(repo or "").strip().lower() in lane_kind_repo_set(env)


def bus_lane_kind_capable(payload: Any) -> bool:
    """Whether a ``GET /v1/version`` answer says the bus knows the ``already_in_lane_target`` kind.

    A bus without the kind (an older deploy: no ``capabilities`` field, or a list without the kind) answers no,
    and so does anything that is not the expected shape. See the order trap in the supersede docs.
    """
    caps = payload.get("capabilities") if isinstance(payload, Mapping) else None
    kinds = caps.get("supersede_kinds") if isinstance(caps, Mapping) else None
    return isinstance(kinds, (list, tuple)) and KIND_ALREADY_IN_LANE_TARGET in kinds


def _count(env: Mapping[str, str], name: str, default: int) -> int:
    """A non-negative integer; ``0`` is a real value (no proofs), anything unreadable is the default."""
    raw = str(env.get(name) or "").strip()
    try:
        value = int(float(raw)) if raw else default
    except (TypeError, ValueError, OverflowError):  # ``inf`` is a float that no int can hold
        return default
    return value if value >= 0 else default


def config(env: Mapping[str, str] | None = None) -> Config:
    source = os.environ if env is None else env
    return Config(
        mode=mode(source),
        stale_base_age_s=_number(source, STALE_BASE_AGE_ENV, DEFAULT_STALE_BASE_AGE_S),
        review_escalate_s=_number(source, REVIEW_ESCALATE_ENV, DEFAULT_REVIEW_ESCALATE_S),
        review_stale_s=_number(source, REVIEW_STALE_ENV, DEFAULT_REVIEW_STALE_S),
        merge_escalate_s=_number(source, MERGE_ESCALATE_ENV, DEFAULT_MERGE_ESCALATE_S),
        max_per_tick=int(_number(source, MAX_PER_TICK_ENV, DEFAULT_MAX_PER_TICK)),
        proofs_per_tick=_count(source, PROOFS_PER_TICK_ENV, DEFAULT_PROOFS_PER_TICK),
        time_budget_s=_number(source, TIME_BUDGET_ENV, DEFAULT_TIME_BUDGET_S),
        merge_active_window_s=_number(source, MERGE_WINDOW_ENV, DEFAULT_MERGE_WINDOW_S),
        defer_max_s=_number(source, DEFER_MAX_ENV, DEFAULT_DEFER_MAX_S),
        lane_kind_on=lane_kind_switch(source),
        lane_kind_repos=lane_kind_repo_set(source),
        lane_kind_max_per_tick=_count(source, LANE_KIND_MAX_ENV, DEFAULT_LANE_KIND_MAX_PER_TICK),
    )


# ---------------------------------------------------------------------------
# the git seam
# ---------------------------------------------------------------------------


class ProofUnavailable(Exception):
    """A git fact could not be read (transport, an unknown object, an old git): the row stays, parked."""


class BudgetExpired(ProofUnavailable):
    """The tick's wall-clock budget ran out between two git calls of one proof: the row is abandoned, parked."""


class StaleTarget(ProofUnavailable):
    """The row's target ref does not exist in the repository: classified, never closed or refreshed."""


class NotLaneTarget(ProofUnavailable):
    """The row's target is not a merge lane's target: nothing merges into it, so nothing is proved against it."""


class HeadMismatch(ProofUnavailable):
    """The row's own delivered head and the head it is judged at disagree: nothing is proved or closed."""


#: git answers about immutable objects (both arguments full shas) never change: kept for the process's life, bounded
_IMMUTABLE: dict[tuple, Any] = {}
IMMUTABLE_MAX = 16384


def _remember(key: tuple, compute: Callable[[], Any]) -> Any:
    """``compute()`` once per ``key`` while every revision in the key is a full object name (else every time)."""
    if not all(_is_sha(part) for part in key[2:]):
        return compute()
    if key in _IMMUTABLE:
        return _IMMUTABLE[key]
    answer = compute()
    if len(_IMMUTABLE) >= IMMUTABLE_MAX:
        _IMMUTABLE.clear()
    _IMMUTABLE[key] = answer
    return answer


class GitFacts:
    """Typed answers over a ``run_git(repo, *args) -> (code, stdout, stderr)`` port.

    A refuted question is an answer (``False`` / ``None``); anything the port cannot answer -- an exception, an
    unexpected exit code, output that is not what the command prints -- is :class:`ProofUnavailable`, so no proof
    ever reads a failure as a negative OR a positive. The ``resolve`` of one ref is remembered for the instance's
    life (one tick): a ref moves between ticks, never inside one.
    """

    def __init__(self, port: Any, *, clock: Callable[[], float] = time.monotonic) -> None:
        self.port = port
        self._refs: dict[tuple[str, str], str | None] = {}
        #: the HARD wall-clock limit (``decide`` sets it): checked before EVERY git call, so one proof of dozens of
        #: ssh round trips cannot outlive the tick's budget
        self.clock = clock
        self.deadline: float | None = None

    def _run(self, repo: str, *args: str) -> tuple[int, str, str]:
        if self.deadline is not None and self.clock() >= self.deadline:
            raise BudgetExpired("time budget exhausted")
        try:
            code, out, err = self.port.run_git(repo, *args)
        except Exception as exc:  # noqa: BLE001 - every transport failure is "unknown", never a fact
            raise ProofUnavailable(f"git {args[0]}: {type(exc).__name__}: {exc}"[:240]) from exc
        return int(code), str(out or "").strip(), str(err or "").strip()

    def resolve(self, repo: str, rev: str) -> str | None:
        """The full object name ``rev`` names, or ``None`` when it does not exist."""
        key = (repo, rev)
        if key in self._refs:
            return self._refs[key]
        code, out, err = self._run(repo, "rev-parse", "--verify", "-q", rev)
        if code == 1:
            answer = None
        elif code == 0 and out and _SHA.fullmatch(out.splitlines()[0].strip().lower()):
            answer = out.splitlines()[0].strip().lower()
        else:
            raise ProofUnavailable(f"git rev-parse {rev}: exit {code} {err[:120]}")
        self._refs[key] = answer
        return answer

    def is_ancestor(self, repo: str, ancestor: str, descendant: str) -> bool:
        return _remember(
            ("ancestor", repo, ancestor, descendant), lambda: self._is_ancestor(repo, ancestor, descendant)
        )

    def _is_ancestor(self, repo: str, ancestor: str, descendant: str) -> bool:
        code, _out, err = self._run(repo, "merge-base", "--is-ancestor", ancestor, descendant)
        if code == 0:
            return True
        if code == 1:
            return False
        raise ProofUnavailable(f"git merge-base --is-ancestor: exit {code} {err[:120]}")

    def merge_base(self, repo: str, left: str, right: str) -> str | None:
        return _remember(("base", repo, left, right), lambda: self._merge_base(repo, left, right))

    def _merge_base(self, repo: str, left: str, right: str) -> str | None:
        code, out, err = self._run(repo, "merge-base", left, right)
        if code == 1:
            return None
        if code == 0 and out and _SHA.fullmatch(out.splitlines()[0].strip().lower()):
            return out.splitlines()[0].strip().lower()
        raise ProofUnavailable(f"git merge-base: exit {code} {err[:120]}")

    def changed(self, repo: str, left: str, right: str) -> frozenset[str]:
        """The paths whose content differs between two commits (``git diff --name-only``)."""
        return _remember(("changed", repo, left, right), lambda: self._changed(repo, left, right))

    def _changed(self, repo: str, left: str, right: str) -> frozenset[str]:
        code, out, err = self._run(repo, "diff", "--name-only", left, right)
        if code != 0:
            raise ProofUnavailable(f"git diff --name-only: exit {code} {err[:120]}")
        return frozenset(line for line in out.splitlines() if line.strip())

    def merge_tree(self, repo: str, target: str, head: str) -> tuple[bool, str]:
        """``(clean, tree)`` of merging ``head`` into ``target`` (``git merge-tree --write-tree``).

        Exit 1 is a CONFLICT (the tree line is still printed); exit 1 without a tree line (an unknown
        revision) and anything else is unknown. The same reading as ``SshMergePort._merge_tree``.
        """
        return _remember(("tree", repo, target, head), lambda: self._merge_tree(repo, target, head))

    def _merge_tree(self, repo: str, target: str, head: str) -> tuple[bool, str]:
        code, out, err = self._run(repo, "merge-tree", "--write-tree", "--no-messages", target, head)
        tree = ""
        for line in out.splitlines():
            candidate = line.strip().lower()
            if _SHA.fullmatch(candidate):
                tree = candidate
                break
        if not tree or code not in (0, 1):
            raise ProofUnavailable(f"git merge-tree: exit {code} {err[:120]}")
        return code == 0, tree


# ---------------------------------------------------------------------------
# the proofs
# ---------------------------------------------------------------------------


def _proof(kind: str, **evidence: Any) -> dict[str, Any]:
    return {"kind": kind, "evidence": {"kind": kind, **evidence}}


def _is_sha(value: Any) -> bool:
    return bool(_SHA.fullmatch(str(value or "").strip().lower()))


def prove_already_in_target(git: GitFacts, repo: str, head: str, target_tip: str) -> dict[str, Any] | None:
    """(a) the row's whole change is already in the target (``None`` when refuted).

    A head that is an ancestor of the tip is in it. Otherwise merging the head into the tip must change nothing:
    the merge-tree result must be exactly the tip's tree (and clean). ``via`` says how strong the path evidence is:

    * ``blobs`` -- every file changed between the merge base and the head also has the SAME blob at the tip;
    * ``no_net_change`` -- the head's tree equals its merge base, nothing to land;
    * ``tree_equivalent`` -- some changed file's blob differs between head and tip (the target has edited it since,
      or landed the change as other commits) yet the merge is clean and a no-op. The old rule refuted this case on
      the path list alone although the merge shows the tip already holds every change (2026-11-15).

    The tree check is what catches a rename whose old path the target still holds, which a path list cannot see; a
    conflict, or a result tree that is not the tip's, refutes every ``via``.
    """
    if git.is_ancestor(repo, head, target_tip):
        return _proof(KIND_ALREADY_IN_TARGET, head_sha=head, target_tip=target_tip, via="ancestor", files_checked=0)
    base = git.merge_base(repo, head, target_tip)
    if base is None:
        return None
    own = git.changed(repo, base, head)
    blobs_equal = not (own & git.changed(repo, target_tip, head))
    clean, tree = git.merge_tree(repo, target_tip, head)
    target_tree = git.resolve(repo, f"{target_tip}^{{tree}}")
    if not clean or tree != target_tree:
        return None
    return _proof(
        KIND_ALREADY_IN_TARGET,
        head_sha=head,
        target_tip=target_tip,
        merge_base=base,
        # a head whose tree equals its merge base changes nothing: there is nothing left to land
        via=("no_net_change" if not own else "blobs" if blobs_equal else "tree_equivalent"),
        files_checked=len(own),
        # the audit trail: the paths compared (capped) and the two trees the check ended on. Per-file blob ids need
        # ``rev-parse <rev>:<path>``, which the repository host's forced command does not accept.
        files=sorted(own)[:FILES_RECORDED],
        tree=tree,
        target_tree=target_tree,
    )


def prove_already_in_lane_target(
    git: GitFacts, repo: str, head: str, lane_target: str, lane_tip: str, own_target: str
) -> dict[str, Any] | None:
    """(a') the row's whole change is already in the LANE's target (``None`` when refuted).

    Exactly :func:`prove_already_in_target`'s test, made against the lane target tip instead of the row's own base,
    and named for what it proves: the evidence carries ``target_branch`` / ``lane_target`` (the branch proved
    against, which the close handler re-reads before it closes) and ``own_target`` (the base the row named).
    """
    proof = prove_already_in_target(git, repo, head, lane_tip)
    if proof is None:
        return None
    evidence = {k: v for k, v in proof["evidence"].items() if k != "kind"}
    return _proof(
        KIND_ALREADY_IN_LANE_TARGET,
        **evidence,
        target_branch=lane_target,
        lane_target=lane_target,
        own_target=own_target,
    )


def delivered_at(row: Mapping[str, Any]) -> float:
    """When the row delivered: ``ended_at``, else the UUIDv7 time of its id, else ``0`` (oldest)."""
    ended = row.get("ended_at")
    if isinstance(ended, (int, float)) and not isinstance(ended, bool) and ended > 0:
        return float(ended)
    jid = str(row.get("job_id") or row.get("id") or "").replace("-", "")
    if len(jid) == 32 and jid[12] == "7":
        try:
            return int(jid[:12], 16) / 1000.0
        except ValueError:
            pass
    return 0.0


def _job_id(row: Mapping[str, Any]) -> str:
    return str(row.get("job_id") or row.get("id") or "").strip()


def rank(row: Mapping[str, Any]) -> int:
    """How far along the review chain a row is (:data:`RANKS`); a row outside the set ranks 1.

    A row may be superseded only by one at least as far along, so an approved ``merge_ready`` row is never dropped
    for a newer row still waiting on its review.
    """
    return RANKS.get(str(row.get("state") or ""), 1)


def can_supersede(row: Mapping[str, Any], other: Mapping[str, Any]) -> bool:
    """Whether ``other`` may supersede ``row``: an eligible state, and at least as far along."""
    return str(other.get("state") or "") in SIBLING_STATES and rank(other) >= rank(row)


def _newer(row: Mapping[str, Any], other: Mapping[str, Any]) -> bool:
    """Whether ``other`` was delivered after ``row`` (ties broken by id so exactly one of a pair is newer)."""
    return (delivered_at(other), _job_id(other)) > (delivered_at(row), _job_id(row))


def prove_newer_sibling(
    git: GitFacts,
    repo: str,
    row: Mapping[str, Any],
    siblings: Iterable[Mapping[str, Any]],
    target_tip: str,
) -> dict[str, Any] | None:
    """(b) a newer non-closed row on the same repo and target covers everything this row changed.

    ``siblings`` are the candidate rows (same repo and target, delivered work, not closed); only those delivered
    AFTER ``row`` and at least as far along the review chain (an approved ``merge_ready`` row is never dropped for
    a sibling still awaiting review) count, newest first, at most :data:`MAX_SIBLINGS`. A sibling covers the row when its changed-file
    set is a superset AND either its head contains this row's head (``tip_contains_head``) or every file this row
    changed has an identical blob at the sibling's head (``same_blobs``).
    """
    head = str(row.get("head_sha") or "").strip().lower()
    base = git.merge_base(repo, head, target_tip)
    if base is None:
        return None
    own = git.changed(repo, base, head)
    if not own:
        return None
    me = _job_id(row)
    newer = sorted(
        (
            s
            for s in siblings
            if _job_id(s) != me and _is_sha(s.get("head_sha")) and _newer(row, s) and can_supersede(row, s)
        ),
        key=lambda s: (delivered_at(s), _job_id(s)),
        reverse=True,
    )[:MAX_SIBLINGS]
    for sibling in newer:
        theirs_head = str(sibling.get("head_sha") or "").strip().lower()
        theirs_base = git.merge_base(repo, theirs_head, target_tip)
        if theirs_base is None or not own <= git.changed(repo, theirs_base, theirs_head):
            continue
        if git.is_ancestor(repo, head, theirs_head):
            via = "tip_contains_head"
        elif not (git.changed(repo, head, theirs_head) & own):
            via = "same_blobs"
        else:
            continue
        return _proof(
            KIND_NEWER_SIBLING,
            head_sha=head,
            superseded_by=_job_id(sibling),
            sibling_head=theirs_head,
            via=via,
            files_checked=len(own),
            target_tip=target_tip,
            sibling_state=str(sibling.get("state") or ""),
            sibling_rank=rank(sibling),
        )
    return None


def prove_branch_tip(
    git: GitFacts,
    repo: str,
    head: str,
    branch: str,
    target_tip: str,
    owners: Iterable[Mapping[str, Any]] = (),
    *,
    row: Mapping[str, Any] | None = None,
) -> dict[str, Any] | None:
    """(d) the closure sweep's existing proofs, for every review-chain phase.

    The head is an ancestor of a DIFFERENT commit the branch holds now (its tip). If that tip is in the target
    the head is merged through it (``merged_via_tip``); if not, it is superseded only when a NEWER open row
    delivers exactly that tip (``on_branch_tip``) -- a tip nobody visible delivers is an unknown owner and proves
    nothing, exactly as ``closure_sweep``'s own rule. The owner must be an eligible state and at least as far along
    as ``row`` (:func:`can_supersede`); ``merged_via_tip`` needs no owner, the work is in the target.
    """
    tip = git.resolve(repo, f"refs/heads/{branch}")
    if tip is None or tip == head or not git.is_ancestor(repo, head, tip):
        return None
    if git.is_ancestor(repo, tip, target_tip):
        return _proof(KIND_MERGED_VIA_TIP, head_sha=head, branch_tip=tip, target_tip=target_tip, head_branch=branch)
    me = row or {}
    for owner in owners:
        if str(owner.get("head_sha") or "").strip().lower() == tip and can_supersede(me, owner):
            return _proof(
                KIND_ON_BRANCH_TIP,
                head_sha=head,
                branch_tip=tip,
                head_branch=branch,
                superseded_by=_job_id(owner),
                owner_state=str(owner.get("state") or ""),
                owner_rank=rank(owner),
                tip_unmerged=True,
                target_tip=target_tip,
            )
    return None


def base_conflict(git: GitFacts, repo: str, head: str, target_tip: str) -> bool:
    """(c) whether ``git merge-tree --write-tree`` conflicts merging the head into the target tip."""
    clean, _tree = git.merge_tree(repo, target_tip, head)
    return not clean


# ---------------------------------------------------------------------------
# the merge-ready block classification
# ---------------------------------------------------------------------------

#: what the merge train's latest decision (rule, the handler's ``live_refused``, ``standing_refused``) means
_BLOCK_NAMES: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("conflict", ("not_fast_forward", "refresh_cap", "refresh_open", "stale_base", "merge_conflict")),
    ("target_mismatch", ("target_mismatch", "base_not_target", "no_target")),
    ("suite_red", ("suite_red", "verification_not_passed")),
    (
        "suite_unknown",
        (
            "suite_unknown",
            "not_verified_at_head",
            "no_verification_suite",
            "merged_tree_unverified",
            "merged_tree_unverifiable",
            "merged_tree_verification",
        ),
    ),
    (
        "needs_approval",
        (
            "no_approval",
            "no_non_author_approval",
            "lane_not_applied",
            "lane_policy_never",
            "policy_never",
            "policy_approval",
            "needs_strong_review",
            "advisory_approve",
            "not_review_approved",
            "review_not_at_head",
            "engine_needs_approval",
            "lane_auto_off",
            "auto_approve_off",
        ),
    ),
)


def classify_merge_block(latest: Mapping[str, Any] | None, *, conflict: bool | None = None) -> tuple[str, str]:
    """``(class, why)`` for a merge_ready row past its SLA, from git and the train's own latest decision.

    ``conflict`` is the merge-tree answer (``True`` = conflicts). The classes are ``conflict``,
    ``target_mismatch``, ``suite_red``, ``suite_unknown``, ``needs_approval`` and ``unclassified`` (no decision of
    the merge train on record, or one this table does not know).
    """
    if conflict is True:
        return "conflict", "git merge-tree conflicts with the target"
    if not isinstance(latest, Mapping) or not latest:
        return "unclassified", "no merge_train decision on record"
    rule = str(latest.get("rule") or "").lower()
    inputs = latest.get("inputs") if isinstance(latest.get("inputs"), Mapping) else {}
    outcome = latest.get("outcome") if isinstance(latest.get("outcome"), Mapping) else {}
    tokens = {
        str(value).strip().lower()
        for value in (outcome.get("live_refused"), inputs.get("standing_refused"), inputs.get("stale_base"))
        if value and not isinstance(value, Mapping)
    }
    for klass, names in _BLOCK_NAMES:
        for name in names:
            if name in rule or name in tokens:
                return klass, f"merge_train {rule or '?'} {sorted(tokens)[0] if tokens else ''}".strip()
    if str(latest.get("tier") or "") == "needs_approval":
        return "needs_approval", f"merge_train {rule or '?'} needs a recorded approval"
    return "unclassified", f"merge_train {rule or '?'}"


# ---------------------------------------------------------------------------
# the decide
# ---------------------------------------------------------------------------


@dataclass
class Context:
    """What one tick's pass reads, all injected: the git seam, the clock, the config and the loop's own facts."""

    git: GitFacts
    now: float
    cfg: Config = field(default_factory=Config)
    #: parent job id -> its child rows (``kind``, ``status``, ``repo``): the open review children to cancel
    children: Mapping[str, Sequence[Mapping[str, Any]]] = field(default_factory=dict)
    #: job id -> the merge train's latest decision (``rule``, ``inputs``, ``outcome``)
    merge_blocks: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    #: job id -> when the merge train last took an ACTION (not an observation) on it
    merge_activity: Mapping[str, float] = field(default_factory=dict)
    #: repo (lane name) -> the branch patterns its merge lane merges into (``merge_lanes.Lane.targets``): a
    #: ``merged_via_tip`` / ``already_in_target`` proof is only meaningful against one of these. Empty = no lane
    #: is known and every row is parked (the safe way for a broken wiring to fail).
    lane_targets: Mapping[str, Sequence[str]] = field(default_factory=dict)
    #: repo (lane name) -> the lane's CONFIGURED target branch (``Lane.target``, one concrete branch): the branch a
    #: row whose own base is not a lane target is also proved against (``already_in_lane_target``). Empty = no such
    #: proof (the behaviour before 2026-11-14).
    lane_target: Mapping[str, str] = field(default_factory=dict)
    #: whether the bus this pass closes through advertises the ``already_in_lane_target`` kind (the sweep probes
    #: ``GET /v1/version``); False (the default, and any failed probe) = the kind is never proposed. A bus that
    #: does not know the kind would cancel a needs-review row WITHOUT the server-side re-checks.
    bus_lane_kind: bool = False
    #: parent job id -> the supersession kind of its EXECUTED close: the review children still open are cancelled
    #: on a later tick, once the bus has confirmed the close (the child's handler re-reads the parent)
    closed_by_supersession: Mapping[str, str] = field(default_factory=dict)
    #: ``parent id -> its review children`` read PER ROW (the sweep's guarded children listing); ``None`` = the
    #: listing could not be trusted. Unset: ``children`` (the tick's window) answers.
    children_of: Callable[[str], Sequence[Mapping[str, Any]] | None] | None = None
    #: ``row -> the reviewer loop's route pick inputs`` or ``None`` (no non-author route); unset = no escalation
    pick_review: Callable[[Mapping[str, Any]], Mapping[str, Any] | None] | None = None
    #: ``(repo, branch) -> refreshes submitted in the last 24 h`` (the durable half of the refresh cap)
    refreshes_24h: Mapping[tuple[str, str], int] = field(default_factory=dict)
    #: monotonic seconds; injected so the time budget is testable
    clock: Callable[[], float] = time.monotonic


def new_summary() -> dict[str, Any]:
    return {
        "scanned": 0,
        "lane_b": 0,
        "proofs": 0,
        "cached": 0,
        "deferred": 0,
        "unavailable": 0,
        "abandoned": 0,
        "merge_active": 0,
        "undone": 0,
        "self_target": 0,
        "target_not_lane": 0,
        "stale_target": 0,
        "bad_target": 0,
        "target_not_lane_by_class": {},
        "deferred_overdue": 0,
        "oldest_deferred_s": 0,
        "lane_kind_gated": 0,
        "by_via": {},
        "rules": {},
        "proofs_disabled": False,
        "closed": 0,
        "would_close": 0,
        "lane_kind_closed": 0,
        "lane_kind_would_close": 0,
        "lane_kind_capped": 0,
        "children_cancelled": 0,
        "base_stale": 0,
        "review_escalated": 0,
        "rederived": 0,
        "merge_blocked": {},
        "capped": 0,
    }


#: followed-up parents that had no open review child: ``parent id -> when`` (process memory)
_NO_OPEN_CHILDREN: dict[str, float] = {}


def _is_lane_target(ctx: Context, repo: str, target: str) -> bool:
    """Whether ``target`` is one of the branches ``repo``'s merge lane merges into (``Lane.targets`` patterns)."""
    target = norm_target(target)
    for pattern in ctx.lane_targets.get(repo, ()):
        pattern = norm_target(pattern)
        if (pattern.endswith("*") and target.startswith(pattern[:-1])) or target == pattern:
            return True
    return False


def _matches_lane_ci(ctx: Context, repo: str, target: str) -> bool:
    """Whether ``target`` matches one of ``repo``'s lane target patterns when case is ignored (and ``refs/heads/``).

    Git refs are case-sensitive, so ``Release/x`` is not the lane's ``release/x`` and the exact test above says no; but
    a row whose base is a misspelling of a lane target is a row for THAT lane's branch whose work is not in it, and the
    lane proof (the row's change is in the lane's OTHER target) must never be made for it.
    """
    key = _target_key(target)
    for pattern in ctx.lane_targets.get(repo, ()):
        pattern = _target_key(pattern)
        if (pattern.endswith("*") and key.startswith(pattern[:-1])) or key == pattern:
            return True
    return False


_BAD_REF_PARTS = ("..", "//", "@{", "~", "^", ":", "?", "*", "[", "\\", " ")


def bad_ref_name(name: str) -> bool:
    """Whether ``name`` fails ``git check-ref-format --branch`` or carries revision syntax (``~``, ``^``, ``@{``, ``:``).

    ``git rev-parse --verify refs/heads/hv/x~0`` answers the tip of ``hv/x``: a target spelled like that would read
    as an existing ref that is the row's own branch. Checked without asking git, so it is also the cheap path.
    """
    if not name or name == "@" or name.startswith(("-", "/")) or name.endswith(("/", ".", ".lock")):
        return True
    if any(part in name for part in _BAD_REF_PARTS) or any(ord(c) < 32 or c == "\x7f" for c in name):
        return True
    return any(comp.startswith(".") or comp.endswith(".lock") for comp in name.split("/"))


def _related(a: str, b: str, parent_of: Mapping[str, str]) -> bool:
    """Whether one job is an ancestor of the other along ``parent_job_id`` (a fix-round child and its parent)."""
    for start, other in ((a, b), (b, a)):
        node, seen = start, set()
        while node and node not in seen and len(seen) < 12:
            if node == other:
                return True
            seen.add(node)
            node = parent_of.get(node, "")
    return False


def valid_peer(row: Mapping[str, Any], peer: Mapping[str, Any], parent_of: Mapping[str, str]) -> bool:
    """Whether ``peer`` may supersede ``row`` at all (the structural half of the rule; ranks are :func:`can_supersede`).

    The peer must have the SAME target as the row, must not be a self-target row (a fix-round child owns its branch
    and is parked, so it can never merge: closing its parent for it loses the work item), and must not be the row's
    fix-round child or parent along the ``parent_job_id`` chain (the reviewer's fix-round settlement cancels the
    child for its parent: both would be cancelled).
    """
    target = _target_of(peer)
    return (
        target == _target_of(row)
        and bool(target)
        and _target_key(target) != _target_key(peer.get("head_branch"))
        and not _related(_job_id(row), _job_id(peer), parent_of)
    )


def _lane_b(row: Mapping[str, Any]) -> bool:
    """Lane B by the control plane's own whole-token rule OR the shared prefix predicate (:mod:`hive.core.lane_b`)."""
    return bool(row.get("lane_b_excluded")) or bool(sweep_kit.guard_lane_b(row)) or lane_b.hit(row)


def _eligible(row: Mapping[str, Any]) -> bool:
    """A delivered work row with a head, a repo and a target (a report child is never a candidate)."""
    return (
        str(row.get("status") or "") in DELIVERED_STATUSES
        and not str(row.get("kind") or "").startswith(REPORT_KIND_PREFIXES)
        and _is_sha(row.get("head_sha"))
        and bool(str(row.get("repo") or "").strip())
        and bool(_job_id(row))
    )


_HEADS = "refs/heads/"


def norm_target(name: Any) -> str:
    """A branch name as git resolves it under ``refs/heads/``: whitespace and one leading ``refs/heads/`` removed.

    Case is kept (a ref is case-sensitive: this is what the proof resolves). ``refs/heads/release/x`` and
    ``release/x`` are the same branch; ``Release/x`` is not, see :func:`_target_key`.
    """
    text = str(name or "").strip()
    if text.lower().startswith(_HEADS):
        text = text[len(_HEADS) :].strip()
    return text


def _target_key(name: Any) -> str:
    """The case-insensitive spelling of a target: for every question whose safe answer is "refuse" on a doubt."""
    return norm_target(name).lower()


def _target_of(row: Mapping[str, Any]) -> str:
    return norm_target(row.get("target_branch") or row.get("base_branch") or "")


def _park(row: Mapping[str, Any], rule: str, reason: str, *, inputs: Mapping[str, Any] | None = None, **evidence: Any):
    return sweep_kit.Decision(
        loop=LOOP,
        rule=rule,
        action=ACTION_EXPLAINED,
        row={"job_id": _job_id(row)},
        inputs={"reason": reason, **dict(inputs or {})},
        effect=sweep_kit.Park(action=ACTION_EXPLAINED, reason=reason, evidence=evidence),
    )


def _would(decision: sweep_kit.Decision, **extra: Any) -> sweep_kit.Decision:
    """``dry_run``: the decision as an observation that names the action it would take."""
    effect = decision.effect
    evidence = effect.evidence if isinstance(effect, (sweep_kit.Close, sweep_kit.Park)) else effect.as_outcome()
    return sweep_kit.Decision(
        loop=LOOP,
        rule=decision.rule,
        action=ACTION_EXPLAINED,
        row=decision.row,
        inputs=dict(decision.inputs),
        effect=sweep_kit.Park(
            action=ACTION_EXPLAINED,
            reason=f"dry_run: would {decision.action}",
            evidence={"would_action": decision.action, "evidence": dict(evidence), **extra},
        ),
    )


def _live_child(row: Mapping[str, Any], ctx: Context) -> bool:
    if str(row.get("review_child_status") or "").strip() in LIVE_CHILD_STATUSES:
        return True
    return any(
        str(kid.get("kind") or "").startswith("review:") and str(kid.get("status") or "") in LIVE_CHILD_STATUSES
        for kid in ctx.children.get(_job_id(row), ())
    )


def _remember_state(table: dict[str, float], key: str, value: float) -> None:
    if len(table) >= STATE_MAX:
        for old in sorted(table, key=table.__getitem__)[: STATE_MAX // 2]:
            table.pop(old, None)
    table[key] = value


def _covered(jid: str, now: float) -> None:
    """A verdict (proof, cached proof, classification) covers ``jid`` now: it is no longer deferred."""
    _remember_state(_LAST_PROVED, jid, now)
    _DEFERRED_SINCE.pop(jid, None)


def _prune(now: float) -> None:
    if len(_PROOFS) < PROOF_CACHE_MAX:
        return
    for key in [k for k, (at, _v) in _PROOFS.items() if now - at > PROOF_TTL_S] or list(_PROOFS):
        _PROOFS.pop(key, None)


#: the mode the proof cache was filled under: a switch (dry_run to on, or back) starts from an empty cache, so a
#: dry run's verdicts are never replayed as live closes
_CACHE_MODE: str | None = None


def _require_own_head(git: GitFacts, repo: str, head: str, judged: str) -> None:
    """The row's own delivered head must exist in the repository and lie inside the head it is judged at."""
    # ``rev-parse --verify <sha>`` alone answers for a sha git has never seen; ``^{commit}`` looks
    if git.resolve(repo, f"{head}^{{commit}}") is None:
        raise ProofUnavailable(f"head {head[:12]} is not in {repo}")
    if head != judged and not git.is_ancestor(repo, head, judged):
        raise HeadMismatch(
            f"delivered head {head[:12]} is not an ancestor of the judged head {judged[:12]}: "
            "the branch was force-pushed or its name reused"
        )


def _peers_at_own_head(git: GitFacts, repo: str, peers: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """The peers a proof may compare against, each at ITS OWN delivered head (the other half of M5).

    A superseding sibling or branch-tip owner is judged at the live branch tip like any row, which after a force-push
    is somebody else's commit. A peer with no recorded own head, whose own head the repository does not have, or
    whose own head is not inside its judged head, is skipped: it supersedes nothing.
    """
    out: list[dict[str, Any]] = []
    for peer in peers:
        own = str(peer.get("own_head_sha") or "").strip().lower()
        judged = str(peer.get("head_sha") or "").strip().lower()
        if not _is_sha(own) or git.resolve(repo, f"{own}^{{commit}}") is None:
            continue
        if own != judged and not git.is_ancestor(repo, own, judged):
            continue
        out.append({**peer, "head_sha": own, "judged_head": judged})
    return out


def _cache_key(row, head, judged, tip, branch, siblings, owners, need_conflict) -> tuple:
    """Every fact a verdict depends on: the row's heads, state and rank, each sibling's and owner's head, state, rank."""

    def peers(rows):
        return tuple(
            (
                _job_id(s),
                str(s.get("head_sha") or ""),
                str(s.get("own_head_sha") or ""),
                str(s.get("state") or ""),
                rank(s),
            )
            for s in rows
        )

    return (
        str(row["repo"]).strip(),
        head,
        judged,
        str(row.get("state") or ""),
        rank(row),
        tip,
        branch,
        peers(siblings),
        peers(owners),
        need_conflict,
    )


def decide(
    rows: Iterable[Mapping[str, Any]], ctx: Context, *, skip: Iterable[str] = ()
) -> tuple[list[sweep_kit.Decision], dict[str, Any]]:
    """One tick's supersession pass over the lifecycle rows: ``(decisions, summary)``.

    Oldest first, so the tail that is stuck is the part decided. At most ``cfg.proofs_per_tick`` rows are proved
    per tick (a definite answer is remembered :data:`PROOF_TTL_S`, so the budget reaches the rows behind the
    oldest) and at most ``cfg.max_per_tick`` ACTIONS are emitted. A row no proof applies to and no age limit
    names gets no decision at all; a row whose proof could not be computed gets one parked decision with the
    reason (fails open).

    The wall-clock budget is HARD: the git seam checks the deadline before every call, so a proof of dozens of
    ssh round trips is abandoned (parked, fails open) when the budget runs out, never finished late.
    """
    global _CACHE_MODE
    cfg = ctx.cfg
    if cfg.mode == MODE_OFF:
        return [], new_summary()
    if cfg.mode != _CACHE_MODE:
        # a switch (dry_run to on, or back) starts from nothing: no replayed verdicts, no stale fairness state
        _PROOFS.clear()
        _LAST_PROVED.clear()
        _DEFERRED_SINCE.clear()
        _CACHE_MODE = cfg.mode
    started = ctx.clock()
    git = ctx.git
    git.clock, git.deadline = ctx.clock, started + cfg.time_budget_s
    try:
        return _decide(rows, ctx, started, {str(j) for j in skip})
    finally:
        git.deadline = None


def _decide(
    rows: Iterable[Mapping[str, Any]], ctx: Context, started: float, skipped: set[str]
) -> tuple[list[sweep_kit.Decision], dict[str, Any]]:
    cfg, now, git = ctx.cfg, float(ctx.now), ctx.git
    summary = new_summary()
    swept = [dict(r) for r in rows if isinstance(r, Mapping) and str(r.get("state") or "") in PHASES]
    summary["scanned"] = len(swept)
    if cfg.proofs_per_tick <= 0:
        # an explicit zero: no proofs this tick, said out loud (``HIVE_CP_SUPERSEDE=off`` is the switch for "off")
        summary["proofs_disabled"] = True
        summary["deferred"] = len(swept)
        LOGGER.info("supersede: proofs are disabled (proofs per tick is 0): %d rows left unproved", len(swept))
        return [], summary
    delivered: list[dict[str, Any]] = []
    for row in rows:
        if (
            isinstance(row, Mapping)
            and str(row.get("state") or "") in OWNER_STATES
            and _eligible(row)
            and not _lane_b(row)
        ):
            delivered.append(dict(row))
    parent_of = {
        _job_id(r): str(r.get("parent_job_id") or "").strip()
        for r in rows
        if isinstance(r, Mapping) and str(r.get("parent_job_id") or "").strip() and _job_id(r)
    }
    by_target: dict[tuple[str, str], list[dict[str, Any]]] = {}
    by_branch: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for row in delivered:
        by_target.setdefault((str(row["repo"]), _target_of(row)), []).append(row)
        if row.get("head_branch"):
            by_branch.setdefault((str(row["repo"]), str(row["head_branch"])), []).append(row)

    out: list[sweep_kit.Decision] = []
    actions = 0
    lane_closes = 0

    def take() -> bool:
        nonlocal actions
        if actions >= cfg.max_per_tick:
            summary["capped"] += 1
            return False
        actions += 1
        return True

    # never-covered rows first (oldest first), then the least recently covered: the budget reaches every row
    swept.sort(key=lambda r: (_LAST_PROVED.get(_job_id(r), -1.0), float(r.get("entered_at") or now), _job_id(r)))
    proofs_used = 0

    def defer(row: Mapping[str, Any]) -> None:
        """The row waits for budget this pass. Past the ceiling the wait is RECORDED (hourly), never silent."""
        jid_ = _job_id(row)
        summary["deferred"] += 1
        since = _DEFERRED_SINCE.get(jid_)
        if since is None:
            _remember_state(_DEFERRED_SINCE, jid_, now)
            return
        waited = now - since
        summary["oldest_deferred_s"] = max(summary["oldest_deferred_s"], int(waited))
        if waited >= cfg.defer_max_s:
            summary["deferred_overdue"] += 1
            out.append(
                _park(
                    row,
                    RULE_DEFERRED_OVERDUE,
                    "no supersession proof yet: the per-tick proof or time budget never reached the row",
                    inputs={"hour": int(now // 3600), "repo": str(row.get("repo") or "")},
                    deferred_s=int(waited),
                    ceiling_s=int(cfg.defer_max_s),
                    row_phase=str(row.get("state") or ""),
                    proofs_per_tick=cfg.proofs_per_tick,
                )
            )

    for row in swept:
        jid = _job_id(row)
        if not jid or jid in skipped:
            continue
        if _lane_b(row):
            summary["lane_b"] += 1
            continue
        if not _eligible(row):
            continue
        if ctx.clock() - started >= cfg.time_budget_s:
            # the budget is spent (a proof abandoned mid-way, or the rows before this one): no git for this row
            defer(row)
            continue
        repo, judged = str(row["repo"]).strip(), str(row["head_sha"]).strip().lower()
        target, branch = _target_of(row), str(row.get("head_branch") or "").strip()
        phase = str(row.get("state") or "")
        age = max(now - float(row.get("entered_at") or now), 0.0)
        last_merge = ctx.merge_activity.get(jid)
        if last_merge is not None and now - float(last_merge) <= cfg.merge_active_window_s:
            _covered(jid, now)
            summary["merge_active"] += 1
            # a constant reason: the elapsed time is evidence, never part of the decision's identity
            out.append(
                _park(
                    row,
                    RULE_MERGE_ACTIVE,
                    "the merge train acted on it inside the window: left alone",
                    row_phase=phase,
                    elapsed_s=int(now - float(last_merge)),
                )
            )
            continue
        if not target:
            _covered(jid, now)
            out.append(_park(row, RULE_UNAVAILABLE, "no target branch to prove against"))
            summary["unavailable"] += 1
            continue
        # Proofs are made at the job's OWN delivered head, never at the live branch tip the lifecycle row may carry
        # (the newest row of an unmerged branch is judged at the tip): after a force-push or a reused branch name
        # the tip is somebody else's commit.
        # A target the row cannot be proved against is CLASSIFIED (a constant reason, a count) and nothing is proved,
        # closed or refreshed for it -- but its age limits below still apply, except a refresh onto a target that is
        # its own branch, missing or invalid (meaningless).
        classified: str | None = None
        if _target_key(target) == _target_key(branch):
            # base == head (a fix-round child): the row OWNS the target branch, so "its head is in the target tip" is
            # trivially true of any row whose own branch advanced.
            classified = "self_target"
            summary["self_target"] += 1
            out.append(
                _park(
                    row,
                    RULE_SELF_TARGET,
                    "the row's target is its own branch: nothing to prove against",
                    row_phase=phase,
                    repo=repo,
                    target_ref=target,
                )
            )
        elif bad_ref_name(target):
            # ``hv/x~0`` / ``hv/x^{}`` resolve to the tip of ``hv/x``: never a target
            classified = "bad_target"
            summary["bad_target"] += 1
            out.append(
                _park(
                    row,
                    RULE_BAD_TARGET,
                    "the row's target is not a valid branch name",
                    row_phase=phase,
                    repo=repo,
                    target_ref=target,
                )
            )
        own = str(row.get("own_head_sha") or "").strip().lower()
        no_proof = not _is_sha(own)
        head = judged if no_proof else own
        if no_proof and classified is None:
            # No recorded own head (before the backfill reached the row): nothing can be PROVED and, since an action
            # must name the row's OWN head (the live tip may be another job's commit), nothing is acted on either;
            # the merge-ready classification below still runs.
            summary["unavailable"] += 1
            out.append(
                _park(
                    row,
                    RULE_HEAD_MISMATCH,
                    "no recorded delivered head (own_head_sha): proofs are made only at the job's own head",
                )
            )
        if row.get("undone_at") and str(row.get("undone_head") or "").strip().lower() == head:
            # an operator undid a supersession close of this very head: it is never auto-superseded again unless
            # its own head changes (checked before the cache, which still holds the proof that closed it)
            summary["undone"] += 1
            out.append(
                _park(
                    row, RULE_UNDONE, "a supersession close of this head was undone: left in the chain", row_phase=phase
                )
            )
            continue
        need_conflict = (
            phase == "stale_base"
            or age >= cfg.stale_base_age_s
            or (phase == "merge_ready" and age >= cfg.merge_escalate_s)
        )
        siblings = [
            s
            for s in by_target.get((repo, target), ())
            if _job_id(s) != jid and _newer(row, s) and valid_peer(row, s, parent_of)
        ]
        siblings.sort(key=lambda s: (delivered_at(s), _job_id(s)), reverse=True)
        siblings = siblings[:MAX_SIBLINGS]
        owners = [
            s
            for s in by_branch.get((repo, branch), ())
            if _job_id(s) != jid and _newer(row, s) and valid_peer(row, s, parent_of)
        ]
        tip = ""
        verdict = {"proof": None, "conflict": None, "target_tip": "", "proved_at": now}
        cache_hit = False
        try:
            if classified is None:
                tip = git.resolve(repo, f"refs/heads/{target}") or ""
                if not tip:
                    raise StaleTarget(f"target ref refs/heads/{target} does not exist in {repo}")
                verdict["target_tip"] = tip
                if not _is_lane_target(ctx, repo, target):
                    raise NotLaneTarget(f"{target} is not a merge target of {repo}")
            if classified is None and not no_proof:
                _require_own_head(git, repo, head, judged)
                key = _cache_key(row, head, judged, tip, branch, siblings, owners, need_conflict)
                hit = _PROOFS.get(key)
                if hit is not None and now - hit[0] <= PROOF_TTL_S:
                    cache_hit = True
                    verdict = hit[1]
                    summary["cached"] += 1
                elif proofs_used >= cfg.proofs_per_tick or ctx.clock() - started >= cfg.time_budget_s:
                    defer(row)
                    continue
                else:
                    proofs_used += 1
                    summary["proofs"] += 1
                    owners_at_own = _peers_at_own_head(git, repo, owners)
                    siblings_at_own = _peers_at_own_head(git, repo, siblings)
                    proof = (
                        (prove_branch_tip(git, repo, head, branch, tip, owners_at_own, row=row) if branch else None)
                        or prove_already_in_target(git, repo, head, tip)
                        or prove_newer_sibling(git, repo, {**row, "head_sha": head}, siblings_at_own, tip)
                    )
                    conflict = base_conflict(git, repo, head, tip) if proof is None and need_conflict else None
                    verdict = {"proof": proof, "conflict": conflict, "target_tip": tip, "proved_at": now}
                    _prune(now)
                    _PROOFS[key] = (now, verdict)
        except BudgetExpired as exc:
            summary["abandoned"] += 1
            out.append(_park(row, RULE_UNAVAILABLE, f"supersession proof abandoned: {exc}", row_phase=phase))
            continue
        except StaleTarget:
            # a retired target (an integration branch since deleted): classified, never closed, never refreshed
            classified = "stale_target"
            summary["stale_target"] += 1
            out.append(
                _park(
                    row,
                    RULE_STALE_TARGET,
                    "the target branch does not exist in the repository",
                    row_phase=phase,
                    repo=repo,
                    target_ref=f"refs/heads/{target}",
                )
            )
        except NotLaneTarget:
            classified = "not_lane"
            summary["target_not_lane"] += 1
            # WHAT should happen to the row depends on the class (2026-11-15): a lane with one concrete target can
            # prove the row against it (``already_in_lane_target``); a lane whose targets are patterns only
            # (``feat/sky1-*``) has no branch to prove against and keeps the row for the retarget/owner path; a base
            # spelled like a lane target is a misspelling, never proved against the lane's other target.
            patterns = tuple(ctx.lane_targets.get(repo, ()))
            lane_cfg = norm_target(ctx.lane_target.get(repo))
            if not patterns:
                klass = "no_lane"
            elif _matches_lane_ci(ctx, repo, target):
                klass = "misspelled_lane_target"
            elif not lane_cfg:
                klass = "lane_targets_are_patterns"
            else:
                klass = "base_not_lane_target"
            by_class = summary["target_not_lane_by_class"]
            by_class[klass] = by_class.get(klass, 0) + 1
            out.append(
                _park(
                    row,
                    RULE_TARGET_NOT_LANE,
                    "the row's target is not a merge lane's target",
                    row_phase=phase,
                    repo=repo,
                    target_ref=target,
                    target_class=klass,
                    lane_target=lane_cfg or None,
                    lane_patterns=list(patterns)[:5],
                )
            )
        except HeadMismatch as exc:
            summary["unavailable"] += 1
            out.append(_park(row, RULE_HEAD_MISMATCH, str(exc)[:240], row_phase=phase))
            continue
        except ProofUnavailable as exc:
            summary["unavailable"] += 1
            out.append(_park(row, RULE_UNAVAILABLE, f"supersession proof unavailable: {exc}", row_phase=phase))
            continue
        except Exception as exc:  # noqa: BLE001 - one row never stops the pass; an unknown failure fails open too
            LOGGER.warning("supersede: %s: %s: %s", jid[:12], type(exc).__name__, exc)
            summary["unavailable"] += 1
            out.append(_park(row, RULE_UNAVAILABLE, f"supersession proof failed: {type(exc).__name__}: {exc}"[:240]))
            continue
        # The row's own base is not the whole story (2026-11-14): when the row's OWN base cannot be proved against (a
        # base no lane merges into, a retired base: classified ``not_lane`` / ``stale_target``), the LANE's configured
        # target is proved against too. NEVER when the own base IS a valid lane target and the proof against it was
        # refuted (``classified is None``): a backport row for ``release/x`` whose change is in ``main`` but not in
        # ``release/x`` has not reached its base, and closing it would release its dependents as satisfied. Never for
        # a self-target or invalid target (their guards stand), never without the row's own head, and only for a
        # repository on the kind's allow-list, with the kind's switch on, behind a bus that knows the kind.
        lane_name = norm_target(ctx.lane_target.get(repo))
        if classified in ("stale_target", "not_lane") and lane_name and _matches_lane_ci(ctx, repo, target):
            # a base spelled like a lane target (``Release/x`` for ``release/x``): never the lane proof (see above)
            LOGGER.info("supersede: %s: base %r reads as a lane target: no lane proof", jid[:12], target)
        lane_gates = [
            name
            for name, closed in (
                ("lane_kind_off", not cfg.lane_kind_on),
                ("repo_not_allowed", repo.lower() not in cfg.lane_kind_repos),
                ("bus_lacks_kind", not ctx.bus_lane_kind),
            )
            if closed
        ]
        if (
            verdict["proof"] is None
            and not no_proof
            and lane_name
            and _target_key(lane_name) != _target_key(target)
            and classified in ("stale_target", "not_lane")
            and not _matches_lane_ci(ctx, repo, target)
            and not bad_ref_name(lane_name)
        ):
            # The proof is made whatever the gates say, so a dry run SHOWS what the kind would close (2026-11-15:
            # with the switch off nothing was computed and nothing observable existed). Only the ACTION is gated.
            try:
                lane_tip = git.resolve(repo, f"refs/heads/{lane_name}") or ""
                if lane_tip:
                    _require_own_head(git, repo, head, judged)
                    lane_key = ("lane", repo, head, judged, lane_tip, lane_name, target)
                    hit = _PROOFS.get(lane_key)
                    if hit is not None and now - hit[0] <= PROOF_TTL_S:
                        lane_proof, lane_at, cache_hit = hit[1]["proof"], hit[0], True
                        summary["cached"] += 1
                    elif proofs_used >= cfg.proofs_per_tick or ctx.clock() - started >= cfg.time_budget_s:
                        defer(row)
                        continue
                    else:
                        proofs_used += 1
                        summary["proofs"] += 1
                        lane_proof, lane_at = (
                            prove_already_in_lane_target(git, repo, head, lane_name, lane_tip, target),
                            now,
                        )
                        _prune(now)
                        _PROOFS[lane_key] = (now, {"proof": lane_proof})
                    if lane_proof is not None and lane_gates:
                        summary["lane_kind_gated"] += 1
                        out.append(
                            _park(
                                row,
                                RULE_LANE_GATED,
                                "the work is in the lane target; the lane kind's gate is closed: observed, not closed",
                                inputs={"repo": repo, "head_sha": head, "own_target": target, "lane_target": lane_name},
                                row_phase=phase,
                                would_action=ACT_CLOSE,
                                would_kind=KIND_ALREADY_IN_LANE_TARGET,
                                gated_by=list(lane_gates),
                                evidence=dict(lane_proof["evidence"]),
                            )
                        )
                        # The work is proven landed and only a closed gate keeps the row: a refresh, a re-derivation
                        # or an escalated review of it would be wasted spend, and the observation IS the row's
                        # explanation. (Lane B / zoder review 2026-11-15: the fall-through made a second entry.)
                        _covered(jid, now)
                        continue
                    elif lane_proof is not None:
                        verdict = {**verdict, "proof": lane_proof, "target_tip": lane_tip, "proved_at": lane_at}
            except BudgetExpired as exc:
                summary["abandoned"] += 1
                out.append(_park(row, RULE_UNAVAILABLE, f"supersession proof abandoned: {exc}", row_phase=phase))
                continue
            except HeadMismatch as exc:
                summary["unavailable"] += 1
                out.append(_park(row, RULE_HEAD_MISMATCH, str(exc)[:240], row_phase=phase))
                continue
            except ProofUnavailable as exc:
                summary["unavailable"] += 1
                out.append(_park(row, RULE_UNAVAILABLE, f"supersession proof unavailable: {exc}", row_phase=phase))
                continue
            except Exception as exc:  # noqa: BLE001 - one row never stops the pass; an unknown failure fails open too
                LOGGER.warning("supersede: %s: %s: %s", jid[:12], type(exc).__name__, exc)
                summary["unavailable"] += 1
                out.append(
                    _park(row, RULE_UNAVAILABLE, f"supersession proof failed: {type(exc).__name__}: {exc}"[:240])
                )
                continue
        _covered(jid, now)  # a verdict (or a classification) covers the row: it is not deferred
        # an action names the row's OWN head, so a row without one is never acted on; a refresh also needs a target
        # that exists, is valid and is not the row's own branch
        acts_ok = not no_proof
        refresh_ok = acts_ok and classified not in ("self_target", "bad_target", "stale_target")
        proof_found = verdict["proof"]
        conflict_found = verdict["conflict"]
        target_tip = verdict["target_tip"]
        base_inputs = {
            "repo": repo,
            "status": str(row.get("status") or ""),
            "head_branch": branch,
            "target_branch": target,
            "head_sha": head,
            "state": phase,
        }
        if proof_found is not None:
            kind = proof_found["kind"]
            kids = _children(ctx, jid)
            if kids is None:
                summary["unavailable"] += 1
                out.append(
                    _park(
                        row,
                        RULE_UNAVAILABLE,
                        "review children listing could not be read or is truncated: not closed",
                        row_phase=phase,
                    )
                )
                continue
            lane_kind = kind == KIND_ALREADY_IN_LANE_TARGET
            via = str(proof_found["evidence"].get("via") or "")
            if lane_kind and lane_closes >= cfg.lane_kind_max_per_tick:
                # the kind has its own, smaller per-tick cap: a capped row is left in the chain for the next tick
                summary["lane_kind_capped"] += 1
                continue
            if not take():
                continue
            if lane_kind:
                lane_closes += 1
            open_kids = [
                {"job_id": _job_id(kid), "status": str(kid.get("status") or ""), "kind": str(kid.get("kind") or "")}
                for kid in kids
                if str(kid.get("kind") or "").startswith("review:")
                and str(kid.get("status") or "") in LIVE_CHILD_STATUSES
                and _job_id(kid)
            ]
            evidence = {
                **proof_found["evidence"],
                "close_reason": f"superseded:{kind}",
                # the branch the proof was made against: the row's own base, or the lane target for its own kind
                "target_branch": proof_found["evidence"].get("target_branch", target),
                "head_branch": branch,
                "was_state": phase,
                "own_state": phase,
                "age_s": int(age),
                "judged_head": judged,
                "proved_at": verdict.get("proved_at"),
                "cache_hit": bool(cache_hit),
                "review_children": open_kids,
            }
            close = sweep_kit.Decision(
                loop=LOOP,
                rule=RULE_SUPERSEDED + kind,
                action=ACT_CLOSE,
                row=dict(row),
                inputs={**base_inputs, "reason": f"superseded:{kind}", "kind": kind, "via": via},
                effect=sweep_kit.Close(action=ACT_CLOSE, evidence=evidence),
            )
            by_via = summary["by_via"]
            by_via[f"{kind}:{via}"] = by_via.get(f"{kind}:{via}", 0) + 1
            if cfg.mode == MODE_ON:
                summary["closed"] += 1
                summary["lane_kind_closed"] += 1 if lane_kind else 0
                out.append(close)
                for kid in open_kids:
                    summary["children_cancelled"] += 1
                    child_row = next((k for k in kids if _job_id(k) == kid["job_id"]), {})
                    out.append(_cancel_child(kid, child_row, jid, kind, repo))
            else:
                summary["would_close"] += 1
                summary["lane_kind_would_close"] += 1 if lane_kind else 0
                out.append(_would(close, would_cancel_children=[k["job_id"] for k in open_kids]))
            continue

        # no proof applies: the hard age limits
        if phase == "merge_ready" and age >= cfg.merge_escalate_s:
            klass, why = classify_merge_block(ctx.merge_blocks.get(jid), conflict=conflict_found)
            summary["merge_blocked"][klass] = summary["merge_blocked"].get(klass, 0) + 1
            out.append(
                sweep_kit.Decision(
                    loop=LOOP,
                    rule=RULE_MERGE_BLOCKED,
                    action=ACTION_EXPLAINED,
                    row={"job_id": jid},
                    inputs={
                        **base_inputs,
                        "class": klass,
                        "why": why,
                        "hour": int(now // 3600),
                        "age_s": int(age),
                        "phase": "stale_base" if klass == "conflict" else "merge_ready",
                    },
                    effect=sweep_kit.Park(
                        action=ACTION_EXPLAINED,
                        reason=f"merge_ready for {age / 3600:.1f} h: blocked by {klass}",
                        evidence={"class": klass, "why": why, "age_s": int(age)},
                    ),
                )
            )
        live_child = _live_child(row, ctx)
        refresh_why: tuple[str, str, str] | None = None  # (rule, class, why)
        if conflict_found is True and age >= cfg.stale_base_age_s and refresh_ok:
            refresh_why = (RULE_BASE_STALE, KIND_BASE_STALE, f"conflicts with {target}, {age / 3600:.1f} h old")
            summary["base_stale"] += 1
        elif phase == "awaiting_review" and age >= cfg.review_stale_s and not live_child and refresh_ok:
            refresh_why = (
                RULE_REVIEW_REDERIVE,
                "review_stale",
                f"no verdict after {age / 3600:.1f} h: re-derived on the current base",
            )
            summary["rederived"] += 1
        if refresh_why is not None:
            rule, klass, why = refresh_why
            used = int(ctx.refreshes_24h.get((repo, branch), 0)) if branch else 0
            if not branch:
                out.append(_park(row, rule, "refresh not requested: the row names no head branch", inputs=base_inputs))
            elif used >= REFRESH_CAP_PER_DAY:
                out.append(
                    _park(
                        row,
                        rule,
                        f"refresh cap: {used} refreshes in 24 h; not requested",
                        inputs={**base_inputs, "class": klass, "refreshes_24h": used},
                    )
                )
            elif take():
                decision = sweep_kit.Decision(
                    loop=LOOP,
                    rule=rule,
                    action=ACT_REFRESH,
                    row=dict(row),
                    inputs={
                        **base_inputs,
                        "reason": why,
                        "class": klass,
                        "target_tip": target_tip,
                        "age_s": int(age),
                        "refreshes_24h": used,
                    },
                    effect=sweep_kit.Resubmit(action=ACT_REFRESH, reason=why),
                )
                out.append(decision if cfg.mode == MODE_ON else _would(decision))
            continue
        if (
            phase == "awaiting_review"
            and age >= cfg.review_escalate_s
            and not live_child
            and ctx.pick_review
            and acts_ok
        ):
            try:
                picked = ctx.pick_review(row)
            except Exception as exc:  # noqa: BLE001 - an unreadable route ledger is "no route", never a bypass
                LOGGER.warning("supersede: review pick for %s failed: %s", jid[:12], exc)
                picked = None
            if not picked or not picked.get("route"):
                out.append(
                    _park(
                        row,
                        RULE_REVIEW_ESCALATE,
                        f"awaiting review {age / 3600:.1f} h: no non-author route with headroom",
                        inputs=base_inputs,
                    )
                )
            elif take():
                summary["review_escalated"] += 1
                decision = sweep_kit.Decision(
                    loop=LOOP,
                    rule=RULE_REVIEW_ESCALATE,
                    action=ACT_SUBMIT_REVIEW,
                    row=dict(row),
                    inputs={
                        **dict(picked),
                        **base_inputs,
                        "reason": f"awaiting review {age / 3600:.1f} h past the {cfg.review_escalate_s / 3600:.1f} h limit",
                        "age_s": int(age),
                    },
                    effect=sweep_kit.SubmitReview(
                        action=ACT_SUBMIT_REVIEW, route=str(picked.get("route") or ""), head=head, base=target
                    ),
                )
                out.append(decision if cfg.mode == MODE_ON else _would(decision))
    # the children of parents whose close already ran: cancelled only now, after the bus confirmed the close (the
    # child's handler re-reads the parent and refuses otherwise). Newest closes first; a parent found to have no
    # open child is dropped for an hour, so the reads (one bus GET each, at most MAX_CHILD_FOLLOWUPS a tick) walk
    # down the list instead of re-reading the same first parents for ever.
    if cfg.mode == MODE_ON:
        in_chain = {_job_id(r) for r in swept}
        seen = {d.job_id for d in out if d.action == ACT_CANCEL_CHILD}
        reads = 0
        for parent, kind in ctx.closed_by_supersession.items():
            if parent in in_chain:
                continue  # back in the review chain (an undo): its children are not ours to cancel
            if now - _NO_OPEN_CHILDREN.get(parent, float("-inf")) < FOLLOWUP_RECHECK_S:
                continue
            if reads >= MAX_CHILD_FOLLOWUPS:
                break
            reads += 1
            kids = _children(ctx, parent)
            if kids is None:
                continue  # an unreadable listing says nothing: asked again next tick
            opened = [
                kid
                for kid in kids
                if str(kid.get("kind") or "").startswith("review:")
                and str(kid.get("status") or "") in LIVE_CHILD_STATUSES
                and _job_id(kid)
                and _job_id(kid) not in seen
            ]
            if not opened:
                _NO_OPEN_CHILDREN[parent] = now
                continue
            for kid in opened:
                seen.add(_job_id(kid))
                summary["children_cancelled"] += 1
                brief = {"job_id": _job_id(kid), "status": str(kid.get("status") or ""), "kind": str(kid.get("kind"))}
                out.append(_cancel_child(brief, kid, parent, kind, str(kid.get("repo") or "")))
        _prune_no_children(now)
    rules = summary["rules"]
    for decision in out:
        rules[decision.rule] = rules.get(decision.rule, 0) + 1
    return out, summary


def _prune_no_children(now: float) -> None:
    """Bound the in-memory "no open child" set: drop entries older than a day, then keep the newest 5000."""
    for key in [k for k, at in _NO_OPEN_CHILDREN.items() if now - at > NO_CHILDREN_TTL_S]:
        _NO_OPEN_CHILDREN.pop(key, None)
    if len(_NO_OPEN_CHILDREN) > NO_CHILDREN_MAX:
        for key, _at in sorted(_NO_OPEN_CHILDREN.items(), key=lambda item: item[1])[:-NO_CHILDREN_MAX]:
            _NO_OPEN_CHILDREN.pop(key, None)


def _children(ctx: Context, job_id: str) -> Sequence[Mapping[str, Any]] | None:
    """The row's review children: the per-row read when the sweep supplied one (``None`` = untrusted), else the window."""
    if ctx.children_of is not None:
        return ctx.children_of(job_id)
    return list(ctx.children.get(job_id, ()))


def _cancel_child(
    kid: Mapping[str, Any], child_row: Mapping[str, Any], parent: str, kind: str, repo: str
) -> sweep_kit.Decision:
    return sweep_kit.Decision(
        loop=LOOP,
        rule=f"superseded:{kind}",
        action=ACT_CANCEL_CHILD,
        row=dict(child_row),
        inputs={
            "kind": str(kid.get("kind") or ""),
            "repo": str(child_row.get("repo") or repo),
            "status": str(kid.get("status") or ""),
            "parent_job_id": parent,
        },
        effect=sweep_kit.Close(
            action=ACT_CANCEL_CHILD, evidence={"parent_job_id": parent, "reason": f"superseded:{kind}"}
        ),
    )


def summarise(summary: Mapping[str, Any]) -> dict[str, Any]:
    """The summary entry's ``supersede`` block (JSON-safe)."""
    return {**dict(summary), "mode": mode()}
