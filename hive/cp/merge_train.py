"""Merge-train lane runner driven by injected ports.

One lane per (repo, target branch). A tick of a lane:

1. fetches the target tip and the merge-ready candidates;
2. rebases a stale-base candidate by replaying its own unique commits (the
   ``git cherry`` rule) onto the tip, or asks a named human on conflict;
3. runs the base suite once per (repo, tip) through ``BaseSuiteCache``; a
   green batch that is pushed seeds the cache for the new tip, so the base
   suite is not rerun after the train's own merges;
4. verifies batches of up to ``Lane.batch_size`` candidates with disjoint
   touched files on one speculative merge of the tip, bisecting a failing
   batch until each culprit has failed alone and the survivors have passed
   together in the run whose tree is then published;
5. takes the fast path for doc-only and test-only diffs (only the touched
   checks run), retries fixture-setup ERRORs once as environment noise, and
   never counts a failure that is already failing on the base;
6. publishes a green batch with ``Forge.push`` only in ``live`` mode on a
   lane with ``apply=True``; otherwise it records a ``would_merge`` decision.

Everything the runner does to the outside world goes through the ``Forge``,
``Verifier`` and ``Clock`` protocols, so the rules are unit-tested with fakes
and no network or git is needed. The real GitLab adapter is a separate work
item; only the protocol and the fakes used by the tests live in this tree.

The loop is off unless ``HIVE_LOOP_MERGE_TRAIN_MODE`` is ``dry_run`` or
``live``. ``dry_run`` performs local forge operations (fetch, speculative
merge, cherry-pick onto a scratch ref) and the suite, writes decisions, and
never pushes.
"""

from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
import uuid
from collections.abc import Callable, Iterable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any, Protocol

from hive.cp import diff_classifier, merge_precheck
from hive.workers import doctor_autonomy, doctor_remediation

LOOP = "merge_train"
MODE_ENV = "HIVE_LOOP_MERGE_TRAIN_MODE"
DEFAULT_BATCH_SIZE = 4
BASE_CACHE_TTL_S = 24 * 3600.0


class Mode(StrEnum):
    OFF = "off"
    DRY_RUN = "dry_run"
    LIVE = "live"


def mode_from_env(env: Mapping[str, str] | None = None) -> Mode:
    """Read the loop mode; anything unset or unknown is ``off``."""
    source = os.environ if env is None else env
    raw = (source.get(MODE_ENV) or "").strip().lower()
    try:
        return Mode(raw)
    except ValueError:
        return Mode.OFF


# ------------------------------------------------------------------ records


@dataclass(frozen=True)
class TestFailure:
    """One failing test id. ``kind`` is ``fail`` (assertion) or ``error``
    (fixture or setup error, the environment-noise candidate)."""

    test_id: str
    kind: str = "fail"


@dataclass
class Candidate:
    """A merge-ready branch as the forge lists it."""

    id: str
    repo: str
    branch: str
    head_sha: str
    base_sha: str
    files: frozenset[str] = frozenset()
    submitter: str | None = None
    diff_class: str | None = None
    #: Added lines per touched path (``git diff --numstat``), for the
    #: precheck's bulk-diff clause; absent -> that clause is inert.
    added_lines: Mapping[str, int] = field(default_factory=dict)


@dataclass(frozen=True)
class Lane:
    repo: str
    target: str
    apply: bool = True
    batch_size: int = DEFAULT_BATCH_SIZE
    owner: str | None = None


@dataclass
class Decision:
    """A replayable record, shaped like the ``decisions`` table."""

    job_id: str
    rule: str
    action: str
    tier: str
    mode: str
    inputs: dict[str, Any]
    outcome: dict[str, Any]
    created_at: float
    id: str = field(default_factory=lambda: uuid.uuid4().hex)
    loop: str = LOOP


@dataclass
class LaneReport:
    lane: Lane
    mode: str
    tip_before: str | None = None
    tip_after: str | None = None
    skipped_reason: str | None = None
    decisions: list[Decision] = field(default_factory=list)
    base_suite_runs: int = 0
    suite_runs: int = 0
    merged: list[str] = field(default_factory=list)
    would_merge: list[str] = field(default_factory=list)
    failed: dict[str, list[str]] = field(default_factory=dict)
    questions: dict[str, str] = field(default_factory=dict)
    rebased: list[str] = field(default_factory=list)
    skipped: list[str] = field(default_factory=list)
    env_noise: list[str] = field(default_factory=list)

    def summary(self) -> dict[str, Any]:
        return {
            "repo": self.lane.repo,
            "target": self.lane.target,
            "mode": self.mode,
            "merged": len(self.merged),
            "would_merge": len(self.would_merge),
            "failed": len(self.failed),
            "questions": len(self.questions),
            "rebased": len(self.rebased),
            "skipped": len(self.skipped),
            "base_suite_runs": self.base_suite_runs,
            "suite_runs": self.suite_runs,
            "decisions": len(self.decisions),
        }


# -------------------------------------------------------------------- ports


class MergeConflict(Exception):
    """Raised by a forge when a merge or cherry-pick does not apply cleanly."""

    def __init__(self, message: str, files: Iterable[str] = ()):
        super().__init__(message)
        self.files = sorted(files)


class Forge(Protocol):
    """Everything the runner needs from a forge. Only ``push`` publishes."""

    def list_candidates(self, repo: str, target: str) -> list[Candidate]: ...

    def fetch(self, repo: str, ref: str) -> str:
        """Fetch ``ref`` and return the sha it resolves to."""
        ...

    def merge_into_target(self, repo: str, target_tip: str, heads: Sequence[str]) -> str:
        """Speculatively merge ``heads`` onto ``target_tip``; return the merged
        commit sha. Nothing is published. Raises ``MergeConflict``."""
        ...

    def unique_commits(self, repo: str, target_tip: str, head: str) -> list[str]:
        """The ``+`` lines of ``git cherry target_tip head``: commits of the
        branch whose patch is not already on the target, oldest first."""
        ...

    def cherry_pick(self, repo: str, onto: str, commits: Sequence[str]) -> str:
        """Replay ``commits`` onto ``onto`` on a scratch ref; return the new
        head sha. Raises ``MergeConflict``."""
        ...

    def push(self, repo: str, target: str, sha: str, expected_tip: str) -> str:
        """Fast-forward ``target`` from ``expected_tip`` to ``sha``; return the
        new tip. Never a force push."""
        ...


class Verifier(Protocol):
    def run(self, repo: str, tree_sha: str, tests: Sequence[str] | None = None) -> Sequence[TestFailure]:
        """Run the suite (or only ``tests``) on ``tree_sha``; return failures."""
        ...


class Clock(Protocol):
    def now(self) -> float: ...


class SystemClock:
    def now(self) -> float:
        return time.time()


# -------------------------------------------------------------- base cache


class BaseSuiteCache:
    """Failing test ids of the base suite keyed by (repo, tip sha)."""

    def __init__(self, clock: Clock | None = None, ttl_s: float = BASE_CACHE_TTL_S):
        self._clock = clock or SystemClock()
        self._ttl = ttl_s
        self._rows: dict[tuple[str, str], tuple[frozenset[str], float]] = {}
        self._lock = threading.Lock()

    def get(self, repo: str, tip: str) -> frozenset[str] | None:
        with self._lock:
            row = self._rows.get((repo, tip))
            if row is None:
                return None
            failures, recorded_at = row
            if self._clock.now() - recorded_at > self._ttl:
                del self._rows[(repo, tip)]
                return None
            return failures

    def put(self, repo: str, tip: str, failures: Iterable[str]) -> None:
        with self._lock:
            self._rows[(repo, tip)] = (frozenset(failures), self._clock.now())


DDL = """
CREATE TABLE IF NOT EXISTS base_suite_cache (
  repo TEXT NOT NULL,
  tip_sha TEXT NOT NULL,
  failures_json TEXT NOT NULL,
  recorded_at REAL NOT NULL,
  PRIMARY KEY (repo, tip_sha)
);
CREATE TABLE IF NOT EXISTS base_suite_enqueue (
  lane TEXT NOT NULL,
  repo TEXT NOT NULL,
  target TEXT NOT NULL,
  tip_sha TEXT NOT NULL,
  child_id TEXT,
  enqueued_at REAL NOT NULL,
  PRIMARY KEY (lane, tip_sha)
);
"""


def decode_suite_failures(raw: object) -> list[str] | None:
    """Read the persisted list of failed test IDs. Legacy SQL NULL denotes an empty list."""
    if raw is None:
        return []
    if not isinstance(raw, (str, bytes)):
        return None
    try:
        failures = json.loads(raw)
    except (ValueError, RecursionError):
        return None
    if isinstance(failures, list) and all(isinstance(item, str) and item.strip() for item in failures):
        return failures
    return None


def fresh_suite_timestamp(recorded_at: object, *, now: float, ttl_s: float = BASE_CACHE_TTL_S) -> float | None:
    """Return the measurement time only while its age is in the inclusive freshness window."""
    try:
        recorded = float(recorded_at)
    except (TypeError, ValueError, OverflowError):
        return None
    return recorded if 0 <= now - recorded <= ttl_s else None


def create_schema(connection: sqlite3.Connection) -> None:
    """Create the additive ``base_suite_cache`` table."""
    connection.executescript(DDL)


class SqliteBaseSuiteCache(BaseSuiteCache):
    """``BaseSuiteCache`` persisted in the bus database.

    The connection is used from lane threads under one lock; open it with
    ``check_same_thread=False`` when lanes run concurrently.
    """

    def __init__(self, connection: sqlite3.Connection, clock: Clock | None = None, ttl_s: float = BASE_CACHE_TTL_S):
        super().__init__(clock, ttl_s)
        self._connection = connection
        create_schema(connection)

    def get(self, repo: str, tip: str) -> frozenset[str] | None:
        with self._lock:
            row = self._connection.execute(
                "SELECT failures_json, recorded_at FROM base_suite_cache WHERE repo = ? AND tip_sha = ?", (repo, tip)
            ).fetchone()
            if row is None:
                return None
            if fresh_suite_timestamp(row[1], now=self._clock.now(), ttl_s=self._ttl) is None:
                self._connection.execute("DELETE FROM base_suite_cache WHERE repo = ? AND tip_sha = ?", (repo, tip))
                self._connection.commit()
                return None
            failures = decode_suite_failures(row[0])
            return None if failures is None else frozenset(failures)

    def put(self, repo: str, tip: str, failures: Iterable[str]) -> None:
        with self._lock:
            self._connection.execute(
                "INSERT OR REPLACE INTO base_suite_cache (repo, tip_sha, failures_json, recorded_at) VALUES (?, ?, ?, ?)",
                (repo, tip, json.dumps(sorted(set(failures))), self._clock.now()),
            )
            self._connection.commit()


def record_decisions(connection: sqlite3.Connection, decisions: Iterable[Decision]) -> int:
    """Insert decisions into the lifecycle ``decisions`` table; return the count."""
    rows = [
        (
            d.id,
            d.job_id,
            d.loop,
            d.rule,
            d.action,
            d.tier,
            d.mode,
            json.dumps(d.inputs, sort_keys=True, default=str),
            json.dumps(d.outcome, sort_keys=True, default=str),
            d.created_at,
        )
        for d in decisions
    ]
    connection.executemany(
        "INSERT OR IGNORE INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, created_at)"
        " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        rows,
    )
    connection.commit()
    return len(rows)


# ------------------------------------------------------------------- runner


@dataclass
class _Run:
    """One verifier run of a group of candidates on a merged tree."""

    merged_sha: str
    introduced: dict[str, str]  # test id -> kind, after base subtraction and noise retry
    failures: frozenset[str]  # every failing id on the tree, for seeding the cache


Culprit = tuple[Candidate, list[str], bool]  # candidate, failing ids, interaction?


class LaneRunner:
    """Runs lane ticks. Holds no state between ticks except the injected cache."""

    def __init__(
        self,
        forge: Forge,
        verifier: Verifier,
        clock: Clock | None = None,
        cache: BaseSuiteCache | None = None,
        classify: Callable[[Iterable[str]], str] = diff_classifier.classify,
        select_tests: Callable[[Iterable[str]], list[str]] = diff_classifier.select_tests,
    ):
        self.forge = forge
        self.verifier = verifier
        self.clock = clock or SystemClock()
        self.cache = cache if cache is not None else BaseSuiteCache(self.clock)
        self.classify = classify
        self.select_tests = select_tests

    # -- public -------------------------------------------------------------

    def run_lane(self, lane: Lane, mode: Mode, *, precheck_allow: Iterable[str] | None = None) -> LaneReport:
        report = LaneReport(lane=lane, mode=mode.value)
        if mode is Mode.OFF:
            report.skipped_reason = "mode off"
            return report
        tip = self.forge.fetch(lane.repo, lane.target)
        report.tip_before = report.tip_after = tip
        allow = merge_precheck.allow_from_env() if precheck_allow is None else frozenset(precheck_allow)
        queue = self._prepare(lane, tip, report, allow)
        while queue:
            batch = self._next_batch(queue, lane.batch_size)
            queue = [c for c in queue if c not in batch]
            self._verify_and_merge(lane, mode, batch, report)
        return report

    def run_lanes(self, lanes: Sequence[Lane], mode: Mode, max_workers: int | None = None) -> list[LaneReport]:
        """Run lanes concurrently, one batch per lane at a time."""
        if not lanes:
            return []
        workers = max_workers or len(lanes)
        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="merge-lane") as pool:
            return list(pool.map(lambda lane: self.run_lane(lane, mode), lanes))

    # -- preparation --------------------------------------------------------

    def _prepare(self, lane: Lane, tip: str, report: LaneReport, allow: Iterable[str] = ()) -> list[Candidate]:
        ready: list[Candidate] = []
        for cand in self.forge.list_candidates(lane.repo, lane.target):
            if cand.diff_class is None:
                cand.diff_class = self.classify(cand.files)
            reason = merge_precheck.precheck(
                cand.files,
                cand.added_lines,
                allow=allow,
                names=(cand.id, cand.branch),
            )
            if reason is not None:
                report.skipped.append(cand.id)
                self._decide(
                    report,
                    cand.id,
                    "precheck",
                    "refuse",
                    "automatic",
                    {"head": cand.head_sha, "base": cand.base_sha, "target": lane.target, "branch": cand.branch},
                    {"reason": reason},
                )
                continue
            if cand.base_sha == tip or self._rebase(lane, tip, cand, report):
                ready.append(cand)
        return ready

    def _rebase(self, lane: Lane, tip: str, cand: Candidate, report: LaneReport) -> bool:
        """Replay the candidate's own commits onto the tip. False when the
        candidate leaves the queue (nothing to replay, or a conflict)."""
        inputs = {"head": cand.head_sha, "base": cand.base_sha, "tip": tip, "target": lane.target}
        unique = self.forge.unique_commits(lane.repo, tip, cand.head_sha)
        if not unique:
            report.skipped.append(cand.id)
            self._decide(report, cand.id, "stale_base", "skip", "automatic", inputs, {"reason": "no_unique_commits"})
            return False
        try:
            new_head = self.forge.cherry_pick(lane.repo, tip, unique)
        except MergeConflict as conflict:
            question = (
                f"{cand.id}: replaying {len(unique)} commit(s) onto {lane.target}@{tip[:12]} conflicts"
                f" in {', '.join(conflict.files) or 'unknown files'}; resolve on the branch or close?"
            )
            self._ask(report, lane, cand, "stale_base", question, inputs, {"conflict_files": conflict.files})
            return False
        cand.head_sha = new_head
        cand.base_sha = tip
        report.rebased.append(cand.id)
        self._decide(
            report, cand.id, "stale_base", "rebase", "automatic", inputs, {"new_head": new_head, "commits": unique}
        )
        return True

    @staticmethod
    def _next_batch(queue: Sequence[Candidate], batch_size: int) -> list[Candidate]:
        batch: list[Candidate] = []
        used: set[str] = set()
        for cand in queue:
            if cand.files & used:
                continue
            batch.append(cand)
            used |= cand.files
            if len(batch) >= batch_size:
                break
        return batch

    # -- verification -------------------------------------------------------

    def _base_failures(self, lane: Lane, tip: str, report: LaneReport) -> frozenset[str]:
        cached = self.cache.get(lane.repo, tip)
        if cached is not None:
            return cached
        failures = frozenset(f.test_id for f in self.verifier.run(lane.repo, tip, None))
        report.base_suite_runs += 1
        report.suite_runs += 1
        self.cache.put(lane.repo, tip, failures)
        return failures

    def _tests_for(self, group: Sequence[Candidate]) -> list[str] | None:
        """The reduced check list for a fast-path group; None means the full suite."""
        fast = (diff_classifier.DOC_ONLY, diff_classifier.TEST_ONLY)
        if any(c.diff_class not in fast for c in group):
            return None
        selected: set[str] = set()
        for cand in group:
            selected.update(self.select_tests(cand.files))
        return sorted(selected)

    def _verify(self, lane: Lane, tip: str, group: Sequence[Candidate], report: LaneReport) -> _Run:
        merged = self.forge.merge_into_target(lane.repo, tip, [c.head_sha for c in group])
        base = self._base_failures(lane, tip, report)
        tests = self._tests_for(group)
        results = list(self.verifier.run(lane.repo, merged, tests))
        report.suite_runs += 1
        introduced = {f.test_id: f.kind for f in results if f.test_id not in base}
        noisy = sorted(tid for tid, kind in introduced.items() if kind == "error")
        cleared: set[str] = set()
        if noisy:
            still_failing = {f.test_id for f in self.verifier.run(lane.repo, merged, noisy)}
            report.suite_runs += 1
            for tid in noisy:
                if tid not in still_failing:
                    del introduced[tid]
                    cleared.add(tid)
                    report.env_noise.append(tid)
        failing = {f.test_id for f in results} - cleared
        tree_failures = frozenset(failing) if tests is None else frozenset((base - set(tests)) | failing)
        return _Run(merged_sha=merged, introduced=introduced, failures=tree_failures)

    def _verify_and_merge(self, lane: Lane, mode: Mode, batch: Sequence[Candidate], report: LaneReport) -> None:
        group = list(batch)
        while group:
            tip = report.tip_after or ""
            try:
                run = self._verify(lane, tip, group, report)
            except MergeConflict as conflict:
                if len(group) == 1:
                    self._conflict_question(lane, tip, group[0], conflict, report)
                    return
                half = len(group) // 2
                self._verify_and_merge(lane, mode, group[:half], report)
                self._verify_and_merge(lane, mode, group[half:], report)
                return
            if not run.introduced:
                self._publish(lane, mode, tip, group, run, report)
                return
            try:
                clean, culprits, unverified = self._isolate(lane, tip, group, run, report)
            except MergeConflict:
                # A sub-merge of a cleanly merging batch conflicted: verify one by one.
                for cand in group:
                    self._verify_and_merge(lane, mode, [cand], report)
                return
            for cand, failures, interaction in culprits:
                self._fail(lane, tip, cand, failures, interaction, report)
            # The survivors are verified together next round; that run's tree is
            # the one published, so every merged candidate passed in it.
            group = clean + unverified

    def _isolate(
        self, lane: Lane, tip: str, group: Sequence[Candidate], failing: _Run, report: LaneReport
    ) -> tuple[list[Candidate], list[Culprit], list[Candidate]]:
        """Bisect a failing group.

        Returns (clean, culprits, unverified): ``clean`` candidates passed in a
        green run of a sub-group, ``culprits`` failed alone, ``unverified``
        were only ever in failing runs. Each level costs at most two runs, so
        a single culprit in a batch of n is found with at most 2*ceil(log2 n)
        runs; the caller adds one run of the survivors together.
        """
        if len(group) == 1:
            return [], [(group[0], sorted(failing.introduced), False)], []
        half = len(group) // 2
        first, second = list(group[:half]), list(group[half:])
        run_first = self._verify(lane, tip, first, report)
        if run_first.introduced:
            clean, culprits, unverified = self._isolate(lane, tip, first, run_first, report)
            return clean, culprits, unverified + second
        run_second = self._verify(lane, tip, second, report)
        if not run_second.introduced:
            # Both halves pass alone: the failure is an interaction of the group.
            return [], [(c, sorted(failing.introduced), True) for c in group], []
        clean, culprits, unverified = self._isolate(lane, tip, second, run_second, report)
        return first + clean, culprits, unverified

    # -- outcomes -----------------------------------------------------------

    def _publish(
        self, lane: Lane, mode: Mode, tip: str, group: Sequence[Candidate], run: _Run, report: LaneReport
    ) -> None:
        ids = [c.id for c in group]
        inputs = {"tip": tip, "merged_sha": run.merged_sha, "batch": ids, "target": lane.target}
        if mode is Mode.LIVE and lane.apply:
            try:
                new_tip = self.forge.push(lane.repo, lane.target, run.merged_sha, tip)
            except MergeConflict:
                # the target moved between read and publish: refuse, never force
                # (the live train re-verifies on the new tip next tick).
                for cand in group:
                    self._ask(
                        report,
                        lane,
                        cand,
                        "cas_conflict",
                        (
                            f"{cand.id}: the lane target {lane.target} moved past {tip[:12]} before the batch "
                            f"({', '.join(ids)}) could land; re-verify on the new tip or resolve by hand?"
                        ),
                        inputs,
                        {"expected_tip": tip, "merged_sha": run.merged_sha},
                    )
                return
            self.cache.put(lane.repo, new_tip, run.failures)
            report.tip_after = new_tip
            report.merged.extend(ids)
            for cand in group:
                self._decide(report, cand.id, "green_batch", "merge", "automatic", inputs, {"new_tip": new_tip})
            return
        reason = "dry_run" if mode is Mode.DRY_RUN else "lane apply=false"
        tier = "automatic" if lane.apply else "needs_approval"
        report.would_merge.extend(ids)
        for cand in group:
            self._decide(report, cand.id, "green_batch", "would_merge", tier, inputs, {"reason": reason})

    def _fail(
        self, lane: Lane, tip: str, cand: Candidate, failures: list[str], interaction: bool, report: LaneReport
    ) -> None:
        report.failed[cand.id] = list(failures)
        inputs = {"tip": tip, "head": cand.head_sha, "target": lane.target}
        if interaction:
            question = (
                f"{cand.id}: passes alone but fails when merged with its batch mates"
                f" ({', '.join(failures)}); merge alone, rebase, or close?"
            )
            self._ask(report, lane, cand, "batch_interaction", question, inputs, {"failures": failures})
            return
        self._decide(
            report, cand.id, "introduced_failure", "review_changes", "automatic", inputs, {"failures": failures}
        )

    def _conflict_question(
        self, lane: Lane, tip: str, cand: Candidate, conflict: MergeConflict, report: LaneReport
    ) -> None:
        question = (
            f"{cand.id}: merging into {lane.target}@{tip[:12]} conflicts in"
            f" {', '.join(conflict.files) or 'unknown files'}; resolve on the branch or close?"
        )
        inputs = {"tip": tip, "head": cand.head_sha, "target": lane.target}
        self._ask(report, lane, cand, "merge_conflict", question, inputs, {"conflict_files": conflict.files})

    def _ask(
        self,
        report: LaneReport,
        lane: Lane,
        cand: Candidate,
        rule: str,
        question: str,
        inputs: Mapping[str, Any],
        outcome: Mapping[str, Any],
    ) -> None:
        human = cand.submitter or lane.owner or "repo owner"
        report.questions[cand.id] = question
        self._decide(
            report, cand.id, rule, "ask", "needs_approval", inputs, {**outcome, "question": question, "human": human}
        )

    def _decide(
        self,
        report: LaneReport,
        job_id: str,
        rule: str,
        action: str,
        tier: str,
        inputs: Mapping[str, Any],
        outcome: Mapping[str, Any],
    ) -> None:
        report.decisions.append(
            Decision(
                job_id=job_id,
                rule=rule,
                action=action,
                tier=tier,
                mode=report.mode,
                inputs=dict(inputs),
                outcome=dict(outcome),
                created_at=self.clock.now(),
            )
        )


def run_lanes(
    lanes: Sequence[Lane],
    forge: Forge,
    verifier: Verifier,
    clock: Clock | None = None,
    cache: BaseSuiteCache | None = None,
    mode: Mode | None = None,
    env: Mapping[str, str] | None = None,
) -> list[LaneReport]:
    """Convenience entry point: mode from the environment unless given."""
    resolved = mode if mode is not None else mode_from_env(env)
    runner = LaneRunner(forge, verifier, clock, cache)
    return runner.run_lanes(lanes, resolved)


# ---------------------------------------------------------------------------
# The doctor's stale-base verdict (DOCTOR-RETIREMENT row 22, 2026-11-11).
# ---------------------------------------------------------------------------

#: What ``stale_base_decision`` answers.
STALE_REFRESH = "refresh_same_branch"
STALE_FOREIGN_HISTORY = "stale_base_foreign_history"
STALE_NOT_STALE = "not_stale"
STALE_UNKNOWN = "unknown"
RULE_STALE_BASE_FOREIGN = "merge_train:stale_base_foreign_history"


def stale_base_check(port: Any, repo: str, target_sha: str, head: str, delivered: Iterable[str]) -> dict | None:
    """The doctor's ``stale_base`` check through the merge port, or ``None`` when the port cannot answer.

    The production port exposes no cherry / rev-list read today (its forced
    git commands are ``rev-parse``, ``merge-base``, ``merge-tree`` and the
    ref update), so a port without ``stale_base`` answers ``None`` and the
    merge path behaves exactly as before. A port that grows the method returns
    the ``doctor_autonomy.stale_base`` dict (``stale``, ``behind``, ``foreign``,
    ``conflicts``, ``why``); an error is ``None`` (unknown is never "stale").
    """
    reader = getattr(port, "stale_base", None)
    if not callable(reader):
        return None
    try:
        check = reader(repo, target_sha, head, list(delivered))
    except Exception:  # noqa: BLE001 - fail closed: unknown, never stale
        return None
    return dict(check) if isinstance(check, Mapping) else None


def stale_base_decision(check: Mapping[str, Any] | None) -> dict[str, Any]:
    """The doctor's stale-base verdict over one check (pure; the thresholds are the doctor's by import).

    ``doctor_autonomy.decide``'s HCP-03 rule: a head that cannot merge gets a
    SAME-BRANCH refresh (the live train's ``_submit_refresh``) -- unless the
    branch carries more than ``STALE_MAX_FOREIGN`` commits that are neither this
    task's nor in the target: a merge of the target into the branch cannot drop
    another line's history and the train never force-pushes, so only a person
    can untangle it (``stale_base_foreign_history``). ``HIVE_DOCTOR_SIBLING_BRANCHES=1``
    (the doctor's rollback knob) keeps the refresh, as the doctor did.
    """
    if not isinstance(check, Mapping) or not check:
        return {"decision": STALE_UNKNOWN}
    behind = int(check.get("behind") or 0)
    foreign = int(check.get("foreign") or 0)
    conflicts = [str(c) for c in check.get("conflicts") or []]
    out = {
        "behind": behind,
        "foreign": foreign,
        "conflicts": conflicts[:10],
        "why": str(check.get("why") or ""),
        "max_behind": doctor_autonomy.STALE_MAX_BEHIND,
        "max_foreign": doctor_autonomy.STALE_MAX_FOREIGN,
    }
    stale = bool(check.get("stale")) or bool(conflicts)
    stale = stale or behind > doctor_autonomy.STALE_MAX_BEHIND or foreign > doctor_autonomy.STALE_MAX_FOREIGN
    if not stale:
        return {"decision": STALE_NOT_STALE, **out}
    if foreign > doctor_autonomy.STALE_MAX_FOREIGN and not doctor_remediation.sibling_branches_enabled():
        cause = out["why"] or f"{foreign} commits ahead that are neither this task's nor in the target"
        why = (
            f"{cause}; a same-branch refresh cannot drop another line's history (no force-push); operator "
            f"rebases it by hand, cancels it, or sets {doctor_remediation.SIBLING_BRANCHES_ENV}=1 for a legacy -rN rebase"
        )
        return {"decision": STALE_FOREIGN_HISTORY, **out, "why": why}
    return {"decision": STALE_REFRESH, **out}


def foreign_history_question(repo: str, branch: Any, stale: Mapping[str, Any]) -> str:
    """The one-line owner question for a ``stale_base_foreign_history`` verdict."""
    return (
        f"{repo} {branch or '(branch)'}: {stale.get('why') or 'foreign history on the branch'} "
        f"({int(stale.get('foreign') or 0)} foreign commits). A same-branch refresh cannot fix it without a "
        "force-push: rebase it by hand, cancel the row, or allow a legacy -rN rebase."
    )


_HEX = set("0123456789abcdef")


def is_commit_sha(value: Any) -> bool:
    """Whether ``value`` is a hex commit sha (7..64 hex digits) and so safe to hand to ``rev-parse``.

    A ref name (``main``, ``HEAD``, ``origin/main``, ``v1.0``) resolves to a MOVING tip, so a verified head that held
    one would read whatever the branch is now: the tree rule fails closed for anything that is not a sha.
    """
    text = str(value or "")
    return 7 <= len(text) <= 64 and all(c in _HEX for c in text.lower())


def tree_of(port: Any, repo: str, sha: str) -> str:
    """The tree ``sha`` commits to, or ``""`` when the port cannot answer.

    A port may grow a ``tree_of`` reader; the production ``SshMergePort`` shape answers
    ``run_git(repo, "rev-parse", "<sha>^{tree}")`` (one read-only git command).  An
    unparseable answer is ``""``: a tree is only ever read as an object name.
    """
    sha = str(sha or "").strip().lower()
    if not is_commit_sha(sha):
        return ""  # a ref name is not a commit: it would resolve to a moving tip
    reader = getattr(port, "tree_of", None)
    if callable(reader):
        try:
            out = str(reader(repo, sha) or "").strip().lower()
        except Exception:  # noqa: BLE001 - a failed read is no tree
            return ""
        return out if len(out) in (40, 64) and all(c in "0123456789abcdef" for c in out) else ""
    runner = getattr(port, "run_git", None)
    if callable(runner):
        try:
            code, out, _err = runner(repo, "rev-parse", f"{sha}^{{tree}}")
        except Exception:  # noqa: BLE001 - a failed read is no tree
            return ""
        candidate = str(out or "").strip().lower()
        if code == 0 and len(candidate) in (40, 64) and all(c in "0123456789abcdef" for c in candidate):
            return candidate
    return ""


def same_tree(port: Any, repo: str, left: str, right: str) -> bool | None:
    """Whether ``left`` and ``right`` commit to the same tree, or ``None`` when no port can read trees.

    The 2026-11-14 tree rule (the 21:20Z ask): a standing verification at ``left`` still speaks for
    ``right`` when both trees are equal -- the head moved (fix rounds, a rebase) but the verified
    content did not.  ``None`` is "unknown": the standing gate keeps its exact-head rule.
    """
    left, right = str(left or "").strip().lower(), str(right or "").strip().lower()
    if not repo or not is_commit_sha(left) or not is_commit_sha(right):
        return None  # fail closed: only hex shas name a fixed tree, equal strings included
    if left == right:
        return True
    left_tree, right_tree = tree_of(port, repo, left), tree_of(port, repo, right)
    if not left_tree or not right_tree:
        return None
    return left_tree == right_tree
