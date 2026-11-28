"""One verification per (repo, head, target, policy) (lifecycle review item 2, 2026-11-07).

Live 72 h: 2,209 verify children ran for 233 changes, up to 12 per head, and
one of them failed. Each repeat measured a tree that had already been
measured. The verifier's only memory was the row facts the backfill rebuilt
from whatever children were still in the bus listing, so a purged child or a
head mismatch erased it and the head was verified again.

This is the durable memory: one ledger row per verify child the control plane
has seen, written from the bus listing (an observation, never an action, so a
dry-run tick writes it too). The verifier asks it one question per row: has
this key been measured, is it being measured, or did it fail, and why?

* **key** -- ``(repo, full head sha, target sha, policy)``. The target sha is
  the base tip the child measured against (``result.base_sha``); the policy is
  :func:`policy_version`, bumped to re-verify everything after a suite change.
* **reuse** -- a measured key is reused by every row and loop until it is
  older than :data:`REUSE_TTL_S` (the merge gate's own ``base_suite_cache``
  TTL, so the gate never waits on a measurement the verifier will not repeat).
  When the target tip is unknown, the newest measurement of the head is used:
  never worse than the old per-head rule.
* **resubmit** only when the key changes (new head, new target tip, new policy)
  or every earlier attempt failed for an infrastructure reason. Infrastructure
  attempts are bounded (:data:`MAX_INFRA_ATTEMPTS`) with backoff, and the host
  that failed is named so the retry can run elsewhere. A non-infrastructure
  failure (no suite, the branch is gone) is final for its key: retrying it
  cannot change the answer.
* **cap** -- no fixed rate cap by default: capacity (live build slots) drives
  volume. ``HIVE_VERIFY_SUBMITS_PER_HOUR`` > 0 restores a rolling-hour hold
  as an EXPLICIT operator stopgap (operator 2026-11-08 20:25Z: "remove it:
  capacity-driven only"); 0 or unset is unbounded.

Kill switch: ``HIVE_VERIFY_ONCE=0`` (or off/false/no) restores the old
per-row behaviour exactly; the ledger is still written, never read.
"""

from __future__ import annotations

import os
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from hive.core import verify_pins

ENV_ONCE = "HIVE_VERIFY_ONCE"
ENV_POLICY = "HIVE_VERIFY_POLICY_VERSION"
ENV_CAP = "HIVE_VERIFY_SUBMITS_PER_HOUR"
DEFAULT_POLICY = "1"
BASE_SUITE_MARKER = "[verify-base-suite]"
BASE_SUITE_POLICY_PREFIX = "base-suite:"
#: 0 = unbounded (the operator 2026-11-08 20:25Z order: the fixed hourly cap is
#: removed; capacity decides). A positive ``HIVE_VERIFY_SUBMITS_PER_HOUR`` is an
#: explicit stopgap, not the default.
DEFAULT_HOURLY_CAP = 0
#: A measurement is reused for as long as the merge gate trusts it (merge_train.BASE_CACHE_TTL_S).
REUSE_TTL_S = 24 * 3600.0
#: An open child absent from the listing this long is lost (purged or orphaned): an infrastructure attempt.
#: Live real verify run time (verified_at - started_at) was p90 83 min; 4 h is well past it.
OPEN_TTL_S = 4 * 3600.0
RETENTION_S = 14 * 24 * 3600.0
MAX_INFRA_ATTEMPTS = 3
#: A failed child reports no ``base_sha``, so its entry has no target and counted against EVERY target tip for ever:
#: three of them made ``verification_exhausted`` permanent while the target moved on (17 merge_ready rows refused
#: ``suite_unknown``, 2026-11-13).  Such a failure now stops counting only on evidence the target moved after it (a
#: later entry of the repo naming another target), and a head gets at most this many of them in its lifetime: then it
#: is exhausted for good, as before, so a persistent fault cannot resubmit for ever.
MAX_UNATTRIBUTED_INFRA = 2 * MAX_INFRA_ATTEMPTS
#: The same bound over ALL infrastructure failures of a head (repo, head, policy), whatever target they named: the
#: per-target attempt bound alone lets a persistent fault on a moving target run 3 children per target for ever (fifth
#: review: 144 suite runs in 48 h).  Head faults (``HEAD_FAULT_REASONS``) and final failures have their own rules.
MAX_INFRA_LIFETIME = MAX_UNATTRIBUTED_INFRA
#: Failure reasons that say something about the head, not the host or the tree: they never age out.
HEAD_FAULT_REASONS = frozenset({"no_counts", "tests_failed"})
BACKOFF_S = 300.0
#: An archived attempt of a requeued child is kept as ``<child_id><ATTEMPT_SEP><finished_at>``.
ATTEMPT_SEP = "#"

#: Failures that say something about the KEY, not the host: the same submission can only fail the same way.
FINAL_REASONS = frozenset(
    {"no_verify_suite", "branch_not_found", "invalid_head_branch", "invalid_base_branch", "no_private_remote"}
)
OPEN_STATUSES = frozenset({"queued", "offered", "claimed", "running"})
_FALSE = frozenset({"0", "off", "false", "no"})
_SHA40 = re.compile(r"\b([0-9a-f]{40})\b")
_HINT = re.compile(r"verification of ([0-9a-f]{7,40})", re.I)

DDL = """
CREATE TABLE IF NOT EXISTS verify_ledger (
  child_id TEXT PRIMARY KEY,
  repo TEXT NOT NULL,
  head_sha TEXT NOT NULL,
  requested_head TEXT NOT NULL DEFAULT '',
  target_sha TEXT NOT NULL DEFAULT '',
  policy TEXT NOT NULL,
  status TEXT NOT NULL,
  infra INTEGER NOT NULL DEFAULT 0,
  failure_reason TEXT,
  host TEXT,
  suite_version TEXT,
  regression INTEGER,
  from_cache INTEGER,
  submitted_at REAL,
  finished_at REAL,
  seen_at REAL NOT NULL,
  tests_base TEXT,
  tests_head TEXT
);
CREATE INDEX IF NOT EXISTS idx_verify_ledger_head ON verify_ledger (repo, head_sha);
"""


#: Columns added after the table first shipped (2026-11-11): the measured pass/fail counts, so a row that reuses a
#: sibling's measurement (``verified_once``) gets the same facts the merge gate reads (``tests_base``/``tests_head``).
#: ``ALTER TABLE ... ADD COLUMN`` on a stored table (:func:`ensure_columns`).
ADDED_COLUMNS = (("tests_base", "TEXT"), ("tests_head", "TEXT"))


def _env(env: Mapping[str, str] | None) -> Mapping[str, str]:
    return os.environ if env is None else env


def enabled(env: Mapping[str, str] | None = None) -> bool:
    """``HIVE_VERIFY_ONCE``: on unless set to 0/off/false/no."""
    return str(_env(env).get(ENV_ONCE, "1")).strip().lower() not in _FALSE


def policy_version(env: Mapping[str, str] | None = None) -> str:
    return str(_env(env).get(ENV_POLICY) or DEFAULT_POLICY).strip() or DEFAULT_POLICY


def hourly_cap(env: Mapping[str, str] | None = None) -> int:
    """The rolling-hour hold: 0 = unbounded (default), > 0 = the explicit stopgap."""
    try:
        return max(0, int(str(_env(env).get(ENV_CAP, DEFAULT_HOURLY_CAP)).strip()))
    except ValueError:
        return DEFAULT_HOURLY_CAP


def _text(value: Any) -> str:
    return str(value or "").strip()


def same_sha(left: Any, right: Any) -> bool:
    a, b = _text(left).lower(), _text(right).lower()
    if len(a) < 7 or len(b) < 7:
        return False
    return a == b or a.startswith(b) or b.startswith(a)


def _result(row: Mapping[str, Any]) -> dict[str, Any]:
    import json

    value = row.get("result")
    if isinstance(value, Mapping):
        return dict(value)
    if isinstance(value, str) and value.strip():
        try:
            parsed = json.loads(value)
        except ValueError:
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def is_verify_child(row: Mapping[str, Any]) -> bool:
    """A control-plane head verification or exact target-tip base check."""
    return (
        isinstance(row, Mapping)
        and _text(row.get("kind")).startswith("verify:")
        and (
            "[verify]" in str(row.get("description") or "")
            or str(row.get("description") or "").startswith(BASE_SUITE_MARKER)
        )
        and bool(_text(row.get("id")))
    )


def child_head(row: Mapping[str, Any]) -> str:
    """The head the child measured (its result), else the full sha its brief asked for, else the short hint."""
    result = _result(row)
    measured = _text(result.get("head_sha")).lower()
    if measured:
        return measured
    return requested_head(row)


def requested_head(row: Mapping[str, Any]) -> str:
    """The head the child's brief asked for: the full sha in the description, else the short hint."""
    description = str(row.get("description") or "")
    try:
        pins = verify_pins.parse(description)
    except ValueError:
        pins = None
    if pins:
        return pins[0]
    full = _SHA40.search(description.lower())
    if full:
        return full.group(1)
    hint = _HINT.search(description)
    return hint.group(1).lower() if hint else ""


def _host(urn: Any) -> str:
    parts = _text(urn).split(":")
    return parts[3] if len(parts) > 3 else ""


def _number(value: Any) -> float | None:
    try:
        return float(value) if value is not None and value != "" else None
    except (TypeError, ValueError):
        return None


def _observe(row: Mapping[str, Any]) -> dict[str, Any] | None:
    """The ledger fields one listing row says, or ``None`` when it is not a keyed verify child."""
    from hive.cp.runner import suite_verdict

    head = child_head(row)
    repo = _text(row.get("repo")) or _text(_result(row).get("repo"))
    if not head or not repo:
        return None
    result = _result(row)
    status = _text(row.get("status"))
    reason = _text(result.get("failure_reason") or result.get("failure_class"))
    description = str(row.get("description") or "")
    try:
        pins = verify_pins.parse(description)
    except ValueError:
        pins = None
    if status == "done" and (fault := verify_pins.refusal(description, result)):
        status, reason = "failed", fault
    if pins and status != "done":
        head = pins[0]
    fields: dict[str, Any] = {
        "repo": repo,
        "head_sha": head,
        "requested_head": requested_head(row) or head,
        "target_sha": pins[1] if pins else _text(result.get("base_sha")).lower(),
        "host": _host(row.get("claimed_by")) or _host(result.get("last_failed_claimant")),
        "suite_version": _text(result.get("suite_version")) or None,
        "from_cache": 1 if result.get("from_cache") else 0,
        "submitted_at": _number(row.get("started_at") or row.get("created_at")),
        "finished_at": None,
        "regression": None,
        "failure_reason": None,
        "infra": 0,
        "tests_base": None,
        "tests_head": None,
    }
    if status in OPEN_STATUSES:
        fields["status"] = "open"
        return fields
    fields["finished_at"] = _number(result.get("verified_at") or row.get("ended_at") or row.get("last_update_at"))
    if status == "done":
        head_counts = result.get("tests_head")
        verdict = suite_verdict(result.get("tests_base"), head_counts)
        if verdict is not None:
            fields.update(status="measured", regression=1 if verdict else 0)
            fields["tests_base"] = _counts(result.get("tests_base"))
            fields["tests_head"] = _counts(result.get("tests_head"))
            return fields
        reason = reason or "no_counts"
    fields["status"] = "failed"
    fields["failure_reason"] = reason or status or "unknown"
    fields["infra"] = 0 if fields["failure_reason"] in FINAL_REASONS | HEAD_FAULT_REASONS else 1
    return fields


def _counts(value: Any) -> str | None:
    """The pass/fail counts of one suite side as compact JSON (``{"passed", "failed"}``), or ``None``.

    Keep the counts and a compact hard-failure marker: dropping the latter can
    turn a compile failure into a green measurement when the ledger is reused.
    """
    if not isinstance(value, Mapping):
        return None
    try:
        counts = {"passed": int(value["passed"]), "failed": int(value["failed"])}
    except (KeyError, TypeError, ValueError):
        if not value.get("hard_failed"):
            return None
        counts = {}
    if value.get("hard_failed"):
        counts["hard_failed"] = True
    import json

    return json.dumps(counts, sort_keys=True)


def _load_counts(value: Any) -> dict[str, int] | None:
    """Stored counts and their hard-failure marker, or None (never guessed)."""
    import json

    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = json.loads(value)
    except ValueError:
        return None
    if not isinstance(parsed, dict):
        return None
    try:
        counts = {"passed": int(parsed["passed"]), "failed": int(parsed["failed"])}
    except (KeyError, TypeError, ValueError):
        if not parsed.get("hard_failed"):
            return None
        counts = {}
    if parsed.get("hard_failed"):
        counts["hard_failed"] = True
    return counts


def _load_head_counts(base_value: Any, head_value: Any, regression: Any) -> dict[str, int] | None:
    """Recover the rejection bit from legacy rows that discarded hard_failed."""
    base, head = _load_counts(base_value), _load_counts(head_value)
    if (head is not None and regression == 1 and not head.get("hard_failed")
            and (base is None or head.get("failed", 0) <= base.get("failed", 0))):
        head["hard_failed"] = True
    return head


async def ensure_columns(conn: Any) -> None:
    """Add :data:`ADDED_COLUMNS` to a ledger table created before they existed (idempotent).

    ``PRAGMA table_info`` answers no columns only when the table does not exist (a table with no ROWS still lists
    its columns): there is nothing to alter then, and ``ALTER TABLE`` on a missing table would raise.
    """
    cursor = await conn.execute("PRAGMA table_info(verify_ledger)")
    present = {str(row[1]) for row in await _fetchall(cursor)}
    for name, kind in ADDED_COLUMNS:
        if present and name not in present:
            await conn.execute(f"ALTER TABLE verify_ledger ADD COLUMN {name} {kind}")


async def ensure_schema(conn: Any) -> None:
    for statement in DDL.split(";"):
        if statement.strip():
            await conn.execute(statement)
    await ensure_columns(conn)


async def record_children(
    conn: Any, jobs: Iterable[Mapping[str, Any]], *, now: float, env: Mapping[str, str] | None = None
) -> dict[str, int]:
    """Write every verify child in ``jobs`` into the ledger; mark long-unseen open ones lost; prune old rows.

    Call it only with a listing that was actually read: an empty or failed read must never mark anything lost.
    """
    policy = policy_version(env)
    counts = {"recorded": 0, "lost": 0, "pruned": 0}
    seen: list[str] = []
    for row in jobs or ():
        if not is_verify_child(row):
            continue
        fields = _observe(row)
        if fields is None:
            continue
        child_id = _text(row.get("id"))
        seen.append(child_id)
        cursor = await conn.execute(
            "SELECT target_sha, policy, status, finished_at, submitted_at FROM verify_ledger WHERE child_id = ?",
            (child_id,),
        )
        prior = await _fetchone(cursor)
        if prior is not None:
            # a child keeps the policy it was first seen under, and a measured target never goes back to unknown
            fields["target_sha"] = fields["target_sha"] or _text(prior[0])
            row_policy = _text(prior[1]) or policy
            prior_status, prior_finished, prior_submitted = _text(prior[2]), _number(prior[3]), _number(prior[4])
            if prior_status in ("failed", "measured") and (
                fields["status"] == "open"
                or (fields["finished_at"] and prior_finished and abs(fields["finished_at"] - prior_finished) > 1.0)
            ):
                # the bus requeued this child (decision logic, doctor, operator): the same id runs again. The
                # finished attempt stays in the ledger under its own id, so the attempt count, the failed host
                # and the measurement are not erased by the rerun, and the rerun counts toward the hourly cap.
                await conn.execute(
                    "INSERT OR IGNORE INTO verify_ledger (child_id, repo, head_sha, requested_head, target_sha, "
                    "policy, status, infra, failure_reason, host, suite_version, regression, from_cache, "
                    "submitted_at, finished_at, seen_at, tests_base, tests_head) SELECT ?, repo, head_sha, "
                    "requested_head, target_sha, policy, status, infra, failure_reason, host, suite_version, "
                    "regression, from_cache, submitted_at, finished_at, seen_at, tests_base, tests_head "
                    "FROM verify_ledger WHERE child_id = ?",
                    (f"{child_id}{ATTEMPT_SEP}{int(prior_finished or 0)}", child_id),
                )
                if (fields["submitted_at"] or 0.0) <= (prior_finished or 0.0):
                    fields["submitted_at"] = float(now)
            elif prior_status == "open" and prior_submitted and (fields["submitted_at"] or 0.0) < prior_submitted:
                # a rerun keeps the submission stamp it was given when it was reopened
                fields["submitted_at"] = prior_submitted
        else:
            # Base checks measure a target against itself. Keep them out of delivery verification reuse.
            row_policy = (
                BASE_SUITE_POLICY_PREFIX + policy
                if str(row.get("description") or "").startswith(BASE_SUITE_MARKER)
                else policy
            )
        await conn.execute(
            "INSERT OR REPLACE INTO verify_ledger (child_id, repo, head_sha, requested_head, target_sha, policy, "
            "status, infra, failure_reason, host, suite_version, regression, from_cache, submitted_at, finished_at, "
            "seen_at, tests_base, tests_head) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                child_id,
                fields["repo"],
                fields["head_sha"],
                fields["requested_head"],
                fields["target_sha"],
                row_policy,
                fields["status"],
                fields["infra"],
                fields["failure_reason"],
                fields["host"] or None,
                fields["suite_version"],
                fields["regression"],
                fields["from_cache"],
                fields["submitted_at"],
                fields["finished_at"],
                float(now),
                fields["tests_base"],
                fields["tests_head"],
            ),
        )
        counts["recorded"] += 1
    if seen:
        placeholders = ",".join("?" for _ in seen)
        cursor = await conn.execute(
            f"UPDATE verify_ledger SET status = 'failed', infra = 1, failure_reason = 'lost', finished_at = ? "
            f"WHERE status = 'open' AND seen_at < ? AND child_id NOT IN ({placeholders})",
            (float(now), float(now) - OPEN_TTL_S, *seen),
        )
        counts["lost"] = max(0, int(getattr(cursor, "rowcount", 0) or 0))
        # retention runs only on a listing that held verify children, like the lost-marking above
        cursor = await conn.execute("DELETE FROM verify_ledger WHERE seen_at < ?", (float(now) - RETENTION_S,))
        counts["pruned"] = max(0, int(getattr(cursor, "rowcount", 0) or 0))
    return counts


async def _fetchone(cursor) -> Any:
    row = cursor.fetchone()
    if hasattr(row, "__await__"):
        row = await row
    return row


async def _fetchall(cursor) -> list[Any]:
    rows = cursor.fetchall()
    if hasattr(rows, "__await__"):
        rows = await rows
    return list(rows or [])


@dataclass(frozen=True)
class Entry:
    child_id: str
    repo: str
    head_sha: str
    target_sha: str
    policy: str
    status: str
    infra: bool
    failure_reason: str
    host: str
    submitted_at: float
    finished_at: float
    requested_head: str = ""
    #: the measured counts (``{"passed", "failed"}``); ``None`` for an entry recorded before they were kept
    tests_base: dict[str, int] | None = None
    tests_head: dict[str, int] | None = None


def _is_red(entry: Entry) -> bool:
    """Whether a measured entry's head failed more tests than its base (the merge gate's own comparison)."""
    base, head = entry.tests_base, entry.tests_head
    if not isinstance(base, dict) or not isinstance(head, dict):
        return False
    if head.get("hard_failed"):
        return True
    try:
        return int(head["failed"]) > int(base["failed"])
    except (KeyError, TypeError, ValueError):
        return False


@dataclass
class Ledger:
    """What the ledger knows at ``now``, read once per tick; pure lookups after that."""

    entries: list[Entry]
    now: float
    policy: str = DEFAULT_POLICY

    def _of(self, repo: str, head: str) -> list[Entry]:
        return [e for e in self.entries if e.repo == repo and e.policy == self.policy and same_sha(e.head_sha, head)]

    def knows(self, repo: str, head: str) -> bool:
        """Whether the ledger has ANY attempt at this head (if not, the old row facts still speak)."""
        return bool(self._of(repo, head)) or self.moved(repo, head) is not None

    def moved(self, repo: str, head: str) -> Entry | None:
        """A fresh measurement asked for ``head`` that found the branch had moved and measured its tip instead.

        The row still names the old head only until the backfill reads the tip; submitting again for the old
        head would measure the same tip again (the 30-minute repeat of 2026-11-07).
        """
        for e in self.entries:
            if (
                e.repo == repo
                and e.policy == self.policy
                and e.status == "measured"
                and e.requested_head
                and same_sha(e.requested_head, head)
                and not same_sha(e.head_sha, head)
                and self.now - (e.finished_at or e.submitted_at or 0.0) <= REUSE_TTL_S
            ):
                return e
        return None

    def previous_terminal(self, repo: str, head: str, target: str) -> Entry | None:
        """Immutable generation of an exact pair, including an expired successful measurement."""
        return max(
            (e for e in self.entries if e.repo == repo and e.policy == self.policy
             and e.head_sha == head and e.target_sha == target and e.status in {"failed", "measured"}),
            key=lambda e: (e.finished_at or e.submitted_at or 0.0, e.child_id),
            default=None,
        )

    def measured(self, repo: str, head: str, target: str = "") -> Entry | None:
        """The newest reusable measurement of the key; any target when ``target`` is unknown."""
        fresh = [
            e
            for e in self._of(repo, head)
            if e.status == "measured" and self.now - (e.finished_at or e.submitted_at or 0.0) <= REUSE_TTL_S
        ]
        if verify_pins.full_commit(head) and verify_pins.full_commit(target):
            fresh = [e for e in fresh if e.head_sha == head and e.target_sha == target]
        elif target:
            fresh = [e for e in fresh if same_sha(e.target_sha, target)]
        # newest wins; at the same instant a red measurement outranks a green one, never insertion order (review
        # 2026-11-13: a green stood over a red measured at the same finished_at and target)
        return max(fresh, key=lambda e: (e.finished_at or e.submitted_at or 0.0, _is_red(e)), default=None)

    def hard_failure(self, repo: str, head: str) -> Entry | None:
        """A legacy measured hard failure remains a fault after its reuse window."""
        return next((e for e in self._of(repo, head) if e.status == "measured"
                     and isinstance(e.tests_head, dict) and e.tests_head.get("hard_failed")), None)

    def open(self, repo: str, head: str) -> Entry | None:
        return next((e for e in self._of(repo, head) if e.status == "open"), None)

    def _when(self, entry: Entry) -> float:
        """When an entry happened: its finish, else its submission, else now; never later than now (a skewed clock
        must not read as 'after every failure', and an undated failure is never 'earlier' than anything)."""
        return min(entry.finished_at or entry.submitted_at or self.now, self.now)

    def _first_seen(self, repo: str, target: str) -> float | None:
        """When the repo's ledger (this policy) FIRST names ``target``: the earliest submission of an entry naming it.

        ``None`` when no entry names it.  An entry with no timestamps at all dates to 0.0: it cannot prove the target
        is new, so it never releases anything.  Clamped to now, like :meth:`_when`.
        """
        seen = [
            min(e.submitted_at or e.finished_at or 0.0, self.now)
            for e in self.entries
            if e.repo == repo and e.policy == self.policy and same_sha(e.target_sha, target)  # '' never matches
        ]
        return min(seen, default=None)

    def _unattributed_infra(self, repo: str, head: str) -> list[Entry]:
        """The head's failed infrastructure attempts that never named a target and say nothing about the head itself."""
        return [
            e
            for e in self._of(repo, head)
            if e.status == "failed" and e.infra and not e.target_sha and e.failure_reason not in HEAD_FAULT_REASONS
        ]

    def _target_moved_after(self, repo: str, entry: Entry, target: str) -> bool:
        """Evidence the current target is not the one ``entry`` ran against: it was first SEEN in the repo's ledger
        strictly after the failure (an entry naming it was submitted later, and no earlier entry names it).

        Dating the target's first appearance, not "some later entry names another target", is what releases a head that
        failed under X once the target is Y even when the last entry naming X finished before the failures, and what
        keeps a long job against an old target from releasing a head on a static one (third review, 2026-11-13).

        Two residuals, both conservative (the head stays exhausted, never the reverse):

        * a target that RETURNS to a tip first seen before the failures (a revert, a reset) does not release them, until
          a never-seen tip arrives;
        * a target that moved to a tip nothing has been measured at yet has no first sighting: the head stays blocked
          until another row's verification names the new tip.  The ``ask_human`` text says so.
        """
        first = self._first_seen(repo, target)
        return first is not None and first > self._when(entry)

    def failures(self, repo: str, head: str, target: str = "") -> list[Entry]:
        """Failed attempts that speak for this key: the same target; a final or head-fault failure that named none; an
        infrastructure failure that named none, until the current target is first seen after it (never once the head holds
        :data:`MAX_UNATTRIBUTED_INFRA` of them)."""
        out = [e for e in self._of(repo, head) if e.status == "failed"]
        if target:
            loose = self._unattributed_infra(repo, head)
            capped = len(self._after_measurement(repo, head, loose)) >= MAX_UNATTRIBUTED_INFRA
            ageable = {id(e) for e in loose}

            def speaks(e: Entry) -> bool:
                if same_sha(e.target_sha, target):
                    return True
                if e.target_sha:
                    return False
                return id(e) not in ageable or capped or not self._target_moved_after(repo, e, target)

            out = [e for e in out if speaks(e)]
        return sorted(out, key=lambda e: e.finished_at or e.submitted_at or 0.0)

    def _after_measurement(self, repo: str, head: str, entries: list[Entry]) -> list[Entry]:
        """The ``entries`` finished strictly AFTER the head's newest measurement (any target; 0.0 when it has none).

        A head that measured since a fault is healthy: counting its old transient faults exhausted it at the 6th one,
        5 h into a 48 h simulation with one flake per target move (sixth review, 2026-11-13).  A persistent fault never
        produces a measurement, so this leaves the storm bound alone.
        """
        cutoff = max((self._measured_at(e) for e in self._of(repo, head) if e.status == "measured"), default=0.0)
        return [e for e in entries if self._when(e) > cutoff]

    def _measured_at(self, entry: Entry) -> float:
        """When a MEASUREMENT happened, for the cutoff: strict where :meth:`_when` is lenient.

        ``_when`` reads an undated entry as now and clamps a future one to now, which suits a failure (never earlier
        than anything) but made a skewed-clock or undated measurement a cutoff of now every tick: later failures were
        never 'after' it and the caps never fired (88 submissions in a +48 h simulation, v2 review 2026-11-14).  Its
        finish when that is in the past, else its submission when that is, else 0.0: it resets nothing.
        """
        for stamp in (entry.finished_at, entry.submitted_at):
            if stamp and stamp <= self.now:
                return stamp
        return 0.0

    def infra_failures(self, repo: str, head: str) -> list[Entry]:
        """The head's infrastructure failures since its newest measurement, at any target: the lifetime cap's count."""
        return self._after_measurement(
            repo,
            head,
            [
                e
                for e in self._of(repo, head)
                if e.status == "failed" and e.infra and e.failure_reason not in HEAD_FAULT_REASONS
            ],
        )

    def infra_hosts(self, repo: str, head: str) -> list[str]:
        """The hosts of every infrastructure failure of this head, aged out or not: a retry should go elsewhere."""
        return sorted({e.host for e in self._of(repo, head) if e.status == "failed" and e.infra and e.host})

    def submitted_since(self, since: float) -> int:
        return sum(1 for e in self.entries if (e.submitted_at or 0.0) >= since)


async def load(
    conn: Any, *, now: float, env: Mapping[str, str] | None = None, base_suite_head: tuple[str, str] | None = None
) -> Ledger:
    query = (
        "SELECT child_id, repo, head_sha, target_sha, policy, status, infra, failure_reason, host, "
        "submitted_at, finished_at, requested_head, tests_base, tests_head, regression FROM verify_ledger"
    )
    policy = policy_version(env)
    if base_suite_head is None:
        cursor = await conn.execute(query + " WHERE policy NOT GLOB ?", (BASE_SUITE_POLICY_PREFIX + "*",))
    else:
        policy = BASE_SUITE_POLICY_PREFIX + policy
        cursor = await conn.execute(query + " WHERE repo=? AND head_sha=? AND policy=?", (*base_suite_head, policy))
    entries = [
        Entry(
            child_id=_text(r[0]),
            repo=_text(r[1]),
            head_sha=_text(r[2]),
            target_sha=_text(r[3]),
            policy=_text(r[4]),
            status=_text(r[5]),
            infra=bool(r[6]),
            failure_reason=_text(r[7]),
            host=_text(r[8]),
            submitted_at=float(r[9] or 0.0),
            finished_at=float(r[10] or 0.0),
            requested_head=_text(r[11]),
            tests_base=_load_counts(r[12]),
            tests_head=_load_head_counts(r[12], r[13], r[14]),
        )
        for r in await _fetchall(cursor)
    ]
    return Ledger(entries=entries, now=float(now), policy=policy)


def reuse_facts(ledger: Ledger, *, repo: str, head: str, target: str = "") -> dict[str, Any]:
    """The verification facts a row takes from the ledger's reusable measurement of its key, or ``{}``.

    The verifier answers ``verified_once`` from :meth:`Ledger.measured` -- a sibling row's verify child measured this
    head against this target -- and submits nothing; the backfill only read the row's OWN children, so the merge gate
    answered ``not_verified_at_head`` for ever (drain 2026-11-11). One rule for both: the same lookup (same head,
    same target, same TTL, any target when the row's target tip is unknown). A measurement without its counts (an
    entry recorded before they were kept) is no fact: the counts are never guessed.
    """
    if not repo or not head:
        return {}
    measured = ledger.measured(repo, head, target)
    if measured is None or not isinstance(measured.tests_base, dict) or not isinstance(measured.tests_head, dict):
        return {}
    facts: dict[str, Any] = {
        "verified_head": measured.head_sha,
        "tests_base": dict(measured.tests_base),
        "tests_head": dict(measured.tests_head),
        "verification_reused_child": measured.child_id,
    }
    if measured.target_sha:
        facts["verified_base"] = measured.target_sha
    return facts


def idempotency_key(repo: str, head: str, target: str, policy: str, attempt: int) -> str:
    """Coalesce active verifications of a head across target tips and retries.

    The bus enforces uniqueness only while a job is active, so a terminal child
    does not prevent a later verification at a new target or a retry.
    """
    return f"verify-head:{repo}:{head.lower()[:12]}"
