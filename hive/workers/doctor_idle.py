"""Doctor idle capacity (operator 2026-11-03: "[The doctor] sits idle a lot").

Two pieces the sweep halves share:

* :class:`EvalSkip` -- the CHURN guard. Measured live (60 min to 03:30Z):
  ~1,700 remediation evaluations an hour, ~1,650 of them ``no_change``
  re-derivations of the same rows (``healthy_row`` 503, ``merged_already``
  390, ``obsolete_delivery`` 390, continuation 333), each one a bus or git
  mirror read. A half asks :meth:`EvalSkip.lookup` before it evaluates a row;
  a row whose fingerprint (status, delivered head, branches, result minus
  timestamps, plus the half's own external revision) is unchanged since a
  ``no_change`` answer gets that answer back without the work, until the
  fingerprint changes or the TTL expires (shorter while the row has a live
  timer). Only ``no_change`` is ever cached: a row that acted, failed,
  deferred or was skipped is evaluated again next sweep. The closure (which
  feeds the SLO watchdog and ``doctor_next``) is never skipped.

* :class:`Utilization` -- WHY the doctor is idle: review-slot and fix-slot use
  over the last 15 minutes, evaluations skipped vs evaluated vs acted, and a
  reason for each idle slot (``cooldown``, ``waiting_on_merge_pass``,
  ``waiting_on_author``, ``waiting_on_operator``, ``no_fixer``,
  ``nothing_eligible``).

Pure and stdlib-only; ``doctor.py`` owns the process-wide instances.
"""

from __future__ import annotations

import hashlib
import json
import os
import threading
import time
from collections import deque
from collections.abc import Callable, Iterable
from typing import Any


def _switch(name: str, default: str) -> bool:
    return os.environ.get(name, default).strip().lower() not in ("0", "false", "no", "off", "")


def _env_float(name: str, default: float) -> float:
    try:
        value = float(os.environ.get(name, "") or default)
    except ValueError:
        return default
    return value if value >= 0 else default


#: ``0`` evaluates every row every sweep (the old behaviour).
SKIP_ENABLED = _switch("HIVE_DOCTOR_EVAL_SKIP", "1")
#: An unchanged row is re-evaluated at least this often anyway.
SKIP_TTL_SEC = _env_float("HIVE_DOCTOR_EVAL_SKIP_TTL_SEC", 300.0)
#: A row with a live timer (a backoff, a next attempt) is re-evaluated no later
#: than its timer, and never skipped for less than this.
SKIP_TIMER_FLOOR_SEC = _env_float("HIVE_DOCTOR_EVAL_SKIP_TIMER_FLOOR_SEC", 30.0)
#: The utilisation window.
UTIL_WINDOW_SEC = _env_float("HIVE_DOCTOR_UTIL_WINDOW_SEC", 900.0)

#: Result keys that change without the row changing (the merge pass stamps
#: ``at`` on every pass, ~2 min, even when its decision is the same).
_VOLATILE = {"merge_pass": ("at",), "doctor_next": ("since",)}
#: Top-level fields that move without the row changing (every doctor PATCH
#: stamps ``last_update_at``; a lease is renewed). EVERY other field is part
#: of the fingerprint: an evaluation may read any of them (Codex round 1:
#: ``retry_count``, ``max_retries``, ``claimed_by``).
_VOLATILE_ROW = frozenset({"last_update_at", "claim_lease_expires_at", "result"})


def _result(row: dict[str, Any]) -> dict[str, Any]:
    res = row.get("result")
    if isinstance(res, str):
        try:
            res = json.loads(res)
        except ValueError:
            return {"_raw": res}
    return dict(res) if isinstance(res, dict) else {}


def row_fingerprint(row: dict[str, Any], extra: str = "") -> str:
    """A digest of everything about ``row`` an evaluation reads from the row itself.

    Every field but the volatile timestamps; the merge pass's DECISION
    (decision, reasons, sha, target) is part of it, its timestamp is not; a
    new review, a new head, a status move or a retry count changes it."""
    res = _result(row)
    for key, drop in _VOLATILE.items():
        if isinstance(res.get(key), dict):
            res[key] = {k: v for k, v in res[key].items() if k not in drop}
    body = {k: v for k, v in row.items() if k not in _VOLATILE_ROW}
    body["result"] = res
    body["extra"] = extra
    raw = json.dumps(body, sort_keys=True, default=str, separators=(",", ":"))
    return hashlib.sha256(raw.encode()).hexdigest()[:24]


def live_timer(row: dict[str, Any]) -> float | None:
    """The earliest ``next_attempt_at`` the row carries (doctor_next, review_state, strong_review)."""
    res = _result(row)
    holders: list[Any] = [res.get("doctor_next"), res.get("review_state")]
    rs = res.get("review_state")
    if isinstance(rs, dict):
        holders.append(rs.get("strong_review"))
    times = []
    for holder in holders:
        if isinstance(holder, dict):
            at = holder.get("next_attempt_at")
            if isinstance(at, (int, float)) and not isinstance(at, bool) and at > 0:
                times.append(float(at))
    return min(times) if times else None


def repo_epochs(rows: Iterable[dict[str, Any]]) -> dict[str, str]:
    """``{repo: digest}`` of (id, status, head) of every listed row of the repo.

    A sibling row merged, cancelled or re-delivered changes its repo's epoch, so
    a merged/obsolete decision about the repo's other rows is made again."""
    by_repo: dict[str, list[tuple[str, str, str]]] = {}
    for row in rows or []:
        if not isinstance(row, dict):
            continue
        repo = str(row.get("repo") or row.get("project") or "")
        res = _result(row)
        head = str(res.get("head_sha") or res.get("remote_sha") or "")
        by_repo.setdefault(repo, []).append((str(row.get("id") or ""), str(row.get("status") or ""), head))
    return {
        repo: hashlib.sha256(json.dumps(sorted(items)).encode()).hexdigest()[:16] for repo, items in by_repo.items()
    }


class EvalSkip:
    """Remembers ``no_change`` answers per (half, row) until the row changes."""

    CACHEABLE = frozenset({"no_change"})

    def __init__(
        self,
        *,
        clock: Callable[[], float] | None = None,
        ttl: float | None = None,
        enabled: bool | None = None,
        timer_floor: float | None = None,
    ):
        self.clock = clock or time.time
        self.ttl = SKIP_TTL_SEC if ttl is None else float(ttl)
        self.enabled = SKIP_ENABLED if enabled is None else bool(enabled)
        self.timer_floor = SKIP_TIMER_FLOOR_SEC if timer_floor is None else float(timer_floor)
        self._lock = threading.Lock()
        self._entries: dict[tuple[str, str], tuple[str, float, Any]] = {}
        self.counts: dict[str, dict[str, int]] = {}

    def _count(self, half: str, word: str) -> None:
        bucket = self.counts.setdefault(half, {"evaluated": 0, "skipped": 0})
        bucket[word] = bucket.get(word, 0) + 1

    def lookup(self, half: str, row: dict[str, Any], *, extra: str = "", now: float | None = None) -> Any:
        """The remembered answer for an UNCHANGED row (counted ``skipped``), else None (``evaluated``)."""
        jid = str(row.get("id") or "")
        if not self.enabled or not jid:
            self._count(half, "evaluated")
            return None
        now = self.clock() if now is None else float(now)
        with self._lock:
            hit = self._entries.get((half, jid))
            if hit is not None and hit[1] > now and hit[0] == row_fingerprint(row, extra):
                self._count(half, "skipped")
                return hit[2]
            self._entries.pop((half, jid), None)
        self._count(half, "evaluated")
        return None

    def remember(
        self, half: str, row: dict[str, Any], outcome: Any, *, extra: str = "", now: float | None = None
    ) -> bool:
        """Keep ``outcome`` for an unchanged row when its status is ``no_change`` (True when kept)."""
        jid = str(row.get("id") or "")
        status = getattr(outcome, "status", None)
        if status is None and isinstance(outcome, dict):
            status = outcome.get("status")
        if not self.enabled or not jid or status not in self.CACHEABLE:
            with self._lock:
                self._entries.pop((half, jid), None)
            return False
        now = self.clock() if now is None else float(now)
        until = now + self.ttl
        timer = live_timer(row)
        if timer is not None and timer > now:
            until = min(until, max(timer, now + self.timer_floor))
        elif timer is not None:
            return False  # a timer already due: the row is about to move, evaluate it every sweep
        with self._lock:
            self._entries[(half, jid)] = (row_fingerprint(row, extra), until, outcome)
            if len(self._entries) > 20000:
                self._entries = {k: v for k, v in self._entries.items() if v[1] > now}
        return True

    def forget(self, row_id: str) -> None:
        with self._lock:
            for key in [k for k in self._entries if k[1] == str(row_id)]:
                del self._entries[key]

    def take_counts(self) -> dict[str, dict[str, int]]:
        """This sweep's per-half counts (reset)."""
        with self._lock:
            out, self.counts = self.counts, {}
        return out


# ── utilisation ─────────────────────────────────────────────────────────────

COOLDOWN = "cooldown"
WAIT_MERGE_PASS = "waiting_on_merge_pass"
WAIT_AUTHOR = "waiting_on_author"
WAIT_OPERATOR = "waiting_on_operator"
NO_FIXER = "no_fixer"
NOTHING = "nothing_eligible"

#: doctor_next reasons that are a review the doctor WILL run once a timer passes.
_REVIEW_COOLDOWN = frozenset(
    {
        "strong_review_backoff",
        "strong_review_cooldown",
        "strong_review_truncated",
        "strong_review_failed",
        "strong_review_waiting",
        "all_reviewers_unavailable",
        "would_direct_review",
    }
)
#: doctor_next reasons that are a fix the doctor WILL dispatch once a timer passes.
_FIX_COOLDOWN = frozenset({"grind_grace", "dispatch_capped"})


def _category(nxt: Any, *, fix: bool) -> str | None:
    if not isinstance(nxt, dict):
        return None
    reason, owner = str(nxt.get("reason") or ""), str(nxt.get("owner") or "")
    if (not fix and reason in _REVIEW_COOLDOWN) or (fix and reason in _FIX_COOLDOWN):
        return COOLDOWN
    if fix and reason == "no_fixer_available":
        return NO_FIXER
    if owner == "merge_pass":
        return WAIT_MERGE_PASS
    if owner == "author":
        return WAIT_AUTHOR
    if owner in ("operator", "orchestrator"):
        return WAIT_OPERATOR
    return None


_ORDER = (COOLDOWN, NO_FIXER, WAIT_MERGE_PASS, WAIT_AUTHOR, WAIT_OPERATOR)


def idle_reasons(nexts: Iterable[Any], free: int, *, fix: bool = False) -> list[str]:
    """One reason per idle slot: the waiting rows' categories in priority order, then ``nothing_eligible``."""
    counts: dict[str, int] = {}
    for nxt in nexts or []:
        cat = _category(nxt, fix=fix)
        if cat:
            counts[cat] = counts.get(cat, 0) + 1
    out: list[str] = []
    for cat in _ORDER:
        take = min(counts.get(cat, 0), max(0, free - len(out)))
        out.extend([cat] * take)
    out.extend([NOTHING] * max(0, free - len(out)))
    return out


class Utilization:
    """Slot use over a window, evaluation counts and the idle reasons of the last sweep."""

    def __init__(self, *, clock: Callable[[], float] | None = None, window: float | None = None):
        self.clock = clock or time.time
        self.window = UTIL_WINDOW_SEC if window is None else float(window)
        self._lock = threading.Lock()
        self.samples: deque[tuple[float, int, int, int, int]] = deque()
        self.evals: deque[tuple[float, int, int, int]] = deque()
        self.idle: dict[str, list[str]] = {"review": [], "fix": []}
        self.waiting: dict[str, int] = {}

    def _trim(self, now: float) -> None:
        for dq in (self.samples, self.evals):
            while dq and now - dq[0][0] > self.window:
                dq.popleft()

    def sample(self, *, reviews: int, reviews_max: int, fixes: int, fixes_max: int, now: float | None = None) -> None:
        now = self.clock() if now is None else float(now)
        with self._lock:
            self.samples.append((now, int(reviews), int(reviews_max), int(fixes), int(fixes_max)))
            self._trim(now)

    def note_evals(self, *, evaluated: int, skipped: int, acted: int, now: float | None = None) -> None:
        now = self.clock() if now is None else float(now)
        with self._lock:
            self.evals.append((now, int(evaluated), int(skipped), int(acted)))
            self._trim(now)

    def note_idle(self, nexts: list[Any], *, free_reviews: int, free_fixes: int) -> None:
        with self._lock:
            self.idle = {
                "review": idle_reasons(nexts, free_reviews),
                "fix": idle_reasons(nexts, free_fixes, fix=True),
            }

    def snapshot(self, now: float | None = None) -> dict[str, Any]:
        now = self.clock() if now is None else float(now)
        with self._lock:
            self._trim(now)
            samples, evals, idle = list(self.samples), list(self.evals), dict(self.idle)

        def avg(i: int) -> float:
            return round(sum(s[i] for s in samples) / len(samples), 2) if samples else 0.0

        last = samples[-1] if samples else (now, 0, 0, 0, 0)
        return {
            "window_sec": int(self.window),
            "samples": len(samples),
            "reviews": {"avg": avg(1), "max": last[2], "now": last[1]},
            "fixes": {"avg": avg(3), "max": last[4], "now": last[3]},
            "evals": {
                "evaluated": sum(e[1] for e in evals),
                "skipped": sum(e[2] for e in evals),
                "acted": sum(e[3] for e in evals),
            },
            "idle": {k: _tally(v) for k, v in idle.items()},
        }

    def line(self, now: float | None = None) -> str:
        snap = self.snapshot(now)
        mins = int(snap["window_sec"] // 60)
        ev = snap["evals"]

        def idle(kind: str) -> str:
            return ",".join(f"{k}:{n}" for k, n in snap["idle"].get(kind, {}).items()) or "-"

        return (
            f"util_{mins}m reviews={snap['reviews']['avg']:.1f}/{snap['reviews']['max']} "
            f"fixes={snap['fixes']['avg']:.1f}/{snap['fixes']['max']} "
            f"evals evaluated={ev['evaluated']} skipped={ev['skipped']} acted={ev['acted']} "
            f"idle_review=[{idle('review')}] idle_fix=[{idle('fix')}]"
        )


def _tally(reasons: list[str]) -> dict[str, int]:
    out: dict[str, int] = {}
    for reason in reasons:
        out[reason] = out.get(reason, 0) + 1
    return out
