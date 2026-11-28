"""The doctor's live ACTIVITY record: what it is doing right now (operator 2026-11-02).

The record (schema in docs/DOCTOR_STATUS.md) rides the doctor's own agent
heartbeat as ``metadata.doctor_activity``, so the dashboard shows it in the
Worker Pool beside the other workers and ``GET /v1/hive/status`` serves it to
scripts. There is no new storage and no new write route.

How it hooks in (kept out of doctor.py on purpose -- other branches edit the
doctor loop): ``doctor.main()`` calls :func:`install` once. ``install`` wraps
the doctor's sweep functions (and the author-gap runner's actions) in place
with :meth:`Recorder.frame`, starts the publisher thread, and changes nothing
else: a wrapped function gets the same arguments, returns the same value and
raises the same exception; the recorder's own failures are counted
(``health.hook_errors``) and swallowed.

Phase boundaries are recorded only from the doctor's main thread (the thread
that called :func:`install`); review threads appear through the sampler
(``reviews``) instead, so a background call can never corrupt the phase stack.

Staleness: ``tick`` moves on every loop pass and every phase boundary. The
publisher stops sending once ``tick`` is older than ``stale_after_sec`` (two
sweep periods), so a hung loop is not kept "online" by this thread; the bus
then serves the record as STALE and, once the heartbeat lapses, OFFLINE.
"""

from __future__ import annotations

import functools
import json
import logging
import os
import re
import threading
import time
from collections import deque
from collections.abc import Callable
from contextlib import contextmanager
from typing import Any

from hive.core import live_status

log = logging.getLogger("hive.doctor.status")

KEY = live_status.DOCTOR_KEY
RING = 10
#: Publish at least this often while busy, and at most this often on change.
BUSY_PUBLISH_SEC = float(os.environ.get("HIVE_DOCTOR_STATUS_BUSY_SEC", "5") or 5)
MIN_PUBLISH_GAP_SEC = 2.0
#: While idle, republish at least this often (the tick moves with the loop).
IDLE_PUBLISH_SEC = 30.0
#: The sampler (reviewer, breakers, switches) runs at most this often.
SAMPLE_SEC = 5.0
#: Stale window bounds: 2 x the observed sweep period, clamped.
STALE_MIN_SEC = 120.0
STALE_MAX_SEC = 7200.0
ENABLED = os.environ.get("HIVE_DOCTOR_STATUS", "1").strip().lower() not in ("0", "false", "no", "off")

#: Phases that are the doctor acting on one row: always kept in last_actions.
ROW_PHASES = ("triaging", "adopting", "dispatching_fix", "settling", "superseding")
#: The sweep whose start-to-start interval is the sweep period.
MAIN_SWEEP = "sweep:remediation"


def _short(value: Any, limit: int) -> str:
    return live_status.clean_text(value, limit)


def row_ref(row: Any) -> dict[str, Any] | None:
    """A job row as the record names it: id, kind, repo, branch. Never its prompt text."""
    if not isinstance(row, dict):
        return None
    ref = {
        "job": _short(row.get("id") or "", 64),
        "kind": _short(row.get("kind") or "", 80),
        "repo": _short(row.get("repo") or row.get("project") or "", 80),
        "branch": _short(row.get("head_branch") or "", 120),
    }
    return ref if ref["job"] else None


def summarize(result: Any) -> str:
    """A few words for last_actions: int counters of a summary dict (0 included), or a type."""
    if isinstance(result, dict):
        parts = []
        for key, value in result.items():
            if isinstance(value, bool) or not isinstance(value, int):
                continue
            parts.append(f"{key}={value}")
            if len(parts) >= 4:
                break
        # "errors" is a list of messages, not an int counter: report its length
        # unless the 4-word budget is already full.
        if len(parts) < 4 and isinstance(result.get("errors"), list) and result["errors"]:
            parts.append(f"errors={len(result['errors'])}")
        return " ".join(parts) or "ok"
    if isinstance(result, list):
        return f"{len(result)} items"
    if result is None:
        return "ok"
    return _short(type(result).__name__, 24)


def _did_something(result: Any) -> bool:
    """A sweep acted if it reports any nonzero counter (or is not a summary dict).

    The word rendered by :func:`summarize` is no longer the signal: zero-valued
    counters are displayed now, so ``{"seen": 0, "patched": 0}`` reads as
    ``"seen=0 patched=0"`` — visible, but still a no-op.
    """
    if isinstance(result, dict):
        return any(isinstance(v, int) and not isinstance(v, bool) and v for v in result.values())
    return summarize(result) not in ("ok", "0 items")


class Recorder:
    """Thread-safe live record of the doctor's phase, recent actions and counters."""

    def __init__(self, clock: Callable[[], float] | None = None):
        self.clock = clock or time.time
        self._lock = threading.RLock()
        self._owner: int | None = None
        self._stack: list[dict[str, Any]] = []
        self._actions: deque[dict[str, Any]] = deque(maxlen=RING)
        self._errors: deque[float] = deque(maxlen=500)
        self.hook_errors = 0
        #: The LAST swallowed hook failure: ``{"at": <clock>, "error": "Type: msg"}``.
        #: A bare count ("hook_errors: 2" on the live status) says something broke
        #: but not what, which is unactionable a day later.
        self.hook_last: dict[str, Any] | None = None
        self.tick = self.clock()
        self.idle_since = self.tick
        self.sections: dict[str, Any] = {}
        self.derived: dict[str, Any] | None = None
        self.last_sweep: dict[str, Any] = {}
        self._main_starts: deque[float] = deque(maxlen=4)
        self.period_sec: float | None = None
        #: The ``doctor --status`` view (HCP-02): hook -> {"n": runs, "at": last start},
        #: hooks a kill switch skipped (count), and how many hooks install wrapped.
        self.hook_runs: dict[str, dict[str, Any]] = {}
        self.hook_skips: dict[str, int] = {}
        self.hooks_installed: list[str] = []

    # -- ownership -------------------------------------------------------
    def bind_owner(self, ident: int | None = None) -> None:
        with self._lock:
            self._owner = threading.get_ident() if ident is None else ident

    def _mine(self) -> bool:
        return self._owner is None or threading.get_ident() == self._owner

    def _hook_failed(self, exc: BaseException) -> None:
        self.hook_errors += 1
        try:
            at = self.clock()
        except Exception:  # noqa: BLE001 -- a clock that raises cannot block the record
            at = None
        self.hook_last = {"at": at, "error": f"{type(exc).__name__}: {exc}"[:300]}
        if self.hook_errors <= 3 or self.hook_errors % 100 == 0:
            log.warning("doctor status hook failed (%d so far, doctor continues): %s", self.hook_errors, exc)

    # -- the hook report (doctor --status) ---------------------------------
    def note_run(self, hook: str) -> None:
        """Count one run of ``hook`` (any thread; a raising hook still ran)."""
        try:
            at = self.clock()
            with self._lock:
                entry = self.hook_runs.setdefault(str(hook), {"n": 0, "at": None})
                entry["n"] += 1
                entry["at"] = at
        except Exception as exc:  # noqa: BLE001 -- the recorder never fails the doctor
            self._hook_failed(exc)

    def note_skipped(self, hook: str) -> None:
        """Count one pass a kill switch skipped ``hook``."""
        try:
            with self._lock:
                self.hook_skips[str(hook)] = self.hook_skips.get(str(hook), 0) + 1
        except Exception as exc:  # noqa: BLE001
            self._hook_failed(exc)

    def note_hooks(self, names: list[str]) -> None:
        with self._lock:
            self.hooks_installed = [str(n) for n in names]

    # -- writing ---------------------------------------------------------
    def touch(self) -> None:
        try:
            with self._lock:
                self.tick = self.clock()
        except Exception as exc:  # noqa: BLE001 -- the recorder never fails the doctor
            self._hook_failed(exc)

    def push(self, phase: str, *, current: Any = None, detail: str = "", step: Any = None) -> int | None:
        """Enter a phase; returns the frame depth to :meth:`pop` (None when not recorded)."""
        try:
            if not self._mine():
                return None
            with self._lock:
                now = self.clock()
                self.tick = now
                if phase == MAIN_SWEEP:
                    self._main_starts.append(now)
                    if len(self._main_starts) >= 2:
                        gaps = [b - a for a, b in zip(self._main_starts, list(self._main_starts)[1:], strict=False)]
                        self.period_sec = max(gaps)
                self._stack.append(
                    {
                        "phase": _short(phase, 48),
                        "current": current if isinstance(current, dict) else None,
                        "detail": _short(detail, 160),
                        "step": step,
                        "since": now,
                    }
                )
                return len(self._stack)
        except Exception as exc:  # noqa: BLE001
            self._hook_failed(exc)
            return None

    def pop(self, depth: int | None, *, result: Any = None, error: BaseException | None = None) -> None:
        """Leave the phase entered at ``depth``: note the action, fall back to the outer phase."""
        if depth is None:
            return
        try:
            with self._lock:
                now = self.clock()
                self.tick = now
                if len(self._stack) < depth:
                    return
                frame = self._stack[depth - 1]
                del self._stack[depth - 1 :]
                if not self._stack:
                    self.idle_since = now
                took = round(now - float(frame["since"]), 1)
                phase = frame["phase"]
                if phase.startswith("sweep:") and depth == 1:
                    self.last_sweep = {"name": phase, "took_sec": took, "at": now}
                if error is not None:
                    self._errors.append(now)
                    outcome = "error: " + _short(type(error).__name__, 40)
                else:
                    outcome = summarize(result)
                    if isinstance(result, dict) and isinstance(result.get("errors"), int) and result["errors"]:
                        self._errors.append(now)
                if error is not None or phase in ROW_PHASES or _did_something(result):
                    self._actions.append(
                        {
                            "at": now,
                            "action": phase,
                            "result": _short(outcome, 120),
                            "job": (frame.get("current") or {}).get("job") or None,
                            "took_sec": took,
                        }
                    )
        except Exception as exc:  # noqa: BLE001
            self._hook_failed(exc)

    @contextmanager
    def frame(self, phase: str, *, current: Any = None, detail: str = "", step: Any = None):
        """``with ACTIVITY.frame("sweep:closure"): ...`` -- the body's exceptions pass through unchanged."""
        depth = self.push(phase, current=current, detail=detail, step=step)
        box: dict[str, Any] = {}
        try:
            yield box
        except BaseException as exc:
            self.pop(depth, error=exc)
            raise
        else:
            self.pop(depth, result=box.get("result"))

    def progress(self, *, current: Any = None, detail: str | None = None, step: Any = None) -> None:
        """Update the innermost phase in place (the row being worked, step n/m)."""
        try:
            if not self._mine():
                return
            with self._lock:
                self.tick = self.clock()
                if not self._stack:
                    return
                top = self._stack[-1]
                if current is not None:
                    top["current"] = current if isinstance(current, dict) else None
                if detail is not None:
                    top["detail"] = _short(detail, 160)
                if step is not None:
                    top["step"] = step
        except Exception as exc:  # noqa: BLE001
            self._hook_failed(exc)

    def set_section(self, name: str, data: Any) -> None:
        try:
            with self._lock:
                self.sections[name] = data
        except Exception as exc:  # noqa: BLE001
            self._hook_failed(exc)

    def merge_section(self, name: str, data: dict) -> None:
        try:
            with self._lock:
                cur = self.sections.get(name)
                self.sections[name] = {**(cur if isinstance(cur, dict) else {}), **data}
        except Exception as exc:  # noqa: BLE001
            self._hook_failed(exc)

    def set_derived(self, derived: dict[str, Any] | None) -> None:
        """What the doctor is doing when the main loop is between phases (reviews, probes, waits)."""
        with self._lock:
            self.derived = derived

    # -- reading ---------------------------------------------------------
    def stale_after(self) -> float:
        period = self.period_sec or 0.0
        return float(min(STALE_MAX_SEC, max(STALE_MIN_SEC, 2.0 * period)))

    def errors_last_hour(self, now: float | None = None) -> int:
        now = self.clock() if now is None else now
        with self._lock:
            return sum(1 for t in self._errors if now - t <= 3600.0)

    def phase_now(self) -> str:
        with self._lock:
            if self._stack:
                return self._stack[-1]["phase"]
            return str((self.derived or {}).get("phase") or "idle")

    def snapshot(self, now: float | None = None) -> dict[str, Any]:
        """The record as published: sanitized, bounded (<8 KB)."""
        now = self.clock() if now is None else float(now)
        with self._lock:
            if self._stack:
                top = self._stack[-1]
                phase, current, detail, step, since = (
                    top["phase"],
                    top.get("current"),
                    top.get("detail") or "",
                    top.get("step"),
                    top["since"],
                )
                if len(self._stack) > 1:
                    outer = " > ".join(f["phase"] for f in self._stack[:-1])
                    detail = f"{detail} (in {outer})" if detail else f"in {outer}"
            elif self.derived:
                phase = str(self.derived.get("phase") or "idle")
                current = self.derived.get("current")
                detail = str(self.derived.get("detail") or "")
                step = self.derived.get("step")
                since = float(self.derived.get("since") or self.idle_since)
            else:
                phase, current, detail, step, since = "idle", None, "", None, self.idle_since
            health = {
                "last_sweep": self.last_sweep.get("name"),
                "last_sweep_sec": self.last_sweep.get("took_sec"),
                "last_sweep_at": self.last_sweep.get("at"),
                "sweep_period_sec": None if self.period_sec is None else round(self.period_sec, 1),
                "errors_1h": self.errors_last_hour(now),
                "hook_errors": self.hook_errors,
                "hook_last_error": (self.hook_last or {}).get("error"),
                "hook_last_at": (self.hook_last or {}).get("at"),
                **(self.sections.get("health") or {}),
            }
            record = {
                "v": live_status.SCHEMA_VERSION,
                "phase": phase,
                "current": current,
                "detail": detail,
                "step": step,
                "since": since,
                "tick": self.tick,
                "published_at": now,
                "stale_after_sec": self.stale_after(),
                "queue": self.sections.get("queue") or {},
                "reviews": self.sections.get("reviews") or [],
                "last_actions": list(reversed(self._actions)),
                "routes": self.sections.get("routes") or {},
                "switches": self.sections.get("switches") or {},
                "slo": self.sections.get("slo") or {},
                "supervisor": self.sections.get("supervisor") or {},
                # Why slots idle (2026-11-03): doctor_idle.Utilization.snapshot().
                "utilization": self.sections.get("utilization") or {},
                "hooks": self.sections.get("hooks") or {},
                "health": health,
            }
        return live_status.clean_record(record) or {}


ACTIVITY = Recorder()


# ── sampling the doctor's own state (reviews, breakers, spend, switches) ───


def _on(value: Any) -> str:
    return "on" if value else "off"


def sample_hooks(rec: Recorder = ACTIVITY, env: Any = None) -> None:
    """The ``hooks`` section: the ``doctor --status`` report (HCP-02, 2026-11-07).

    ``ran`` (hook -> runs and last start), ``never_ran`` (installed hooks with no
    run yet), ``skipped`` (passes a kill switch skipped), ``disabled`` (hook ->
    the HIVE_DOCTOR_SWEEP_* variable that switched it off), ``scenarios_off``
    (triage scenarios handed to a loop) and ``scenarios_ignored`` (listed ids
    that are doctor-only or unknown, so still acted on). Never raises."""
    try:
        from hive.workers import doctor_retire as rt

        with rec._lock:
            ran = {name: dict(entry) for name, entry in sorted(rec.hook_runs.items())}
            skipped = dict(sorted(rec.hook_skips.items()))
            installed = list(rec.hooks_installed)
        rec.set_section(
            "hooks",
            {
                "installed": len(installed),
                "ran": ran,
                "never_ran": [name for name in installed if name not in ran],
                "skipped": skipped,
                "disabled": rt.disabled_hooks(env),
                "scenarios_off": rt.disabled_scenarios(env),
                "scenarios_ignored": rt.ignored_scenarios(env),
            },
        )
    except Exception as exc:  # noqa: BLE001 -- the report never fails the doctor
        rec._hook_failed(exc)


def sample(mod: Any, rec: Recorder = ACTIVITY) -> None:
    """Fill the queue/routes/switches/reviews sections and the between-phases phase.

    Reads module globals only (no network): the doctor-owned reviewer, the
    durable state's breaker records and the author-gap valve."""
    sample_hooks(rec)
    now = rec.clock()
    from hive.workers import doctor_author_gap as gap
    from hive.workers import doctor_remediation as dr
    from hive.workers import doctor_review as review

    reviewer = getattr(mod, "_DOCTOR_REVIEWER", None)
    state = getattr(mod, "STATE", None)
    reviews: list[dict[str, Any]] = []
    queued = in_flight = 0
    probing = 0
    spend: dict[str, Any] = {}
    route_status: dict[str, str] = {}
    if reviewer is not None:
        with reviewer._lock:
            queued = len(reviewer.queue)
            probing = sum(1 for f in reviewer.probing.values() if not f.done())
            for tid, ticket in list(reviewer.tickets.items()):
                fut = ticket.future
                if fut is None or fut.done() or tid in reviewer.done:
                    continue
                ref = row_ref(ticket.row) or {"job": _short(ticket.row_id, 64)}
                route = (ticket.routes[0] or {}).get("id") if ticket.routes else ""
                reviews.append({**ref, "route": _short(route or "", 40), "since": ticket.started_at})
        in_flight = reviewer.in_flight()
        try:
            spend = {
                "spend_today": round(float(reviewer.spent_today(now)), 2),
                "spend_cap": round(float(reviewer.daily_budget()), 2),
            }
        except Exception as exc:  # noqa: BLE001 -- a spend read never fails the sample
            rec._hook_failed(exc)
        try:
            route_status = reviewer.extra_routes()[1]
        except Exception as exc:  # noqa: BLE001
            rec._hook_failed(exc)
    else:
        try:
            route_status = review.extra_routes()[1]
        except Exception as exc:  # noqa: BLE001
            rec._hook_failed(exc)
    breakers = []
    if state is not None and hasattr(state, "keys"):
        for key in state.keys("breaker:")[:40]:
            raw = state.value(key)
            if not isinstance(raw, dict) or not raw.get("open"):
                continue
            until = raw.get("until")
            half = isinstance(until, (int, float)) and until <= now
            breakers.append(
                {
                    "route": _short(key.split(":", 1)[1], 40),
                    "state": "half-open" if half else "open",
                    "kind": _short(raw.get("kind") or "", 24),
                    "until": until if isinstance(until, (int, float)) else None,
                }
            )
    fixes_open = 0
    if state is not None and hasattr(state, "value"):
        raw = state.value(gap.OPEN_KEY, None)
        if isinstance(raw, dict):
            fixes_open = sum(
                1 for e in raw.values() if isinstance(e, dict) and now - float(e.get("at") or 0) < gap.OPEN_TTL_SEC
            )
    codex_review = (review.load_profiles().get("codex") or {}).get("enable_env") or "HIVE_DOCTOR_CODEX_REVIEW"
    switches = {
        "remediate": "off" if not dr.REMEDIATE_ENABLED else ("dry-run" if dr.DRY_RUN else "live"),
        "triage_actions": "dry-run" if getattr(mod, "DRY_RUN", False) else "live",
        "author_gap": "off" if not gap.ENABLED else ("dry-run" if gap.DRY_RUN else "live"),
        "author_gap_codex": _on(gap.CODEX_ENABLED),
        "anthropic": _on(str(route_status.get("anthropic", "")).startswith("enabled")),
        "xai": _on(str(route_status.get("xai-direct", "")).startswith("enabled")),
        "codex_review": _on(os.environ.get(codex_review, "0").strip().lower() in ("1", "true", "yes", "on")),
    }
    rec.merge_section(
        "queue",
        {
            "reviews_in_flight": in_flight,
            "reviews_max": review.max_concurrent(),
            "reviews_queued": queued,
            "fixes_open": fixes_open,
            "fixes_max": gap.MAX_OPEN,
        },
    )
    rec.set_section("reviews", reviews[:6])
    rec.set_section("routes", {"breakers": breakers[:12], **spend})
    rec.set_section("switches", switches)
    # Between phases the main loop is idle, but the doctor may still be working:
    if reviews:
        first = min(reviews, key=lambda r: r.get("since") or now)
        derived = {
            "phase": "reviewing",
            "current": {k: first.get(k) for k in ("job", "kind", "repo", "branch")},
            "detail": f"{len(reviews)} doctor-owned review(s) in flight on {first.get('route') or '?'}",
            "step": None,
            "since": first.get("since"),
        }
    elif probing:
        derived = {"phase": "probing", "detail": f"{probing} route conformance probe(s)", "since": now}
    elif queued:
        derived = {
            "phase": "waiting_on_review_route",
            "detail": f"{queued} review(s) queued, no free route slot"
            + (f" ({len(breakers)} breaker(s) open)" if breakers else ""),
            "since": rec.idle_since,
        }
    elif state is not None and not getattr(state, "loaded_ok", True):
        derived = {"phase": "waiting_on_state", "detail": "durable state not loaded", "since": rec.idle_since}
    else:
        derived = None
    rec.set_derived(derived)


_MP_AGE = re.compile(r"merge_pass_heartbeat=(\d+)s")


def note_closure(summary: Any, rec: Recorder = ACTIVITY) -> None:
    """Backlog, SLO and merge-pass heartbeat age from a closure sweep summary."""
    if not isinstance(summary, dict):
        return
    backlog = summary.get("backlog") if isinstance(summary.get("backlog"), dict) else {}
    slo = summary.get("slo") if isinstance(summary.get("slo"), dict) else {}
    if backlog:
        rec.merge_section(
            "queue",
            {
                "backlog": backlog.get("size"),
                "oldest_age_sec": backlog.get("oldest_age_sec"),
                "oldest_job": backlog.get("oldest_job"),
            },
        )
        breaches = list(slo.get("breaches") or [])
        rec.set_section(
            "slo",
            {
                "state": "alarm" if breaches else "ok",
                "breaches": breaches,
                "backlog": backlog.get("size"),
                "oldest_age_sec": backlog.get("oldest_age_sec"),
                "oldest_job": backlog.get("oldest_job"),
            },
        )
    util = summary.get("utilization")
    if isinstance(util, dict):
        # Why the doctor is idle (2026-11-03): slot use over the window,
        # evaluations skipped vs acted, one reason per idle slot.
        rec.set_section("utilization", util)
    match = _MP_AGE.search(str(summary.get("stats_line") or ""))
    if match:
        age_sec: Any = int(match.group(1))
    else:
        # No readable ``merge_pass_heartbeat=<n>s`` marker: fall back to the
        # sweep's own SLO result, which carries the authoritative value.
        age_sec = slo.get("merge_pass_heartbeat_age_sec") if isinstance(slo, dict) else None
    rec.merge_section("health", {"merge_pass_heartbeat_age_sec": age_sec})


# ── install: wrap the doctor's sweeps in place ────────────────────────────

#: doctor module function -> phase. Each wrapper is transparent (see module doc).
SWEEPS = {
    "run_needs_review_sweep": "sweep:needs_review",
    "sweep_orphan_failures": "sweep:orphan_failure",
    "sweep_unclaimable_queued": "sweep:unclaimable",
    "prefetch_review_mirrors": "sweep:mirror_prefetch",
    "run_remediation_sweep": MAIN_SWEEP,
    "run_continuation_sweep": "sweep:continuation",
    "run_closure_sweep": "sweep:closure",
    "handle_dead_letter_queue": "sweep:dlq",
    "scan_for_failure_clusters": "sweep:failure_scan",
    "run_retention_sweep": "sweep:retention",
}
#: doctor_remediation functions -> phase.
REMEDIATION = {"settle_merged_sweep": "settling", "settle_obsolete_sweep": "settling"}
#: doctor_author_gap.Runner methods -> phase (args: self, row, decision).
RUNNER = {
    "_adopt": "adopting",
    "_dispatch": "dispatching_fix",
    "_supersede": "superseding",
    "_settle_verify": "settling",
}
_WRAPPED = "__doctor_status_wrapped__"


def _wrap(
    fn: Callable,
    phase: str,
    *,
    rec: Recorder,
    row_arg: int | None = None,
    detail: str = "",
    on_result=None,
    hook: str | None = None,
):
    if getattr(fn, _WRAPPED, False):
        return fn
    name = hook or detail or fn.__name__

    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        rec.note_run(name)
        current = None
        if row_arg is not None and len(args) > row_arg:
            try:
                current = row_ref(args[row_arg])
            except Exception as exc:  # noqa: BLE001
                rec._hook_failed(exc)
        with rec.frame(phase, current=current, detail=detail or fn.__name__) as box:
            result = fn(*args, **kwargs)
            box["result"] = result
        if on_result is not None:
            try:
                on_result(result, rec)
            except Exception as exc:  # noqa: BLE001
                rec._hook_failed(exc)
        return result

    setattr(wrapper, _WRAPPED, True)
    return wrapper


def _wrap_pre(fn: Callable, rec: Recorder):
    """``Runner.pre(row)`` runs once per closure row: it names the row being worked."""
    if getattr(fn, _WRAPPED, False):
        return fn
    counter = {"n": 0, "sweep_at": None}

    @functools.wraps(fn)
    def wrapper(self, row, *args, **kwargs):
        rec.note_run("Runner.pre")
        try:
            with rec._lock:
                top = rec._stack[-1] if rec._stack else None
            if top is not None and counter["sweep_at"] != top["since"]:
                counter["sweep_at"], counter["n"] = top["since"], 0
            counter["n"] += 1
            rec.progress(current=row_ref(row) or {}, step=[counter["n"], None])
        except Exception as exc:  # noqa: BLE001
            rec._hook_failed(exc)
        return fn(self, row, *args, **kwargs)

    setattr(wrapper, _WRAPPED, True)
    return wrapper


def _wrap_touch(fn: Callable, rec: Recorder, *, hook: str | None = None):
    if getattr(fn, _WRAPPED, False):
        return fn
    name = hook or fn.__name__

    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        rec.note_run(name)
        rec.touch()
        return fn(*args, **kwargs)

    setattr(wrapper, _WRAPPED, True)
    return wrapper


def instrument(mod: Any, rec: Recorder = ACTIVITY) -> list[str]:
    """Wrap the doctor's sweep functions in place; returns what was wrapped.

    Idempotent (a wrapped function is not wrapped twice). A name that is
    missing is skipped, so a renamed sweep only loses its phase label."""
    from hive.workers import doctor_author_gap as gap
    from hive.workers import doctor_remediation as dr

    done = []
    rec.bind_owner()
    for name, phase in SWEEPS.items():
        fn = getattr(mod, name, None)
        if callable(fn):
            on_result = (lambda r, rc: note_closure(r, rc)) if name == "run_closure_sweep" else None
            setattr(mod, name, _wrap(fn, phase, rec=rec, detail=name, on_result=on_result))
            done.append(name)
    fn = getattr(mod, "process_triage_job", None)
    if callable(fn):
        mod.process_triage_job = _wrap(
            fn, "triaging", rec=rec, row_arg=0, detail="triage job", hook="process_triage_job"
        )
        done.append("process_triage_job")
    fn = getattr(mod, "doctor_loop_body", None)
    if callable(fn):
        mod.doctor_loop_body = _wrap_touch(fn, rec, hook="doctor_loop_body")
        done.append("doctor_loop_body")
    for name, phase in REMEDIATION.items():
        fn = getattr(dr, name, None)
        if callable(fn):
            setattr(dr, name, _wrap(fn, phase, rec=rec, detail=name, hook=f"doctor_remediation.{name}"))
            done.append(f"doctor_remediation.{name}")
    runner = getattr(gap, "Runner", None)
    if runner is not None:
        for name, phase in RUNNER.items():
            fn = getattr(runner, name, None)
            if callable(fn):
                setattr(
                    runner,
                    name,
                    _wrap(fn, phase, rec=rec, row_arg=1, detail=name.lstrip("_"), hook=f"Runner.{name}"),
                )
                done.append(f"Runner.{name}")
        if callable(getattr(runner, "pre", None)):
            runner.pre = _wrap_pre(runner.pre, rec)
            done.append("Runner.pre")
    return done


class Publisher:
    """Sends the record on the doctor's heartbeat: on change, every 5 s while busy, every 30 s idle."""

    def __init__(
        self,
        rec: Recorder,
        post: Callable[[dict], Any],
        *,
        sampler: Callable[[], None] | None = None,
        clock: Callable[[], float] | None = None,
    ):
        self.rec = rec
        self.post = post
        self.sampler = sampler
        self.clock = clock or time.time
        self.last_pub = 0.0
        self.last_sample = 0.0
        self.last_sig = ""
        self.sent = 0
        self.failures = 0

    def step(self, now: float | None = None) -> str:
        """One publisher decision: ``sent`` / ``held`` / ``stale`` / ``failed``."""
        now = self.clock() if now is None else float(now)
        if self.sampler is not None and now - self.last_sample >= SAMPLE_SEC:
            self.last_sample = now
            try:
                self.sampler()
            except Exception as exc:  # noqa: BLE001
                self.rec._hook_failed(exc)
        snap = self.rec.snapshot(now)
        tick = snap.get("tick")
        if not isinstance(tick, (int, float)) or now - tick > float(snap.get("stale_after_sec") or STALE_MIN_SEC):
            # A hung loop must read STALE, then OFFLINE: never keep it alive from here.
            return "stale"
        sig = json.dumps({k: v for k, v in snap.items() if k not in ("tick", "published_at")}, sort_keys=True)
        busy = snap.get("phase") not in ("idle", None)
        gap = now - self.last_pub
        due = (sig != self.last_sig and gap >= MIN_PUBLISH_GAP_SEC) or (busy and gap >= BUSY_PUBLISH_SEC)
        if not due and gap < IDLE_PUBLISH_SEC:
            return "held"
        self.last_pub = now
        self.last_sig = sig
        try:
            self.post({KEY: snap})
        except Exception as exc:  # noqa: BLE001 -- publishing never fails the doctor
            self.failures += 1
            self.rec._hook_failed(exc)
            return "failed"
        self.sent += 1
        return "sent"

    def run_forever(self, stopped: Callable[[], bool]) -> None:
        while not stopped():
            try:
                self.step()
            except Exception as exc:  # noqa: BLE001
                self.rec._hook_failed(exc)
            time.sleep(1.0)


def install(mod: Any, *, start: bool = True, rec: Recorder = ACTIVITY) -> Publisher | None:
    """Instrument the doctor module and start the publisher thread. Never raises.

    Called once from ``doctor.main()`` after registration. ``HIVE_DOCTOR_STATUS=0``
    turns it off (nothing wrapped, nothing published)."""
    if not ENABLED:
        log.info("doctor status: disabled (HIVE_DOCTOR_STATUS=0)")
        return None
    try:
        wrapped = instrument(mod, rec)
        rec.note_hooks(wrapped)

        def post(metadata: dict) -> None:
            urn = getattr(mod, "_urn", None)
            if not urn:
                return
            code, _ = mod._http("POST", "/v1/agents/heartbeat", {"urn": urn, "status": "online", "metadata": metadata})
            if code not in (200, 201, 204):
                raise RuntimeError(f"heartbeat {code}")

        pub = Publisher(rec, post, sampler=lambda: sample(mod, rec))
        if start:
            threading.Thread(
                target=pub.run_forever,
                args=(lambda: not getattr(mod, "_running", True),),
                name="doctor-status",
                daemon=True,
            ).start()
        log.info("doctor status: publishing %s (%d hooks: %s)", KEY, len(wrapped), ", ".join(wrapped))
        return pub
    except Exception as exc:  # noqa: BLE001 -- the doctor runs without its status
        rec._hook_failed(exc)
        log.warning("doctor status: install failed, doctor continues without it: %s", exc)
        return None
