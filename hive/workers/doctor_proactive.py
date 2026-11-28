"""Proactive work for idle doctor slots (operator 2026-11-03: "[The doctor] sits idle a lot").

Measured live (60 min to 03:30Z): review slots 0 of 3 busy 19% of the time
and 1 of 3 58%, fixes 1-3 of 4, while rows waited on external steps (the
merge pass, authors, builders). When slots are idle and rows wait, the doctor
picks BOUNDED useful work, in this priority order:

(a) ``retry_blocked_verify`` -- a row with a verified strong approve
    (``merge_ready``) whose merge-pass decision is ``blocked`` for an
    INFRASTRUCTURE reason (the base suite could not run, a tool is missing, a
    collection error, a full disk, a timeout): the doctor's own merged-tree
    verification is requested for the tip when it has none, and asked again
    only when the pass's blocked reason CHANGED since the doctor last acted
    (the merge-pass side is another agent's: only its last decision is read).
(b) ``pre_verify`` -- an approved row whose merged-tree gates have not run:
    the base-vs-merged verification (the hive-verifier job the doctor already
    requests for a strong approve) is asked for now, so the merge is instant.
(c) ``review_bonus`` -- fresh rows the closure could not start a first strong
    review for because of its per-sweep start cap: the next closure pass may
    start up to ``MAX_REVIEW_BONUS`` more while review slots are idle and the
    daily review budget is not spent.
(d) ``refresh_bonus`` -- stale bases: the autonomy pass's per-sweep write
    budget (one rebase continuation per stale head, the existing brief and
    per-row cap) may take up to ``MAX_REFRESH_BONUS`` more while fix slots
    are idle and the last pass ran out of budget.

Every action is capped per sweep, logged as a ``doctor.proactive`` event,
held by ``HIVE_DOCTOR_AUTHOR_GAP`` (the master switch of the doctor's own
dispatches) AND ``HIVE_DOCTOR_PROACTIVE`` (default on), previewed only under
``HIVE_DOCTOR_PROACTIVE_DRY_RUN=1``, and never taken for a lane-B (RiskyEats)
row or a row that needs hardware (kernel/image repos, host-pinned rows).
Verify jobs run on the deterministic verifier (no model spend) and keep the
existing per-hour brake; the review bonus asks the review spend guard first.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import time
from collections.abc import Callable
from typing import Any

from hive import review_verdict
from hive.workers import doctor_author_gap as gap
from hive.workers import doctor_remediation as dr

log = logging.getLogger("hive.doctor.proactive")


def _switch(name: str, default: str) -> bool:
    return os.environ.get(name, default).strip().lower() not in ("0", "false", "no", "off", "")


def _env_int(name: str, default: int) -> int:
    try:
        value = int(float(os.environ.get(name, "") or default))
    except ValueError:
        return default
    return value if value >= 0 else default


ENABLED = _switch("HIVE_DOCTOR_PROACTIVE", "1")
DRY_RUN = _switch("HIVE_DOCTOR_PROACTIVE_DRY_RUN", "0")
MAX_VERIFY_PER_SWEEP = _env_int("HIVE_DOCTOR_PROACTIVE_MAX_VERIFY", 2)
MAX_REVIEW_BONUS = _env_int("HIVE_DOCTOR_PROACTIVE_MAX_REVIEW_BONUS", 2)
MAX_REFRESH_BONUS = _env_int("HIVE_DOCTOR_PROACTIVE_MAX_REFRESH_BONUS", 1)
#: A blocked reason may be re-asked at most this many times per (row, tip).
MAX_BLOCKED_RETRIES = _env_int("HIVE_DOCTOR_PROACTIVE_MAX_BLOCKED_RETRIES", 2)
#: Repos never touched proactively (lane B is excluded on its own as well).
EXCLUDE_REPOS = re.compile(os.environ.get("HIVE_DOCTOR_PROACTIVE_EXCLUDE_REPOS", r"riskyeats") or r"riskyeats", re.I)
#: Repos and kinds whose rows need hardware to verify.
HARDWARE_RE = re.compile(
    os.environ.get("HIVE_DOCTOR_PROACTIVE_HARDWARE_RE", r"kernel|image|yocto|bsp|meta-cix|firmware|bootloader")
    or r"kernel|image",
    re.I,
)

RETRY_BLOCKED = "retry_blocked_verify"
PRE_VERIFY = "pre_verify"
REVIEW_BONUS = "review_bonus"
REFRESH_BONUS = "refresh_bonus"
KINDS = (RETRY_BLOCKED, PRE_VERIFY, REVIEW_BONUS, REFRESH_BONUS)
RECORD_PREFIX = f"{dr._KEY_MARK}:proactive"


def enabled() -> bool:
    return bool(ENABLED and gap.ENABLED and dr.REMEDIATE_ENABLED)


def _result(row: dict[str, Any]) -> dict[str, Any]:
    return dr.result_dict(row)


def ineligible(row: dict[str, Any]) -> str:
    """Why the row is never proactive work ('' when it may be)."""
    from hive.workers import doctor_closure as dc

    if not isinstance(row, dict) or not row.get("id"):
        return "no row"
    if dc.is_lane_b(row):
        return "lane B"
    repo = str(row.get("repo") or row.get("project") or "")
    if EXCLUDE_REPOS.search(repo):
        return f"repo {repo} excluded"
    kind = str(row.get("kind") or "")
    if HARDWARE_RE.search(repo) or HARDWARE_RE.search(kind):
        return f"{repo or kind} needs hardware"
    if row.get("eligible_hosts") or row.get("pin_reason"):
        return "host-pinned (hardware)"
    if dc.is_report(row) or str(row.get("status") or "") != "needs-review":
        return "not a needs-review work row"
    return ""


def pass_fingerprint(decision: Any) -> str:
    """The merge pass's blocker CLASS for its head (never the wording, never the timestamp).

    Orchestrator 2026-11-03: re-ask only when the blocker class changed, so a
    reworded reason in the same class never loops."""
    from hive.workers import doctor_closure as dc

    if not isinstance(decision, dict):
        return ""
    body = {
        "class": dc.merge_pass_blocker_class(decision),
        "sha": decision.get("sha"),
        "target": decision.get("target"),
    }
    return hashlib.sha256(json.dumps(body, sort_keys=True, default=str).encode()).hexdigest()[:16]


def infra_blocked(decision: Any) -> str:
    """The merge pass's blocked reason when its class is ``environment`` ('' otherwise).

    ``configuration`` (a table or allowlist the operator owns), conflicts,
    build and test failures are not the machine: never retried here."""
    from hive.workers import doctor_closure as dc

    if dc.merge_pass_blocker_class(decision) != "environment":
        return ""
    esc = decision.get("escalation") if isinstance(decision.get("escalation"), dict) else {}
    for reason in [*(decision.get("reasons") or []), esc.get("blocker")]:
        if reason:
            return str(reason)[:200]
    return "build host environment"


def record_key(job_id: str, tip: str) -> str:
    return f"{RECORD_PREFIX}:verify:{job_id}:{str(tip or '')[:12]}"


def verify_candidates(rows: list[dict[str, Any]], *, state: Any) -> list[dict[str, Any]]:
    """The verify work in priority order: (a) infra-blocked approved rows, then (b) approved rows with no gates."""
    from hive.workers import doctor_closure as dc

    out: list[dict[str, Any]] = []
    for row in rows or []:
        if ineligible(row):
            continue
        res = _result(row)
        ready = res.get(dc.MERGE_READY_KEY)
        if not isinstance(ready, dict) or not ready.get("head"):
            continue  # no verified strong approve on the delivered head
        tip = str(ready["head"])
        if not review_verdict.same_sha(tip, dr.delivered_head(row)):
            continue
        try:
            dr.verify_spec(row, tip)
        except ValueError:
            continue  # no branch/base to verify (a followup row with no head_branch)
        repo, base = dr._row_gate_ids(row)
        if dr.gate_record(state, repo=repo, base=base, tip=tip) is not None:
            continue  # the doctor's gates for this tip are recorded: nothing to verify
        marker = state.value(dr.verify_marker_key(str(row["id"]), tip), None)
        decision = res.get("merge_pass")
        blocked = infra_blocked(decision)
        mine = state.value(record_key(str(row["id"]), tip), None)
        mine = mine if isinstance(mine, dict) else {}
        if blocked:
            fp = pass_fingerprint(decision)
            if mine.get("seen") == "environment":
                continue  # the blocker class has not changed since the doctor last saw or asked
            if int(mine.get("n") or 0) >= MAX_BLOCKED_RETRIES:
                continue
            if isinstance(marker, dict) and not marker.get("unreadable") and not mine:
                continue  # a verify of this tip is already pending (not one the doctor asked here)
            out.append({"kind": RETRY_BLOCKED, "row": row, "tip": tip, "why": blocked, "pass": fp, "n": mine.get("n")})
        elif str(ready.get("gates") or "") == "not_run" and not isinstance(marker, dict):
            out.append({"kind": PRE_VERIFY, "row": row, "tip": tip, "why": "approved, merged-tree gates not run"})
    # (a) before (b); oldest row first within a kind
    out.sort(key=lambda c: (KINDS.index(c["kind"]), dc.row_started_at(c["row"]) or 0, str(c["row"]["id"])))
    return out


class Proactive:
    """One sweep's proactive pass. Callables are the doctor's (bus, verify submit, events)."""

    def __init__(
        self,
        *,
        state: Any,
        request_verify: Callable[[dict], tuple[int, Any]] | None = None,
        publish: Callable[[str, dict], None] | None = None,
        now: float | None = None,
        dry_run: bool | None = None,
    ):
        self.state = state
        self.request_verify = request_verify
        self.publish = publish
        self.now = time.time() if now is None else float(now)
        self.dry_run = DRY_RUN if dry_run is None else bool(dry_run)
        self.summary: dict[str, Any] = {"enabled": enabled(), "dry_run": self.dry_run, "acted": {}, "skipped": {}}

    def _event(self, kind: str, row: dict | None, status: str, detail: str) -> None:
        payload = {
            "event": "doctor.proactive",
            "kind": kind,
            "job_id": str((row or {}).get("id") or ""),
            "status": status,
            "detail": detail[:300],
            "dry_run": self.dry_run,
        }
        log.info(json.dumps(payload, sort_keys=True))
        if status in ("applied", "would_apply"):
            self.summary["acted"][kind] = self.summary["acted"].get(kind, 0) + 1
        else:
            self.summary["skipped"][status] = self.summary["skipped"].get(status, 0) + 1
        if self.publish is not None and status in ("applied", "would_apply"):
            try:
                self.publish("doctor.proactive", payload)
            except Exception as exc:  # noqa: BLE001 -- an event never fails the pass
                log.warning("proactive: publish failed: %s", exc)

    # (c) and (d): bonuses the NEXT closure / autonomy pass may spend
    def review_bonus(self, *, free_slots: int, capped_last_sweep: int, spend_ok: bool) -> int:
        if not enabled() or free_slots <= 0 or capped_last_sweep <= 0:
            return 0
        if not spend_ok:
            self._event(REVIEW_BONUS, None, "spend_guard", "daily review budget spent")
            return 0
        bonus = min(MAX_REVIEW_BONUS, free_slots, capped_last_sweep)
        self._event(REVIEW_BONUS, None, "would_apply" if self.dry_run else "applied", f"+{bonus} review start(s)")
        return 0 if self.dry_run else bonus

    def refresh_bonus(self, *, free_slots: int, refused_last_sweep: int) -> int:
        if not enabled() or free_slots <= 0 or refused_last_sweep <= 0:
            return 0
        bonus = min(MAX_REFRESH_BONUS, free_slots, refused_last_sweep)
        self._event(REFRESH_BONUS, None, "would_apply" if self.dry_run else "applied", f"+{bonus} continuation(s)")
        return 0 if self.dry_run else bonus

    # (a) and (b): verify work now
    def verify(self, rows: list[dict[str, Any]], *, idle: bool) -> dict[str, Any]:
        if not enabled():
            self.summary["refused"] = "HIVE_DOCTOR_PROACTIVE=0 or a master switch is off"
            return self.summary
        if not idle:
            self.summary["refused"] = "no idle slot"
            return self.summary
        if not dr.state_durable(self.state):
            self.summary["refused"] = dr.DURABLE_STATE_UNAVAILABLE
            return self.summary
        used = 0
        candidates = verify_candidates(rows, state=self.state)
        retried = {(c["row"]["id"], c["tip"]) for c in candidates if c["kind"] == RETRY_BLOCKED}
        for cand in candidates:
            row, tip, kind = cand["row"], cand["tip"], cand["kind"]
            if used >= MAX_VERIFY_PER_SWEEP:
                self._event(kind, row, "capped", f"per-sweep cap {MAX_VERIFY_PER_SWEEP}")
                continue
            if self.request_verify is None:
                self._event(kind, row, "no_submitter", cand["why"])
                continue
            marker = self.state.value(dr.verify_marker_key(str(row["id"]), tip), None)
            if kind == RETRY_BLOCKED and isinstance(marker, dict) and not self.dry_run:
                # The blocker CLASS changed since the doctor last asked (the
                # candidate rule): the earlier request's cap is cleared ONCE for
                # it -- a fresh idempotency key, its own retry budget; bounded
                # by ``MAX_BLOCKED_RETRIES`` per (row, tip), never a loop.
                n = int(cand.get("n") or 0) + 1
                self.state.set_value(
                    dr.verify_marker_key(str(row["id"]), tip),
                    {
                        "unreadable": True,
                        "attempt": 1,
                        "status": "proactive_reset",
                        "key_suffix": f"pa{n}",
                        "at": self.now,
                    },
                    ttl=dr.MARK_TTL_SEC,
                )
            outcome, _spec = dr._request_verify(
                row,
                tip,
                state=self.state,
                request_verify=self.request_verify,
                now=self.now,
                dry_run=self.dry_run,
                allow=True,
            )
            status = outcome.status
            if status in (dr.VERIFY_REQUESTED, dr.DRY_WOULD_APPLY):
                used += 1
                if kind == RETRY_BLOCKED and not self.dry_run:
                    self.state.set_value(
                        record_key(str(row["id"]), tip),
                        {"pass": cand["pass"], "seen": "environment", "n": int(cand.get("n") or 0) + 1, "at": self.now},
                        ttl=dr.MARK_TTL_SEC,
                    )
                self._event(kind, row, "would_apply" if self.dry_run else "applied", f"{cand['why']}: {outcome.detail}")
            else:
                self._event(kind, row, str(status), str(outcome.detail or outcome.reason or ""))
        if not self.dry_run:
            self._note_seen(rows, skip=retried)
        return self.summary

    def _note_seen(self, rows: list[dict[str, Any]], *, skip: set) -> None:
        """Remember the merge pass's blocker class per (row, tip): a retry needs a CHANGE into ``environment``."""
        from hive.workers import doctor_closure as dc

        for row in rows or []:
            if ineligible(row):
                continue
            ready = _result(row).get(dc.MERGE_READY_KEY)
            if not isinstance(ready, dict) or not ready.get("head"):
                continue
            tip = str(ready["head"])
            if (row["id"], tip) in skip:
                continue  # the retry just recorded its own class
            key = record_key(str(row["id"]), tip)
            mine = self.state.value(key, None)
            mine = dict(mine) if isinstance(mine, dict) else {}
            seen = dc.merge_pass_blocker_class(_result(row).get("merge_pass")) or "none"
            if mine.get("seen") != seen:
                self.state.set_value(key, {**mine, "seen": seen, "at": self.now}, ttl=dr.MARK_TTL_SEC)


class CountingBudget:
    """An autonomy budget that remembers how many writes it refused (the refresh bonus signal)."""

    def __init__(self, cap: int):
        self.left = int(cap)
        self.refused = 0

    def take(self) -> bool:
        if self.left <= 0:
            self.refused += 1
            return False
        self.left -= 1
        return True
