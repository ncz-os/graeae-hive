"""Proactive disk reaping on Hive worker hosts (operator 2026-11-03).

"Reap those disks and the doctor should know how to reap and proactively do
it." STUDIO reached 91% and PROTEUS / ACHILLES had earlier crises because
nothing reaped between the scratch reaper's 3-hour timer ticks and after big
merges. Each worker now reaps on its own above ``HIVE_WORKER_REAP_PCT`` (80)
and reports it on every heartbeat (``disk_pct``, ``reaper_last_run``,
``reaper_freed_bytes``, ``disk_pct_before/after``, ``reap_ineffective``,
``reap_request_honored``, ``reaper_top_kept``). This pass is the doctor's half:

* it reads those fields per host (fresh worker heartbeats only; the system
  watcher's root volume for hosts with no worker, report-only);
* on a MANAGED worker host above ``HIVE_DOCTOR_REAP_PCT`` (85) whose workers
  have not reaped within ``HIVE_DOCTOR_REAP_RECENT_SEC`` it asks for a reap
  through the bus (``POST /v1/admin/hosts/{host}/maintenance {"reap": true}``;
  the workers get it on their next heartbeat and run ``ncz-scratch-reaper
  --apply`` between jobs, never during a build). At most one request per host
  per ``HIVE_DOCTOR_REAP_REQUEST_SEC`` and ``HIVE_DOCTOR_REAP_MAX_PER_SWEEP``
  per sweep; ``HIVE_DOCTOR_REAP_MAX_ATTEMPTS`` (2) per episode (an episode
  ends when the host drops back under the threshold);
* when a worker reports ``reap_ineffective`` (still above its claim gate after
  a reap), or the host is still above ``HIVE_DOCTOR_REAP_HARD_PCT`` (92) after
  the attempts were spent and honoured (or went unanswered for two request
  intervals), it drains the host (``{"drain": true}``: the worker writes its
  usual drain marker) and files ONE ``needs_human`` decision request on
  ``orchestrator.coordination`` per ``HIVE_DOCTOR_REAP_ESCALATE_TTL_SEC``,
  naming the host, its usage and the largest items the reaper kept.

Never acts on hosts it does not manage: ``HIVE_DOCTOR_REAP_EXCLUDE_HOSTS``
(default ``studio,argos``) and hosts with no live worker are report-only.
Held by ``HIVE_DOCTOR_REAP`` (default on) AND the proactive master switches
(``HIVE_DOCTOR_PROACTIVE`` and the ones it is held by), previewed only under
``HIVE_DOCTOR_PROACTIVE_DRY_RUN=1`` (or a dry-run sweep), and refused without
the durable state store.
"""

from __future__ import annotations

import json
import logging
import os
import time
from collections.abc import Callable
from typing import Any

from hive.workers import doctor_proactive
from hive.workers import doctor_remediation as dr

log = logging.getLogger("hive.doctor.disk")


def _switch(name: str, default: str) -> bool:
    return os.environ.get(name, default).strip().lower() not in ("0", "false", "no", "off", "")


def _env_float(name: str, default: float) -> float:
    try:
        value = float(os.environ.get(name, "") or default)
    except ValueError:
        return default
    return value if value >= 0 else default


ENABLED = _switch("HIVE_DOCTOR_REAP", "1")
REAP_PCT = _env_float("HIVE_DOCTOR_REAP_PCT", 85.0)
HARD_PCT = _env_float("HIVE_DOCTOR_REAP_HARD_PCT", 92.0)
#: A worker reap this recent means the doctor does not ask for another.
RECENT_SEC = _env_float("HIVE_DOCTOR_REAP_RECENT_SEC", 1800.0)
#: At most one request per host per this.
REQUEST_EVERY_SEC = _env_float("HIVE_DOCTOR_REAP_REQUEST_SEC", 1800.0)
MAX_ATTEMPTS = int(_env_float("HIVE_DOCTOR_REAP_MAX_ATTEMPTS", 2))
MAX_PER_SWEEP = int(_env_float("HIVE_DOCTOR_REAP_MAX_PER_SWEEP", 2))
#: One drain + needs_human decision per host per this.
ESCALATE_TTL_SEC = _env_float("HIVE_DOCTOR_REAP_ESCALATE_TTL_SEC", 6 * 3600.0)
#: A worker heartbeat older than this is not evidence of the host's disk.
STALE_SEC = _env_float("HIVE_DOCTOR_REAP_STALE_SEC", 300.0)
EXCLUDE_HOSTS = frozenset(
    h.strip().lower()
    for h in (os.environ.get("HIVE_DOCTOR_REAP_EXCLUDE_HOSTS", "studio,argos") or "studio,argos").split(",")
    if h.strip()
)
WORKER_KINDS = ("zeroclaw", "codex")
#: System-watcher volumes that are a host's own disk (network mounts are not).
_REMOTE_PREFIXES = ("/mnt/", "/boot", "/media/", "/Volumes/", "/run/", "/dev/")

REQUESTED = "reap_requested"
ESCALATED = "escalated"
KEY_PREFIX = f"{dr._KEY_MARK}:disk"


def record_key(host: str) -> str:
    return f"{KEY_PREFIX}:{host}"


def escalate_key(host: str) -> str:
    return f"{KEY_PREFIX}:escalated:{host}"


def enabled() -> bool:
    return bool(ENABLED and doctor_proactive.enabled())


def _num(value: Any) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        got = float(value)
    except (TypeError, ValueError):
        return None
    return got if got == got else None  # NaN is not a number here


def _host(agent: dict) -> str:
    return str(agent.get("host") or "").strip().lower().split(".")[0]


def _meta(agent: dict) -> dict:
    meta = agent.get("metadata")
    if isinstance(meta, str):
        try:
            meta = json.loads(meta)
        except (TypeError, ValueError):
            return {}
    return meta if isinstance(meta, dict) else {}


def _fresh(agent: dict, now: float) -> bool:
    if str(agent.get("status") or "").lower() == "offline":
        return False
    hb = _num(agent.get("last_heartbeat"))
    return hb is not None and now - hb <= STALE_SEC


def _watcher_pct(meta: dict) -> float | None:
    load = meta.get("load") if isinstance(meta.get("load"), dict) else {}
    best = None
    for vol in load.get("volumes") or []:
        if not isinstance(vol, dict):
            continue
        mount = str(vol.get("mount") or "")
        if not mount or mount.startswith(_REMOTE_PREFIXES):
            continue
        pct = _num(vol.get("used_pct"))
        if pct is not None:
            best = pct if best is None else max(best, pct)
    return best


def host_view(agents: list[dict], *, now: float) -> dict[str, dict[str, Any]]:
    """Per host: the disk and reaper facts its fresh heartbeats carry."""
    view: dict[str, dict[str, Any]] = {}
    for agent in agents or []:
        if not isinstance(agent, dict) or not _fresh(agent, now):
            continue
        host = _host(agent)
        if not host:
            continue
        kind = str(agent.get("kind") or agent.get("runtime") or "").lower()
        meta = _meta(agent)
        info = view.setdefault(
            host,
            {
                "host": host,
                "workers": 0,
                "managed": False,
                "disk_pct": None,
                "source": "",
                "reap_ineffective": False,
                "reaper_last_run": None,
                "reap_request_honored": None,
                "reaper_freed_bytes": None,
                "disk_pct_before": None,
                "disk_pct_after": None,
                "top_consumers": [],
                "draining": False,
                "build_busy": "",
            },
        )
        if kind in WORKER_KINDS:
            info["workers"] += 1
            pct = _num(meta.get("disk_pct"))
            if pct is not None and (info["source"] != "worker" or info["disk_pct"] is None or pct > info["disk_pct"]):
                info["disk_pct"], info["source"] = pct, "worker"
            info["reap_ineffective"] = info["reap_ineffective"] or meta.get("reap_ineffective") is True
            info["draining"] = info["draining"] or bool(meta.get("draining"))
            info["build_busy"] = info["build_busy"] or str(meta.get("build_busy") or "")
            last = _num(meta.get("reaper_last_run"))
            if last is not None and (info["reaper_last_run"] is None or last > info["reaper_last_run"]):
                info["reaper_last_run"] = last
                for field in ("reaper_freed_bytes", "disk_pct_before", "disk_pct_after"):
                    info[field] = meta.get(field)
                if isinstance(meta.get("reaper_top_kept"), list):
                    info["top_consumers"] = meta["reaper_top_kept"][:5]
            elif not info["top_consumers"] and isinstance(meta.get("reaper_top_kept"), list):
                info["top_consumers"] = meta["reaper_top_kept"][:5]
            if info["reaper_freed_bytes"] is None and meta.get("reaper_freed_bytes") is not None:
                info["reaper_freed_bytes"] = meta.get("reaper_freed_bytes")
            honored = _num(meta.get("reap_request_honored"))
            if honored is not None and (info["reap_request_honored"] is None or honored > info["reap_request_honored"]):
                info["reap_request_honored"] = honored
        elif kind == "system" and info["source"] != "worker":
            pct = _watcher_pct(meta)
            if pct is not None:
                info["disk_pct"], info["source"] = pct, "system-watcher"
    for host, info in view.items():
        info["managed"] = bool(info["workers"]) and host not in EXCLUDE_HOSTS
    return view


class DiskPass:
    """One sweep's disk pass. ``request(host, body)`` posts the maintenance request; ``publish(topic, payload)`` broadcasts."""

    def __init__(
        self,
        *,
        state: Any,
        request: Callable[[str, dict], tuple[int, Any]] | None,
        publish: Callable[[str, dict], None] | None = None,
        now: float | None = None,
        dry_run: bool | None = None,
    ):
        self.state = state
        self.request = request
        self.publish = publish
        self.now = time.time() if now is None else float(now)
        self.dry_run = doctor_proactive.DRY_RUN if dry_run is None else bool(dry_run)
        self.summary: dict[str, Any] = {
            "enabled": enabled(),
            "dry_run": self.dry_run,
            "acted": {},
            "skipped": {},
            "report_only": [],
        }

    def _event(self, host: str, status: str, detail: str, pct: Any = None) -> None:
        payload = {
            "event": "doctor.disk",
            "host": host,
            "status": status,
            "disk_pct": pct,
            "detail": detail[:300],
            "dry_run": self.dry_run,
        }
        log.info(json.dumps(payload, sort_keys=True, default=str))
        bucket = "acted" if status in (REQUESTED, ESCALATED, "would_request", "would_escalate") else "skipped"
        self.summary[bucket][status] = self.summary[bucket].get(status, 0) + 1

    def run(self, agents: list[dict]) -> dict[str, Any]:
        if not enabled():
            self.summary["refused"] = "HIVE_DOCTOR_REAP=0 or a proactive master switch is off"
            return self.summary
        if not dr.state_durable(self.state):
            self.summary["refused"] = dr.DURABLE_STATE_UNAVAILABLE
            return self.summary
        view = host_view(agents, now=self.now)
        used = 0
        for info in sorted(view.values(), key=lambda i: (-(i["disk_pct"] or 0.0), i["host"])):
            host, pct = info["host"], info["disk_pct"]
            rec = self.state.value(record_key(host), None)
            rec = dict(rec) if isinstance(rec, dict) else {}
            if pct is None or pct <= REAP_PCT:
                if rec and not self.dry_run:
                    self.state.forget(record_key(host))  # the episode is over
                continue
            if not info["managed"]:
                why = "excluded host" if host in EXCLUDE_HOSTS else "no live Hive worker"
                self.summary["report_only"].append(
                    {"host": host, "disk_pct": pct, "why": why, "source": info["source"]}
                )
                self._event(host, "report_only", why, pct)
                continue
            why = self._escalation_reason(info, rec)
            if why:
                self._escalate(info, why)
                continue
            if int(rec.get("attempts") or 0) >= MAX_ATTEMPTS:
                self._event(host, "attempts_spent", f"{rec.get('attempts')} reap attempt(s) this episode", pct)
                continue
            last_run = info["reaper_last_run"]
            if last_run is not None and self.now - last_run < RECENT_SEC:
                self._event(host, "worker_reaped_recently", f"last reap {int(self.now - last_run)}s ago", pct)
                continue
            last_req = _num(rec.get("last_request_local"))
            if last_req is not None and self.now - last_req < REQUEST_EVERY_SEC:
                self._event(host, "requested_recently", f"asked {int(self.now - last_req)}s ago", pct)
                continue
            if info["build_busy"]:
                self._event(host, "build_busy", "a build or pipeline holds the host; the worker would not reap", pct)
                continue
            if used >= MAX_PER_SWEEP:
                self._event(host, "capped", f"per-sweep cap {MAX_PER_SWEEP}", pct)
                continue
            used += 1
            reason = f"disk {pct:.1f}% used on {host} (doctor threshold {REAP_PCT:.0f}%)"
            if self.dry_run:
                self._event(host, "would_request", reason, pct)
                continue
            code, resp = self._post(host, {"reap": True, "reason": reason})
            at = _num((resp or {}).get("reap_requested_at")) if isinstance(resp, dict) else None
            if code != 200 or at is None:
                self._event(host, "request_failed", f"http={code}", pct)
                continue
            rec.update(
                attempts=int(rec.get("attempts") or 0) + 1,
                last_request=at,
                last_request_local=self.now,
                at=self.now,
                pct=pct,
            )
            self.state.set_value(record_key(host), rec, ttl=dr.MARK_TTL_SEC)
            self._event(host, REQUESTED, f"{reason}; attempt {rec['attempts']}", pct)
        return self.summary

    def _escalation_reason(self, info: dict, rec: dict) -> str:
        pct = info["disk_pct"] or 0.0
        if info["reap_ineffective"]:
            return f"the worker reports its reap was ineffective (disk {pct:.1f}%, still above its claim gate)"
        attempts = int(rec.get("attempts") or 0)
        if pct <= HARD_PCT or attempts < MAX_ATTEMPTS:
            return ""
        last_req = _num(rec.get("last_request"))
        honored = info["reap_request_honored"]
        answered = last_req is not None and honored is not None and honored >= last_req
        asked_local = _num(rec.get("last_request_local")) or 0.0
        unanswered = self.now - asked_local >= 2 * REQUEST_EVERY_SEC
        if not (answered or unanswered):
            return ""  # the last request may still be honoured
        how = "honoured" if answered else "never honoured"
        return f"disk {pct:.1f}% is still above {HARD_PCT:.0f}% after {attempts} reap attempt(s) ({how})"

    def _escalate(self, info: dict, why: str) -> None:
        host, pct = info["host"], info["disk_pct"]
        if dr._marked_within(self.state, escalate_key(host), ESCALATE_TTL_SEC, self.now):
            self._event(host, "escalated_recently", why, pct)
            return
        if self.dry_run:
            self._event(host, "would_escalate", why, pct)
            return
        drain = "already draining"
        if not info["draining"]:
            code, _resp = self._post(host, {"drain": True, "reason": f"doctor: {why}"[:200]})
            drain = "drain requested" if code == 200 else f"drain request failed http={code}"
        text = (
            f"{host}: {why}; {drain}. Free space by hand or approve deleting the "
            "largest kept items, then remove the drain marker."
        )
        decision = {
            "source": "doctor",
            "kind": "decision_request",
            "needs_human": True,
            "host": host,
            "disk_pct": pct,
            "reaper_last_run": info["reaper_last_run"],
            "reaper_freed_bytes": info["reaper_freed_bytes"],
            "top_consumers": info["top_consumers"],
            "drain": drain,
            "decision": text[:400],
            "options": [
                "free space by hand, then remove ~/.config/hive-worker/drain",
                "approve deleting the largest kept items",
                "leave the host drained",
            ],
        }
        if self.publish is not None:
            try:
                self.publish("orchestrator.coordination", decision)
            except Exception as exc:  # noqa: BLE001 -- the decision is retried after the TTL
                log.warning("doctor.disk: decision publish failed: %s", exc)
        self.state.set_value(escalate_key(host), {"at": self.now, "why": why, "pct": pct}, ttl=dr.MARK_TTL_SEC)
        self._event(host, ESCALATED, f"{why}; {drain}", pct)

    def _post(self, host: str, body: dict) -> tuple[int, Any]:
        if self.request is None:
            return 0, None
        try:
            return self.request(host, body)
        except Exception as exc:  # noqa: BLE001 -- a bus error is a failed request, never a crash
            log.warning("doctor.disk: maintenance request for %s failed: %s", host, exc)
            return 0, None
