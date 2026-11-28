"""Per-route error classes and circuit breakers for the doctor's model calls (operator 2026-11-02).

"If M3 or another model times out or runs out of credit it needs a fallback."
One table, used by BOTH the doctor-owned strong review (``doctor_review``)
and the doctor's own triage/fix chain (``doctor_models.ModelChain``), so a
dead route is skipped by every caller and the state survives a restart (it
lives in the doctor's durable store).

Error classes (recorded in ``result.review_state.strong_review.tried``)::

    timeout      the request did not answer in time
    overloaded   HTTP 5xx / 503 overload / a transport error
    rate_limit   HTTP 429 that is not a quota or credit wall
    quota        quota or credit exhausted: MiniMax "Token Plan usage limit
                 reached (2056)", DeepSeek 402 insufficient balance, a Muse
                 402 billing reply
    auth         HTTP 401/403 (the key is wrong or revoked)
    credit       a prepaid balance is spent (Anthropic 400 "credit balance is
                 too low", a credit-walled profile's 402): open until the
                 operator funds it (re-checked every ``CREDIT_RECHECK_SEC``),
                 ONE alert per episode
    gone         HTTP 410: the provider retired the model id ("reached its
                 end of life", EIH z-ai/glm-5.3 2026-11-03): the route is out
                 of rotation until the next UTC day, ONE alert per episode
    config       another 4xx (the request itself is wrong)
    prose_only / invalid_json / truncated / too_large / substituted / blocked
                 the reply (not the route) was unusable; no breaker

Breakers (one record per route id, ``breaker:<route>`` in the store):

* quota opens until the KNOWN reset (the MiniMax quota API's interval or
  weekly reset), else an exponential cool-down 15 min -> 6 h;
* rate_limit (a 429 that is not a quota wall) opens AT ONCE for
  ``RATE_LIMIT_OPEN_SEC``: a short per-route cooldown, never a retry of the
  same model inside it (operator 2026-11-03);
* gone (410) opens until the next UTC midnight and alerts once;
* timeout / overloaded: ``SHORT_TRIP_FAILURES`` inside
  ``SHORT_TRIP_WINDOW_SEC`` open it for ``SHORT_OPEN_SEC``; when that lapses it
  HALF-OPENS: one probe call is let through, a success closes it, a failure
  re-opens it;
* auth opens until the key in the route's env var CHANGES (a short digest of
  the value is kept to notice the change, never the value, never logged) and
  publishes ONE deduplicated alert.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import socket
import threading
import time
import urllib.error
from collections.abc import Callable
from typing import Any

log = logging.getLogger("hive.doctor.breaker")

TIMEOUT = "timeout"
OVERLOADED = "overloaded"
RATE_LIMIT = "rate_limit"
QUOTA = "quota"
AUTH = "auth"
CONFIG = "config"
CREDIT = "credit"
GONE = "gone"
#: Classes that are about the ROUTE (its health); the rest are about one reply.
ROUTE_CLASSES = frozenset({TIMEOUT, OVERLOADED, RATE_LIMIT, QUOTA, AUTH, CREDIT, GONE})
SHORT_CLASSES = frozenset({TIMEOUT, OVERLOADED, RATE_LIMIT})


def _env_float(name: str, default: float) -> float:
    try:
        value = float(os.environ.get(name, "") or default)
    except ValueError:
        return default
    return value if value > 0 else default


SHORT_TRIP_FAILURES = int(_env_float("HIVE_DOCTOR_BREAKER_FAILURES", 3))
SHORT_TRIP_WINDOW_SEC = _env_float("HIVE_DOCTOR_BREAKER_WINDOW_SEC", 600.0)
SHORT_OPEN_SEC = _env_float("HIVE_DOCTOR_BREAKER_OPEN_SEC", 900.0)
QUOTA_BASE_SEC = _env_float("HIVE_DOCTOR_BREAKER_QUOTA_BASE_SEC", 900.0)
QUOTA_MAX_SEC = _env_float("HIVE_DOCTOR_BREAKER_QUOTA_MAX_SEC", 6 * 3600.0)
#: A half-open probe that never reported back frees the slot after this long.
HALF_OPEN_PROBE_SEC = _env_float("HIVE_DOCTOR_BREAKER_PROBE_SEC", 600.0)
#: A spent prepaid balance is re-checked (one half-open call) this often until funded.
CREDIT_RECHECK_SEC = _env_float("HIVE_DOCTOR_BREAKER_CREDIT_RECHECK_SEC", 6 * 3600.0)
#: A 429 (not a quota wall) closes the route for this long, at once (operator 2026-11-03).
RATE_LIMIT_OPEN_SEC = _env_float("HIVE_DOCTOR_BREAKER_RATE_LIMIT_SEC", 120.0)
RECORD_TTL_SEC = 14 * 86400.0
ALERT_TOPIC = "orchestrator.coordination"

_QUOTA_RE = re.compile(
    r"usage limit|\b2056\b|insufficient[_ ]?(balance|quota|credit)|billing|credit|quota|payment required|"
    r"exceeded your current quota",
    re.IGNORECASE,
)


def classify_http(status: int, body: str = "") -> str:
    """The error class of an HTTP error reply."""
    text = str(body or "")
    if status == 402:
        return QUOTA
    if status in (401, 403):
        return AUTH
    if status == 410:
        return GONE
    if status == 429:
        return QUOTA if _QUOTA_RE.search(text) else RATE_LIMIT
    if status == 408 or status >= 500:
        return OVERLOADED
    return CONFIG


_CREDIT_RE = re.compile(
    r"credit balance|billing|purchase credits|insufficient[_ ]?(credit|balance|funds)", re.IGNORECASE
)


def classify_anthropic(status: int, body: str = "") -> str:
    """The error class of a Messages API error reply (not OpenAI-compatible).

    429 is a rate limit, 529 (and any 5xx) overload, 401/403 auth, and a 400 or
    402 that names the credit balance or billing is a spent balance (``credit``)."""
    text = str(body or "")
    if status in (400, 402) and _CREDIT_RE.search(text):
        return CREDIT
    if status in (401, 403):
        return AUTH
    if status == 410:
        return GONE
    if status == 429:
        return RATE_LIMIT
    if status == 408 or status >= 500:
        return OVERLOADED
    return CONFIG


def classify_exception(exc: BaseException) -> str:
    """``timeout`` for a timed-out socket, else ``overloaded`` (transport)."""
    reason = getattr(exc, "reason", None)
    for item in (exc, reason):
        if isinstance(item, (TimeoutError, socket.timeout)):
            return TIMEOUT
        if "timed out" in str(item or "").lower():
            return TIMEOUT
    return OVERLOADED


def http_error_body(exc: urllib.error.HTTPError, limit: int = 2048) -> str:
    try:
        raw = exc.read(limit)
    except Exception:  # noqa: BLE001 -- an unreadable body classifies by status alone
        return ""
    return raw.decode("utf-8", "replace") if isinstance(raw, bytes) else str(raw or "")


def key_digest(value: str) -> str:
    """A short digest that notices a CHANGED key; the value is never stored or logged."""
    return hashlib.sha256(str(value or "").encode()).hexdigest()[:8] if value else ""


def iso(at: float | None) -> str:
    return time.strftime("%Y-%m-%dT%H:%MZ", time.gmtime(float(at))) if at else "-"


class Breakers:
    """Per-route breakers in the doctor's durable store (memory when no store is given)."""

    def __init__(
        self,
        state: Any = None,
        *,
        clock: Callable[[], float] | None = None,
        alert: Callable[[str, dict], None] | None = None,
        env: dict | None = None,
    ):
        self.state = state
        self.clock = clock or time.time
        self.alert = alert
        self.env = env
        self._memory: dict[str, dict] = {}
        self._lock = threading.RLock()

    # -- storage ---------------------------------------------------------
    def _key(self, route_id: str) -> str:
        return f"breaker:{route_id}"

    def record(self, route_id: str) -> dict:
        with self._lock:
            raw = None
            if self.state is not None and hasattr(self.state, "value"):
                try:
                    raw = self.state.value(self._key(route_id))
                except Exception:  # noqa: BLE001 -- an unreadable store reads as closed
                    raw = None
            else:
                raw = self._memory.get(route_id)
            return dict(raw) if isinstance(raw, dict) else {}

    def _write(self, route_id: str, rec: dict) -> None:
        with self._lock:
            if self.state is not None and hasattr(self.state, "set_value"):
                self.state.set_value(self._key(route_id), rec or None, ttl=RECORD_TTL_SEC)
            else:
                self._memory[route_id] = dict(rec)

    def _env_value(self, key_env: str | None) -> str:
        if not key_env:
            return ""
        source = os.environ if self.env is None else self.env
        return str(source.get(key_env) or "").strip()

    # -- reading ---------------------------------------------------------
    def check(
        self, route_id: str, *, key_env: str | None = None, take_probe: bool = True
    ) -> tuple[bool, str, float | None]:
        """``(allowed, reason, until)``. A lapsed open breaker half-opens: ONE caller gets the probe."""
        now = self.clock()
        with self._lock:
            rec = self.record(route_id)
            if not rec.get("open"):
                return True, "", None
            kind = str(rec.get("kind") or "")
            if kind == AUTH:
                if key_digest(self._env_value(key_env)) != str(rec.get("key_digest") or ""):
                    self._write(route_id, {})  # the key changed: close and try again
                    return True, "", None
                return False, f"auth failure: key in {key_env or 'its env var'} rejected; until the key changes", None
            until = float(rec.get("until") or 0)
            if until > now:
                return False, f"{kind} until {iso(until)}", until
            probing = float(rec.get("probe_at") or 0)
            if probing and now - probing < HALF_OPEN_PROBE_SEC:
                return False, f"{kind}: half-open probe in flight", probing + HALF_OPEN_PROBE_SEC
            if take_probe:
                self._write(route_id, {**rec, "probe_at": now})
            return True, "half-open probe", None

    def is_open(self, route_id: str, *, key_env: str | None = None) -> bool:
        return not self.check(route_id, key_env=key_env, take_probe=False)[0]

    # -- writing ---------------------------------------------------------
    def success(self, route_id: str) -> None:
        with self._lock:
            if self.record(route_id):
                self._write(route_id, {})

    def failure(
        self,
        route_id: str,
        kind: str,
        *,
        reset_at: float | None = None,
        key_env: str | None = None,
        detail: str = "",
    ) -> dict:
        """Count one route failure; returns the record. Reply-content classes are ignored."""
        if kind not in ROUTE_CLASSES:
            return self.record(route_id)
        now = self.clock()
        with self._lock:
            rec = self.record(route_id)
            half_open = bool(rec.get("open")) and float(rec.get("until") or 0) <= now
            if kind == QUOTA:
                streak = int(rec.get("quota_streak") or 0) + 1
                until = (
                    float(reset_at)
                    if isinstance(reset_at, (int, float)) and reset_at > now
                    else now + min(QUOTA_BASE_SEC * (2 ** (streak - 1)), QUOTA_MAX_SEC)
                )
                rec = {"open": True, "kind": QUOTA, "until": until, "quota_streak": streak, "at": now}
            elif kind == CREDIT:
                # Open until the operator funds the balance: one half-open call
                # every CREDIT_RECHECK_SEC (a refused call is not billed) and ONE
                # alert per episode (a re-failed recheck does not alert again).
                first = not (rec.get("open") and rec.get("kind") == CREDIT)
                until = (
                    float(reset_at)
                    if isinstance(reset_at, (int, float)) and reset_at > now
                    else now + CREDIT_RECHECK_SEC
                )
                rec = {"open": True, "kind": CREDIT, "until": until, "at": now}
                if first and self.alert is not None:
                    try:
                        self.alert(
                            ALERT_TOPIC,
                            {
                                "source": "doctor",
                                "kind": "route_credit_exhausted",
                                "route": route_id,
                                "key_env": key_env or "",
                                "detail": str(detail or "")[:120],
                                "state": "alarm",
                            },
                        )
                    except Exception as exc:  # noqa: BLE001 -- an alert never breaks the call path
                        log.warning("breaker alert failed for %s: %s", route_id, exc)
            elif kind == AUTH:
                digest = key_digest(self._env_value(key_env))
                first = not (rec.get("open") and rec.get("kind") == AUTH and rec.get("key_digest") == digest)
                rec = {"open": True, "kind": AUTH, "until": None, "key_digest": digest, "at": now}
                if first and self.alert is not None:
                    try:
                        self.alert(
                            ALERT_TOPIC,
                            {
                                "source": "doctor",
                                "kind": "route_auth_failure",
                                "route": route_id,
                                "key_env": key_env or "",
                                "detail": str(detail or "")[:120],
                                "state": "alarm",
                            },
                        )
                    except Exception as exc:  # noqa: BLE001 -- an alert never breaks the call path
                        log.warning("breaker alert failed for %s: %s", route_id, exc)
            elif kind == GONE:
                # The model id is retired: out of rotation for the rest of the
                # UTC day (a half-open call tomorrow notices a re-listed id).
                first = not (rec.get("open") and rec.get("kind") == GONE)
                until = (int(now // 86400.0) + 1) * 86400.0
                rec = {"open": True, "kind": GONE, "until": until, "at": now}
                log.warning("doctor.breaker gone route=%s detail=%s", route_id, str(detail or "")[:120])
                if first and self.alert is not None:
                    try:
                        self.alert(
                            ALERT_TOPIC,
                            {
                                "source": "doctor",
                                "kind": "route_model_gone",
                                "route": route_id,
                                "detail": str(detail or "")[:120],
                                "state": "alarm",
                            },
                        )
                    except Exception as exc:  # noqa: BLE001 -- an alert never breaks the call path
                        log.warning("breaker alert failed for %s: %s", route_id, exc)
            elif kind == RATE_LIMIT:
                # A short cooldown at once: the next call goes to another route.
                rec = {"open": True, "kind": RATE_LIMIT, "until": now + RATE_LIMIT_OPEN_SEC, "at": now}
            else:
                fails = [float(t) for t in rec.get("fails") or [] if now - float(t) <= SHORT_TRIP_WINDOW_SEC]
                fails.append(now)
                if half_open or len(fails) >= SHORT_TRIP_FAILURES:
                    rec = {"open": True, "kind": kind, "until": now + SHORT_OPEN_SEC, "fails": fails, "at": now}
                else:
                    rec = {**{k: v for k, v in rec.items() if k == "quota_streak"}, "fails": fails, "kind": kind}
            self._write(route_id, rec)
            if rec.get("open"):
                log.warning(
                    "doctor.breaker open route=%s class=%s until=%s", route_id, rec.get("kind"), iso(rec.get("until"))
                )
            return rec

    # -- summaries -------------------------------------------------------
    def skipped_lines(self, route_ids: list[str], key_envs: dict[str, str | None] | None = None) -> list[str]:
        out = []
        for rid in route_ids:
            allowed, reason, _until = self.check(rid, key_env=(key_envs or {}).get(rid), take_probe=False)
            if not allowed:
                out.append(f"route {rid} skipped: {reason}")
        return out


def minimax_reset_at(
    urlopen: Callable[..., Any],
    key: str,
    *,
    base_url: str = "https://api.minimax.io/v1",
    timeout: float = 10.0,
) -> float | None:
    """The KNOWN reset of an exhausted MiniMax Token Plan (epoch secs), or None.

    ``GET /coding_plan/remains``: the 5-hour window resets at ``end_time``, the
    weekly at ``weekly_end_time`` (ms). The later of the exhausted ones wins;
    an unreadable answer is None (the breaker then uses its own cool-down)."""
    import urllib.request

    if not key:
        return None
    req = urllib.request.Request(
        base_url.rstrip("/") + "/coding_plan/remains", headers={"authorization": "Bearer " + key}
    )
    try:
        with urlopen(req, timeout=timeout) as resp:
            body = json.loads(resp.read(1 << 16))
    except Exception:  # noqa: BLE001 -- unknown reset: the breaker's own cool-down applies
        return None
    rows = body.get("model_remains") if isinstance(body, dict) else None
    if not isinstance(rows, list) or not rows or not isinstance(rows[0], dict):
        return None
    row = rows[0]
    resets = []
    for pct_key, end_key in (
        ("current_interval_remaining_percent", "end_time"),
        ("current_weekly_remaining_percent", "weekly_end_time"),
    ):
        pct, end = row.get(pct_key), row.get(end_key)
        if isinstance(pct, (int, float)) and pct <= 0 and isinstance(end, (int, float)) and end > 0:
            resets.append(float(end) / 1000.0)
    return max(resets) if resets else None


#: Below this many percent left in either MiniMax window the route is not used
#: for doctor reviews (the fleet rule: <10% counts as exhausted).
MINIMAX_MIN_PCT = 10.0


def minimax_remaining(
    urlopen: Callable[..., Any], key: str, *, base_url: str = "https://api.minimax.io/v1", timeout: float = 10.0
) -> tuple[float, float] | None:
    """``(5-hour %, weekly %)`` remaining on the Token Plan, or None when unreadable (not a model call)."""
    import urllib.request

    if not key:
        return None
    req = urllib.request.Request(
        base_url.rstrip("/") + "/coding_plan/remains", headers={"authorization": "Bearer " + key}
    )
    try:
        with urlopen(req, timeout=timeout) as resp:
            body = json.loads(resp.read(1 << 16))
    except Exception:  # noqa: BLE001 -- unreadable: unknown
        return None
    rows = body.get("model_remains") if isinstance(body, dict) else None
    if not isinstance(rows, list) or not rows or not isinstance(rows[0], dict):
        return None
    got = [rows[0].get(k) for k in ("current_interval_remaining_percent", "current_weekly_remaining_percent")]
    if any(isinstance(v, bool) or not isinstance(v, (int, float)) for v in got):
        return None
    return float(got[0]), float(got[1])


def minimax_quota(
    urlopen: Callable[..., Any],
    key: str,
    *,
    base_url: str = "https://api.minimax.io/v1",
    timeout: float = 10.0,
) -> tuple[str, float | None]:
    """``("usable" | "exhausted" | "unknown", reset_at)`` from ``GET /coding_plan/remains``.

    The fleet quota guard's reading (``minimax-quota --quiet``): either window
    under :data:`MINIMAX_MIN_PCT` is exhausted until its reset; an unreadable
    answer is ``unknown``, which is never read as usable. Not a model call."""
    import urllib.request

    if not key:
        return "unknown", None
    req = urllib.request.Request(
        base_url.rstrip("/") + "/coding_plan/remains", headers={"authorization": "Bearer " + key}
    )
    try:
        with urlopen(req, timeout=timeout) as resp:
            body = json.loads(resp.read(1 << 16))
    except Exception:  # noqa: BLE001 -- unreadable: unknown, never usable
        return "unknown", None
    rows = body.get("model_remains") if isinstance(body, dict) else None
    if not isinstance(rows, list) or not rows or not isinstance(rows[0], dict):
        return "unknown", None
    row = rows[0]
    resets, seen = [], 0
    for pct_key, end_key in (
        ("current_interval_remaining_percent", "end_time"),
        ("current_weekly_remaining_percent", "weekly_end_time"),
    ):
        pct, end = row.get(pct_key), row.get(end_key)
        if isinstance(pct, bool) or not isinstance(pct, (int, float)):
            continue
        seen += 1
        if pct < MINIMAX_MIN_PCT:
            resets.append(float(end) / 1000.0 if isinstance(end, (int, float)) and end > 0 else None)
    if not seen:
        return "unknown", None
    if resets:
        known = [r for r in resets if r]
        return "exhausted", (max(known) if known else None)
    return "usable", None
