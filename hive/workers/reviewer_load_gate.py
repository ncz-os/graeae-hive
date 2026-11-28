"""Hold new authoring while the local reviewer engines are saturated (plumbing waste, 2026-11-15).

A worker's zoder loop picks its reviewer itself (cerberus-reviewer, tydeus-reviewer, ...), so the control plane's
route caps never see those reviews. Measured 11-06..11-15: half of 1,842 authoring jobs ended
``reviewer_unavailable`` and cerberus-reviewer failed 408 of 819 calls -- every review admitted past the engine's 8
slots queued beyond zoder's 120 s request timeout. Starting another author turn while no reviewer has room only
produces another unreviewable diff, so the claim loop stops taking heavy work until a reviewer engine has room.

Configuration is one env var, ``HIVE_REVIEWER_LOAD_ENDPOINTS``: comma-separated ``name=kind:url`` where ``kind`` is
``llama`` (llama-server ``/slots``: saturated when every slot is processing) or ``vllm`` (``/metrics``: saturated when
``vllm:num_requests_waiting`` >= ``HIVE_REVIEWER_LOAD_VLLM_WAITING``, default 8). Unset = the gate is off. The hold is
on only when EVERY configured engine is saturated (the loop falls back along its chain, so one free engine is room).
An engine that cannot be read counts as not saturated: a dead probe must never stall the fleet.
"""

from __future__ import annotations

import json
import os
import re
import time
import urllib.request
from collections.abc import Callable, Mapping

ENDPOINTS_ENV = "HIVE_REVIEWER_LOAD_ENDPOINTS"
VLLM_WAITING_ENV = "HIVE_REVIEWER_LOAD_VLLM_WAITING"
DEFAULT_VLLM_WAITING = 8
CACHE_SECS = 15.0
PROBE_TIMEOUT_SECS = 3.0

_WAITING_RE = re.compile(r"^vllm:num_requests_waiting\{[^}]*\}\s+([0-9.eE+-]+)\s*$", re.MULTILINE)
_cache: dict[str, tuple[float, str]] = {}


def parse_endpoints(raw: str | None) -> list[tuple[str, str, str]]:
    """``name=kind:url`` entries as ``(name, kind, url)``; malformed or unknown-kind entries are dropped."""
    out = []
    for part in str(raw or "").split(","):
        name, _, rest = part.strip().partition("=")
        kind, _, url = rest.partition(":")
        name, kind, url = name.strip(), kind.strip(), url.strip()
        if name and url and kind in ("llama", "vllm"):
            out.append((name, kind, url.rstrip("/")))
    return out


def llama_saturated(slots: object) -> bool:
    """Every llama-server slot is processing (an empty or malformed reply is not a verdict)."""
    if not isinstance(slots, list) or not slots:
        return False
    rows = [s for s in slots if isinstance(s, dict)]
    return bool(rows) and len(rows) == len(slots) and all(bool(s.get("is_processing")) for s in rows)


def vllm_saturated(metrics_text: str, waiting_limit: int) -> bool:
    """The engine's waiting queue is at or above ``waiting_limit`` (no metric line is not a verdict)."""
    values = [float(m) for m in _WAITING_RE.findall(metrics_text or "")]
    return bool(values) and max(values) >= waiting_limit


def _fetch(url: str, timeout: float) -> str:
    with urllib.request.urlopen(url, timeout=timeout) as resp:  # noqa: S310 - LAN engine URL from the host's own env
        return resp.read().decode("utf-8", "replace")


def engine_saturated(
    kind: str,
    url: str,
    *,
    waiting_limit: int = DEFAULT_VLLM_WAITING,
    fetch: Callable[[str, float], str] = _fetch,
) -> bool:
    """Whether one engine has no room. Any read or parse failure is ``False`` (fail open)."""
    try:
        if kind == "llama":
            return llama_saturated(json.loads(fetch(url + "/slots", PROBE_TIMEOUT_SECS)))
        return vllm_saturated(fetch(url + "/metrics", PROBE_TIMEOUT_SECS), waiting_limit)
    except Exception:  # noqa: BLE001 - a dead probe must never stall claims
        return False


def reviewer_hold(
    env: Mapping[str, str] | None = None,
    *,
    now: float | None = None,
    fetch: Callable[[str, float], str] = _fetch,
) -> str:
    """Why new heavy work is held ("" = claim normally). Probe results are cached for ``CACHE_SECS``."""
    env = os.environ if env is None else env
    endpoints = parse_endpoints(env.get(ENDPOINTS_ENV))
    if not endpoints:
        return ""
    stamp = time.time() if now is None else now
    try:
        waiting_limit = max(1, int(env.get(VLLM_WAITING_ENV) or DEFAULT_VLLM_WAITING))
    except ValueError:
        waiting_limit = DEFAULT_VLLM_WAITING
    names = []
    for name, kind, url in endpoints:
        key = f"{kind}:{url}:{waiting_limit}"
        cached = _cache.get(key)
        if cached is not None and stamp - cached[0] < CACHE_SECS:
            state = cached[1]
        else:
            state = "full" if engine_saturated(kind, url, waiting_limit=waiting_limit, fetch=fetch) else "room"
            _cache[key] = (stamp, state)
        if state != "full":
            return ""
        names.append(name)
    return "reviewer engines saturated: " + ", ".join(names)
