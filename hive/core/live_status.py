"""Live status records (operator 2026-11-02), now only the sanitizer.

The two daemons this module once reported on are retired: the legacy zc-doctor
(2026-11-08, docs/control-plane/DOCTOR-RETIREMENT.md) and the fleet-ops merge
pass (2026-11-25: the control-plane merge train is the single merger and the
single backlog, GET /v1/cp/lanes). ``GET /v1/hive/status`` serves both as
``{"retired": true}``. An old heartbeat may still carry their metadata keys
(``doctor_activity`` / ``merge_pass_status``), so the keys stay known.

This module is the ONE place that

* cleans a record for display (:func:`sanitize`): strings are cut short, control
  characters dropped, anything shaped like a credential redacted, keys that name
  a secret / prompt / review body dropped, depth and list length bounded;
* bounds its size (:func:`bounded`, 8 KB);
* counts the board rows that wait on a person (:func:`needs_human`).

The writer (``hive.workers.doctor_status``) sanitizes before it sends, and the
bus sanitizes again before it stores and before it serves: the bus is LAN
trusted with no per-agent auth, so the reader never trusts the writer.
"""

from __future__ import annotations

import json
import math
import re
from typing import Any

SCHEMA_VERSION = 1
DOCTOR_KEY = "doctor_activity"
MERGE_PASS_KEY = "merge_pass_status"
STATUS_KEYS = (DOCTOR_KEY, MERGE_PASS_KEY)
MAX_BYTES = 8192

#: What ``GET /v1/hive/status`` serves for the doctor: the legacy zc-doctor is
#: retired (docs/control-plane/DOCTOR-RETIREMENT.md), so no agent is matched and
#: no badge is derived. ``DOCTOR_KEY`` stays: an old heartbeat may still carry it.
DOCTOR_RETIRED: dict[str, Any] = {"retired": True}
#: The fleet-ops merge pass is retired too (operator 2026-11-25): the
#: control-plane merge train merges and its lanes are the backlog. ``badge``
#: stays in the record for one release so an old dashboard renders RETIRED.
MERGE_PASS_RETIRED: dict[str, Any] = {
    "retired": True,
    "badge": "RETIRED",
    "why": "retired 2026-11-25: the control-plane merge train is the merger (GET /v1/cp/lanes)",
}

_STR_LIMIT = 200
_KEY_LIMIT = 48
_MAX_ITEMS = 24
_MAX_DEPTH = 5

#: Key words never carried: a credential, a prompt or a review/diff body. A key
#: is dropped when any of its ``_``/``-``/``.`` separated words is one of these.
_DENY_WORDS = frozenset(
    {
        "token", "tokens", "secret", "secrets", "password", "passwd", "passwords", "apikey",
        "authorization", "auth", "cookie", "cookies", "credential", "credentials", "key",
        "prompt", "prompts", "body", "bodies", "diff", "stdout", "stderr", "tail", "bearer",
    }
)  # fmt: skip


def _denied_key(name: str) -> bool:
    words = [w for w in re.split(r"[_\-.\s]+", name.lower()) if w]
    return any(w in _DENY_WORDS for w in words) or "apikey" in name.lower().replace("_", "").replace("-", "")


_TOKEN_PATTERNS = (
    re.compile(r"(?i)\bbearer\s+[A-Za-z0-9._~+/=-]{6,}"),
    re.compile(r"(?i)\b(token|secret|password|passwd|api[_-]?key|auth|authorization)\s*[=:]\s*\S+"),
    re.compile(r"\b(?:sk|pk|rk)-[A-Za-z0-9_-]{12,}"),
    re.compile(r"\b(?:ghp|gho|ghs|ghu|ghr|github_pat|glpat|xox[abprs]|nvapi|hf)[-_][A-Za-z0-9_-]{10,}"),
    re.compile(r"\bAKIA[0-9A-Z]{16}\b"),
    re.compile(r"\beyJ[A-Za-z0-9_-]{6,}\.[A-Za-z0-9_-]{6,}(?:\.[A-Za-z0-9_-]*)?"),
)
#: A long opaque run with letters AND digits (a key, a full sha): never shown whole.
_OPAQUE = re.compile(r"\b[A-Za-z0-9_]{32,}\b")
_CONTROL = re.compile(r"[\x00-\x1f\x7f  ]")
REDACTED = "[redacted]"


def redact(text: str) -> str:
    """``text`` with anything shaped like a credential replaced by ``[redacted]``."""
    out = str(text)
    for pattern in _TOKEN_PATTERNS:
        out = pattern.sub(REDACTED, out)

    def opaque(match: re.Match) -> str:
        run = match.group(0)
        has_digit = any(c.isdigit() for c in run)
        has_alpha = any(c.isalpha() for c in run)
        return REDACTED if has_digit and has_alpha else run

    return _OPAQUE.sub(opaque, out)


def clean_text(value: Any, limit: int = _STR_LIMIT) -> str:
    """One display line: control characters out, credentials redacted, cut to ``limit``."""
    text = _CONTROL.sub(" ", str(value if value is not None else ""))
    text = redact(text).strip()
    if len(text) > limit:
        text = text[: max(1, limit - 1)] + "…"
    return text


def sanitize(value: Any, *, depth: int = 0, str_limit: int = _STR_LIMIT) -> Any:
    """A JSON-safe, display-safe copy of ``value`` (see the module docstring)."""
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value if abs(value) < 2**53 else None
    if isinstance(value, float):
        return round(value, 3) if math.isfinite(value) else None
    if isinstance(value, str):
        return clean_text(value, str_limit)
    if depth >= _MAX_DEPTH:
        return None
    if isinstance(value, dict):
        out: dict[str, Any] = {}
        for key, item in value.items():
            if len(out) >= _MAX_ITEMS * 2:
                break
            name = clean_text(key, _KEY_LIMIT)
            if not name or _denied_key(name) or name == REDACTED:
                continue
            out[name] = sanitize(item, depth=depth + 1, str_limit=str_limit)
        return out
    if isinstance(value, (list, tuple)):
        return [sanitize(item, depth=depth + 1, str_limit=str_limit) for item in list(value)[:_MAX_ITEMS]]
    return clean_text(value, str_limit)


def size_of(record: Any) -> int:
    return len(json.dumps(record, separators=(",", ":"), default=str).encode("utf-8"))


#: Lists dropped (shortened) first when a record is over the cap, in order.
_TRIM_ORDER = ("last_actions", "recent", "would_merge", "reviews", "breakers", "repos")


def _lists(record: dict) -> list[tuple[dict, str]]:
    """Every (container, key) holding a trimmable list, top level and one level down."""
    found = []
    for name in _TRIM_ORDER:
        if isinstance(record.get(name), list):
            found.append((record, name))
        for sub in record.values():
            if isinstance(sub, dict) and isinstance(sub.get(name), list):
                found.append((sub, name))
    return found


def bounded(record: Any, limit: int = MAX_BYTES) -> Any:
    """``record`` shrunk to at most ``limit`` bytes of JSON.

    Lists are halved (oldest/last entries first) in a fixed order; when that is
    not enough the record is replaced by a minimal one that says it was cut."""
    if not isinstance(record, dict):
        return record
    if size_of(record) <= limit:
        return record
    out = json.loads(json.dumps(record, default=str))
    for _ in range(12):
        shrunk = False
        for container, name in _lists(out):
            items = container[name]
            if items:
                container[name] = items[: len(items) // 2]
                shrunk = True
        out["truncated"] = True
        if size_of(out) <= limit or not shrunk:
            break
    if size_of(out) <= limit:
        return out
    keep = {k: out.get(k) for k in ("v", "phase", "since", "tick", "stale_after_sec", "mode") if k in out}
    keep["truncated"] = True
    return keep


def clean_record(record: Any, limit: int = MAX_BYTES) -> dict | None:
    """A stored/served status record: sanitized, then bounded; None for a non-dict."""
    if not isinstance(record, dict):
        return None
    return bounded(sanitize(record), limit)


def bound_heartbeat_metadata(metadata: Any) -> Any:
    """The heartbeat metadata the bus stores: each live-status key cleaned and capped.

    Every other key passes through untouched (the worker build gate, cwd...)."""
    if not isinstance(metadata, dict) or not any(k in metadata for k in STATUS_KEYS):
        return metadata
    out = dict(metadata)
    for key in STATUS_KEYS:
        if key in out:
            out[key] = clean_record(out[key])
    return out


# ── reading: badges and staleness ─────────────────────────────────────────


def _num(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)) and math.isfinite(value):
        return float(value)
    try:
        got = float(str(value))
    except (TypeError, ValueError):
        return None
    return got if math.isfinite(got) else None


def _result_of(row: dict) -> dict:
    raw = row.get("result")
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except ValueError:
            raw = None
    return raw if isinstance(raw, dict) else {}


def needs_human(rows: list[dict]) -> dict[str, Any]:
    """Board rows whose ``result.doctor_next.owner`` is a person/orchestrator, counted per owner."""
    owners: dict[str, int] = {}
    for row in rows or []:
        if not isinstance(row, dict):
            continue
        nxt = _result_of(row).get("doctor_next")
        if isinstance(nxt, dict) and nxt.get("owner"):
            owner = clean_text(nxt.get("owner"), 24)
            owners[owner] = owners.get(owner, 0) + 1
    return {"operator": owners.get("operator", 0), "owners": owners}
