"""Doctor-owned strong reviews (operator 2026-11-02: "Why isn't the auto reviewer running").

Measured on the live board: a Hive review job's ``preferred_models`` is a
preference, not a pin, so a job asked for Muse ran on whichever worker was free
(qwen38, MiniMax-M3, deepseek-flash); MiniMax timed out on an exhausted Token
Plan; Muse answered prose and nothing repaired it; review jobs queued behind
coding jobs. So the doctor OWNS the strong review of a delivered row:

* it builds the prompt itself from the read-only git mirror (``git diff
  target...head``), bounded by an explicit policy: the whole diff when it fits,
  else per-file GROUPS that together cover every changed file (checked), else
  ``too_large`` -- a truncated diff is never reviewed, so never approved;
* it calls the reviewer model DIRECTLY over its HTTP API with a per-route
  PROFILE (``hive/core/review/profiles.json``: JSON enforcement, prefill,
  temperature, token cap, reasoning-text stripping, addendum, timeout, response
  cap) and the ONE versioned base prompt (``hive/core/review/system-prompt.txt``);
* a prose / invalid reply gets ONE repair call; anything still unparsable,
  empty, truncated or naming another head is never an approval;
* within ONE attempt it walks the ordered strong ladder (never the author's
  family, never a weak route, never a fixer's family) and moves to the next
  route at once on any error class (``route_breaker``), bounded by a route cap
  and a wall-clock budget;
* a route is used for strong reviews only after it passed the CONFORMANCE
  PROBE (``hive/core/review/conformance.json``: a planted defect it must find
  and a clean variant it must approve), re-run every 24 h, never in a dry run;
* concurrency (global and per route), the per-sweep start cap and a daily
  spend line bound the cost. A dry run makes zero model calls and zero writes.

The verdict is recorded ON THE ROW (``result.review_state.doctor_reviews``)
and read back by every consumer as a review child (:func:`virtual_children`),
so the closure, the grind and the merge-pass contract read it exactly as they
read a Hive review job -- with ``claimed_model`` = the model that ANSWERED.
"""

from __future__ import annotations

import fnmatch
import json
import logging
import os
import re
import subprocess
import threading
import time
import urllib.error
import urllib.request
import uuid
from collections.abc import Callable
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from hive import review_policy, review_queue, review_verdict
from hive.core import model_registry
from hive.workers import doctor_elastic
from hive.workers import route_breaker as rb
from hive.workers import route_health as rh

log = logging.getLogger("hive.doctor.review")

REVIEW_DIR = Path(__file__).resolve().parents[1] / "core" / "review"
PROFILES_PATH = REVIEW_DIR / "profiles.json"
CONFORMANCE_PATH = REVIEW_DIR / "conformance.json"


def _env_float(name: str, default: float) -> float:
    try:
        value = float(os.environ.get(name, "") or default)
    except ValueError:
        return default
    return value if value >= 0 else default


def _env_int(name: str, default: int) -> int:
    return int(_env_float(name, float(default)))


#: Doctor-owned reviews (and probes) running at once, across every route.
MAX_CONCURRENT = max(1, _env_int("HIVE_DOCTOR_REVIEW_MAX_CONCURRENT", 3))
#: Routes one review attempt may walk before it gives up for this sweep.
ATTEMPT_MAX_ROUTES = max(1, _env_int("HIVE_DOCTOR_REVIEW_ATTEMPT_ROUTES", 3))
#: Wall-clock budget of one attempt (all routes, all groups, repairs).
ATTEMPT_WALL_SEC = _env_float("HIVE_DOCTOR_REVIEW_ATTEMPT_WALL_SEC", 1500.0)
#: Diff bytes one review call may carry; a larger diff is split per file.
DIFF_CAP_BYTES = max(1000, _env_int("HIVE_DOCTOR_REVIEW_DIFF_CAP_BYTES", 120_000))
#: File groups one review may be split into before it is ``too_large``.
MAX_GROUPS = max(1, _env_int("HIVE_DOCTOR_REVIEW_MAX_GROUPS", 3))
MAX_FILES = max(1, _env_int("HIVE_DOCTOR_REVIEW_MAX_FILES", 200))
#: Chunked review (operator 2026-11-02, part B): a file over the per-call cap
#: is sliced at hunk, then line, boundaries into parts; ``0`` restores the
#: whole-file rule (a single file over the cap is ``too_large``).
CHUNKED = os.environ.get("HIVE_DOCTOR_REVIEW_CHUNKED", "1").strip().lower() not in ("0", "false", "no", "off")
#: Review calls (groups) one chunked review may make before it is ``split_required``.
CHUNK_MAX_GROUPS = max(1, _env_int("HIVE_DOCTOR_REVIEW_CHUNK_MAX_GROUPS", 8))
#: A diff larger than this is never reviewed in parts: ``split_required``.
HARD_CAP_BYTES = max(1000, _env_int("HIVE_DOCTOR_REVIEW_HARD_CAP_BYTES", 600_000))
#: Bumped when the diff plan can review more than before: a ``too_large``
#: record stamped with an older version is planned again (once).
DIFF_PLAN_VERSION = 2
#: ``DiffPlan.detail`` prefix of a diff no chunked plan may review.
SPLIT_REQUIRED = "split_required"
#: First line of a part that continues a hunk cut at a line boundary.
CONTINUED_MARK = "@@ (continued"
#: Daily spend ceiling (USD, from usage x profile price) for doctor-owned calls.
DAILY_BUDGET_USD = _env_float("HIVE_DOCTOR_REVIEW_DAILY_USD", 5.0)
#: A conformance result is trusted this long.
PROBE_TTL_SEC = _env_float("HIVE_DOCTOR_REVIEW_PROBE_TTL_SEC", 24 * 3600.0)
#: Reviews kept on the row (oldest dropped).
KEEP_REVIEWS = 6
#: Finished attempts held in memory until the row records them.
RESULT_TTL_SEC = 6 * 3600.0
#: Reviews waiting for a slot (deduped by row + head); a full queue caps the sweep.
QUEUE_MAX = max(1, _env_int("HIVE_DOCTOR_REVIEW_QUEUE_MAX", 32))
#: How long a Token Plan quota reading is trusted before it is asked again.
MINIMAX_QUOTA_TTL_SEC = _env_float("HIVE_DOCTOR_REVIEW_MINIMAX_QUOTA_TTL_SEC", 300.0)
#: A route still truncated after its length retry is reviewed again in smaller
#: groups (operator 2026-11-02); ``0`` turns the fallback off.
TRUNC_CHUNK = os.environ.get("HIVE_DOCTOR_REVIEW_TRUNC_CHUNK", "1").strip().lower() not in ("0", "false", "no", "off")
#: The smallest per-call cap the truncation fallback cuts a diff down to.
TRUNC_CHUNK_MIN_CAP_BYTES = max(1000, _env_int("HIVE_DOCTOR_REVIEW_TRUNC_MIN_CAP_BYTES", 8000))
#: The most a profile may raise one route's concurrency to (never above the
#: global slots). Live 2026-11-03: over 2 h the global cap was never full (max
#: 2 of 3) while ``meta-muse: busy 1/1`` held a review back 128 times.
ROUTE_CEILING = max(1, min(MAX_CONCURRENT, _env_int("HIVE_DOCTOR_REVIEW_ROUTE_MAX_CONCURRENT", 2)))


def max_concurrent() -> int:
    """Reviews in flight right now: ``MAX_CONCURRENT`` scaled by the backlog (doctor_elastic)."""
    return doctor_elastic.scaled(MAX_CONCURRENT, doctor_elastic.REVIEW_PER, doctor_elastic.REVIEW_CEIL)


def route_ceiling() -> int:
    """Per-route cap right now (also scaled), never above ``max_concurrent()``."""
    return max(1, min(max_concurrent(), doctor_elastic.scaled(ROUTE_CEILING, doctor_elastic.ROUTE_PER, doctor_elastic.ROUTE_CEIL)))


#: Probe every configured strong route whose conformance record is due, at
#: start and every sweep after (``0``: probe only when a row plans the route).
PROBE_SWEEP = os.environ.get("HIVE_DOCTOR_REVIEW_PROBE_SWEEP", "1").strip().lower() not in ("0", "false", "no", "off")

VERDICTS = ("approve", "request_changes", "blocked")
SEVERITIES = ("critical", "high", "medium", "low")
BLOCKING = ("critical", "high")
#: Strong families in preference order (the closure's order).
#: The operator's 2026-11-03 rotation, by family: meta, deepseek (off-peak), nvidia,
#: minimax, zhipu (Arcee), anthropic; Codex is the gated delegated rung.
#: 2026-11-24 (operator: "minimax and alibaba are the first in our escalation chain before APIs"; "we are escalating
#: to muse, which should not happen"): the PLANS lead (the minimax family, every alibaba-plan-* route by id), then the
#: metered APIs. Hosted Muse is never planned (``review_queue.never_reviews``); ``meta`` stays last only for the local
#: muse-glimmer. 2026-11-25: Muse Code (subscription CLI, family meta) joins the plans by route id. Supersedes the
#: 2026-11-03 rotation that led with meta.
FAMILY_ORDER = ("minimax", "deepseek", "nvidia", "openai", "xai", "zhipu", "opus", "anthropic", "meta")
PLAN_ROUTE_PREFIXES = ("alibaba-plan", "muse-code", "musecode")
#: Route kind of the Anthropic Messages API (not OpenAI-compatible).
ANTHROPIC_KIND = "anthropic"
#: An author named like an Anthropic model or agent (``claude-*``, an Opus or
#: Sonnet agent, a ``claude-code`` session) is the ``anthropic`` family, even
#: where the family table answers ``model:<name>`` for a bare agent name.
_ANTHROPIC_AUTHOR_RE = re.compile(r"(^|[^a-z])(claude|anthropic|opus|sonnet|haiku|fable)([^a-z]|$)", re.IGNORECASE)
#: Families that are never a reviewer, whatever a config says (MiMo authors only).
NEVER_REVIEW_FAMILIES = ("xiaomi",)

VERDICT_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["verdict", "reviewed_head", "findings"],
    "properties": {
        "verdict": {"type": "string", "enum": list(VERDICTS)},
        "reviewed_head": {"type": "string"},
        "findings": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["severity", "file", "line", "title", "body"],
                "properties": {
                    "severity": {"type": "string", "enum": list(SEVERITIES)},
                    "file": {"type": "string"},
                    "line": {"type": "integer"},
                    "title": {"type": "string"},
                    "body": {"type": "string"},
                },
            },
        },
    },
}

# Failure kinds that are about the reply, not the route.
PROSE_ONLY = "prose_only"
INVALID_JSON = "invalid_json"
TRUNCATED = "truncated"
TOO_LARGE = "too_large"
WRONG_HEAD = "wrong_head"
SUBSTITUTED = "substituted"
BLOCKED = "blocked"
EMPTY_DIFF = "empty_diff"
NO_DIFF = "diff_unavailable"
STALE_HEAD = "stale_head"
WALL_CLOCK = "wall_clock"
BUDGET = "budget"
REFUSAL = "refusal"


# ── profiles ────────────────────────────────────────────────────────────────


@dataclass
class Profile:
    name: str = "default"
    json_mode: str = "json_object"
    prefill: bool = False
    end_instruction: bool = True
    temperature: float = 0.0
    max_tokens: int = 4096
    strip: list[str] = field(default_factory=lambda: ["think", "fences", "leading_prose"])
    addendum: str = ""
    timeout_sec: float = 300.0
    max_response_bytes: int = 262144
    price_in_per_mtok: float = 0.0
    price_out_per_mtok: float = 0.0
    #: The model id sent on this route instead of the rung's own (data, not code).
    review_model: str = ""
    #: Tried only after every other eligible strong route.
    last_resort: bool = False
    #: Never a doctor reviewer on this route (operator 2026-11-03: EIH reviews
    #: only with Nemotron-ultra; its GLM and other models never).
    never_review: bool = False
    #: Order tier (higher = later): 1 last resort (EIH), 3 a metered reseller tried after everything else.
    tier: int = 0
    #: Per-route daily spend cap (USD) on top of the global one; 0 = none.
    daily_cap_usd: float = 0.0
    #: Price of cached prompt tokens (negative: same as ``price_in_per_mtok``).
    price_cached_in_per_mtok: float = -1.0
    #: Rolling success / hourly history kept (``route_health``); a failing route is demoted.
    track_health: bool = False
    #: Price of cache-write prompt tokens (negative: 1.25 x ``price_in_per_mtok``).
    price_cache_write_per_mtok: float = -1.0
    #: A quota reply on this route is a spent prepaid balance (``credit`` breaker).
    quota_is_credit: bool = False
    #: ``reasoning_effort`` sent with every call ("" = not sent: the provider default).
    reasoning_effort: str = ""
    #: A ``finish_reason=length`` reply is asked ONCE more with this token cap
    #: (0 = no larger budget: the old single repair call stands). Live
    #: 2026-11-03: the reasoning used the whole cap and the content was empty.
    length_retry_max_tokens: int = 0
    #: ``reasoning_effort`` for that one retry ("" = the profile's own).
    length_retry_reasoning_effort: str = ""
    #: Concurrent doctor reviews this route may run (0 = the fleet config's);
    #: raised only, never above ``ROUTE_CEILING``.
    max_concurrent: int = 0


_JSON_MODES = ("json_schema", "json_object", "guided_json", "none")
_DOC_CACHE: dict[str, Any] = {}


def load_profiles(path: str | Path | None = None) -> dict[str, Any]:
    key = str(path or PROFILES_PATH)
    if key not in _DOC_CACHE:
        doc = json.loads(Path(key).read_text(encoding="utf-8"))
        for prof in doc.get("profiles") or []:
            mode = str(prof.get("json_mode") or doc["defaults"]["json_mode"])
            if mode not in _JSON_MODES:
                raise ValueError(f"profile {prof.get('name')}: json_mode {mode!r} not in {_JSON_MODES}")
        doc["_dir"] = str(Path(key).parent)
        _DOC_CACHE[key] = doc
    return _DOC_CACHE[key]


def _matches(match: dict, route: dict) -> bool:
    for key, want in (match or {}).items():
        if key == "model_prefix":
            if not str(route.get("model") or "").lower().startswith(str(want).lower()):
                return False
        elif str(route.get({"route_id": "id"}.get(key, key)) or "").lower() != str(want).lower():
            return False
    return bool(match)


def profile_for(route: dict, doc: dict | None = None) -> Profile:
    """The FIRST profile whose ``match`` fits the route, over the defaults (data only)."""
    doc = doc or load_profiles()
    merged = dict(doc.get("defaults") or {})
    name = "default"
    for prof in doc.get("profiles") or []:
        if _matches(prof.get("match") or {}, route):
            merged.update({k: v for k, v in prof.items() if k not in ("match", "name")})
            name = str(prof.get("name") or "profile")
            break
    # The master model registry (hive/core/model-registry.toml) is the source of prices; the profile's own
    # figures are only the fallback for a model it does not list (operator 2026-11-03).
    priced = model_registry.price_for(str(route.get("model") or route.get("model_id") or ""))
    if priced is not None:
        merged["price_in_per_mtok"], merged["price_out_per_mtok"] = priced
    known = set(Profile.__dataclass_fields__)
    return Profile(name=name, **{k: v for k, v in merged.items() if k in known and k != "name"})


def base_prompt(doc: dict | None = None) -> str:
    doc = doc or load_profiles()
    return (Path(doc["_dir"]) / doc["base_prompt"]).read_text(encoding="utf-8").strip()


def system_prompt(profile: Profile, doc: dict | None = None) -> str:
    text = base_prompt(doc)
    return f"{text}\n\n{profile.addendum.strip()}" if profile.addendum.strip() else text


def _switch_on(source: Any, name: str, default: str = "0") -> bool:
    return str(source.get(name, default) if name else default).strip().lower() in ("1", "true", "yes", "on")


def extra_routes(doc: dict | None = None, env: dict | None = None) -> tuple[list[dict], dict[str, str]]:
    """The doctor-only review routes of ``profiles.json`` ``routes`` that are ENABLED, and every route's state.

    A route is enabled only while its switch (``enable_env``, unset reads
    ``enable_default``) is on AND its key env var holds a value; its own daily
    cap is ``daily_cap_usd`` unless ``cap_env`` names a valid override. The
    state map (``{id: "enabled" | "disabled: ..."}``) names env vars only."""
    doc = doc or load_profiles()
    source = os.environ if env is None else env
    enabled, status = [], {}
    for raw in doc.get("routes") or []:
        if not isinstance(raw, dict) or not raw.get("id"):
            continue
        rid = str(raw["id"])
        switch = str(raw.get("enable_env") or "")
        key_env = str(raw.get("api_key_env") or "")
        if switch and not _switch_on(source, switch, str(raw.get("enable_default") or "0")):
            status[rid] = f"disabled: {switch} is not 1"
            continue
        if not key_env or not str(source.get(key_env) or "").strip():
            status[rid] = f"disabled: {key_env or 'key env'} not set"
            continue
        cap = float(raw.get("daily_cap_usd") or 0.0)
        cap_env = str(raw.get("cap_env") or "")
        if cap_env and str(source.get(cap_env) or "").strip():
            try:
                got = float(source.get(cap_env))
                cap = got if got >= 0 else cap
            except (TypeError, ValueError):
                pass
        route = {
            k: v
            for k, v in raw.items()
            if not k.startswith("_") and k not in ("enable_env", "enable_default", "cap_env")
        }
        route.update({"daily_cap_usd": cap, "phases": ["review"], "doctor_route": True})
        enabled.append(route)
        status[rid] = f"enabled cap ${cap:.2f}"
    return enabled, status


def is_high_risk(files: list[str] | None, doc: dict | None = None, globs: list[str] | None = None) -> bool:
    """Whether any changed file matches the high-risk globs (deploy, persistence, security, doctor/merge-pass code)."""
    doc = doc or load_profiles()
    patterns = [str(g).lower() for g in (globs if globs is not None else doc.get("high_risk_globs") or []) if g]
    return any(fnmatch.fnmatch(str(f).lower(), g) for f in files or [] if f for g in patterns)


def row_files(row: dict) -> list[str]:
    """The files the row says it changed (``result.files_changed``), for decisions made before the diff is read."""
    res = row.get("result") if isinstance(row.get("result"), dict) else {}
    files = res.get("files_changed") if isinstance(res, dict) else None
    return [str(f) for f in files if f] if isinstance(files, list) else []


def anthropic_authored(row: dict | None, author: str = "") -> bool:
    """An Anthropic model or agent wrote the row: a ``claude-*`` / Opus / Sonnet author, or an ``opus/``-style branch."""
    if author and (review_queue.family_of(author) == "anthropic" or _ANTHROPIC_AUTHOR_RE.search(author)):
        return True
    branch = str((row or {}).get("head_branch") or "").strip().lower()
    return bool(branch) and bool(_ANTHROPIC_AUTHOR_RE.match(branch.split("/", 1)[0]))


def author_families(row: dict | None, author: str) -> set[str]:
    """Every family the row's author counts as (the table's, plus ``anthropic`` for an Anthropic agent)."""
    out = {review_queue.family_of(author)} if author else set()
    if anthropic_authored(row, author):
        out.add("anthropic")
    out.discard("")
    return out


# ── reply parsing ───────────────────────────────────────────────────────────

_THINK_RE = re.compile(r"<think>.*?</think>", re.DOTALL | re.IGNORECASE)
_FENCE_RE = re.compile(r"```(?:json)?\s*(.*?)```", re.DOTALL | re.IGNORECASE)


def extract_json(
    text: str, strip: list[str] | tuple[str, ...] = ("think", "fences", "leading_prose")
) -> tuple[Any, str]:
    """``(object, "")`` or ``(None, failure kind)`` from one reply.

    Strips what the profile says the route emits: ``<think>`` blocks (an
    unclosed one means the whole reply is reasoning), markdown fences and
    leading prose before the first ``{``. Never a partial object: a reply cut
    mid-object is ``invalid_json``."""
    body = str(text or "")
    if "think" in strip:
        body = _THINK_RE.sub("", body)
        if re.search(r"<think>", body, re.IGNORECASE):
            return None, PROSE_ONLY
    if "fences" in strip:
        fenced = _FENCE_RE.search(body)
        if fenced:
            body = fenced.group(1)
    body = body.strip()
    if not body:
        return None, PROSE_ONLY
    start = body.find("{")
    if start < 0:
        return None, PROSE_ONLY
    if start > 0 and "leading_prose" not in strip:
        return None, PROSE_ONLY
    try:
        obj, end = json.JSONDecoder().raw_decode(body[start:])
    except ValueError:
        return None, INVALID_JSON
    if body[start + end :].strip():
        # Codex round 3: text after the object ("...but the diff looked cut")
        # contaminates the verdict; it goes through repair, never counts as is.
        return None, INVALID_JSON
    if not isinstance(obj, dict):
        return None, INVALID_JSON
    return obj, ""


def validate_verdict(obj: Any, head: str) -> tuple[dict | None, str]:
    """The normalised verdict, or ``(None, kind)``. An approve with a blocking finding is invalid."""
    if not isinstance(obj, dict):
        return None, INVALID_JSON
    verdict = str(obj.get("verdict") or "").strip().lower().replace("-", "_")
    if verdict not in VERDICTS:
        return None, INVALID_JSON
    reviewed = str(obj.get("reviewed_head") or "").strip()
    if not reviewed or len(reviewed) < 7 or not review_verdict.same_sha(reviewed, head):
        return None, WRONG_HEAD
    raw = obj.get("findings")
    if not isinstance(raw, list):
        return None, INVALID_JSON
    findings = []
    for item in raw:
        if not isinstance(item, dict):
            return None, INVALID_JSON
        sev = str(item.get("severity") or "").strip().lower()
        line = item.get("line")
        if sev not in SEVERITIES or isinstance(line, bool) or not isinstance(line, int):
            return None, INVALID_JSON
        path = str(item.get("file") or "").strip()
        title = str(item.get("title") or "").strip()
        body = str(item.get("body") or "").strip()
        if not path or not (title or body):
            return None, INVALID_JSON
        findings.append({"severity": sev, "file": path, "line": line, "title": title, "body": body})
    if verdict == "approve" and any(f["severity"] in BLOCKING for f in findings):
        return None, INVALID_JSON  # self-contradictory: never read as an approval
    return {"verdict": verdict, "reviewed_head": head, "findings": findings}, ""


# ── one HTTP call ───────────────────────────────────────────────────────────


@dataclass
class Reply:
    ok: bool
    text: str = ""
    served_model: str = ""
    error: str = ""
    detail: str = ""
    latency: float = 0.0
    usage: dict = field(default_factory=dict)


def _response_format(profile: Profile, json_mode: str) -> dict[str, Any]:
    if json_mode == "json_object":
        return {"response_format": {"type": "json_object"}}
    if json_mode == "json_schema":
        return {
            "response_format": {
                "type": "json_schema",
                "json_schema": {"name": "review_verdict", "strict": True, "schema": VERDICT_SCHEMA},
            }
        }
    if json_mode == "guided_json":
        return {"guided_json": VERDICT_SCHEMA, "nvext": {"guided_json": VERDICT_SCHEMA}}
    return {}


def chat(
    route: dict,
    profile: Profile,
    messages: list[dict],
    *,
    urlopen: Callable[..., Any],
    clock: Callable[[], float],
    env: dict | None = None,
    json_mode: str | None = None,
) -> Reply:
    """One chat completion. Error classes come from :mod:`route_breaker`."""
    mode = profile.json_mode if json_mode is None else json_mode
    if str(route.get("kind") or "") == ANTHROPIC_KIND:
        return chat_anthropic(route, profile, messages, urlopen=urlopen, clock=clock, env=env, json_mode=mode)
    msgs = list(messages)
    if profile.prefill:
        msgs = [*msgs, {"role": "assistant", "content": "{"}]
    body = {
        "model": route["model"],
        "messages": msgs,
        "temperature": float(profile.temperature),
        "max_tokens": int(profile.max_tokens),
        "stream": False,
        **_response_format(profile, mode),
    }
    if float(profile.temperature) < 0:
        body.pop("temperature")  # a profile that must not send one (provider default)
    if str(profile.reasoning_effort or "").strip():
        body["reasoning_effort"] = str(profile.reasoning_effort).strip()
    headers = {"content-type": "application/json"}
    source = os.environ if env is None else env
    key_env = route.get("api_key_env")
    if key_env:
        key = str(source.get(key_env) or "").strip()
        if key:
            headers["authorization"] = f"Bearer {key}"
    req = urllib.request.Request(
        str(route["base_url"]).rstrip("/") + "/chat/completions",
        data=json.dumps(body).encode(),
        method="POST",
        headers=headers,
    )
    started = clock()
    try:
        from hive.core.alibaba_plan import guarded_read

        raw = guarded_read(req, urlopen=urlopen, timeout=float(profile.timeout_sec),
                           limit=int(profile.max_response_bytes) + 1, env=source)
    except urllib.error.HTTPError as exc:
        text = rb.http_error_body(exc)
        kind = rb.classify_http(exc.code, text)
        if kind == rb.QUOTA and profile.quota_is_credit:
            kind = rb.CREDIT
        if exc.code == 400 and mode != "none" and kind == rb.CONFIG:
            # The provider refused the JSON mode itself: one call without it.
            again = chat(route, profile, messages, urlopen=urlopen, clock=clock, env=env, json_mode="none")
            again.detail = (again.detail + " response_format_unsupported").strip()
            return again
        return Reply(False, error=kind, detail=f"HTTP {exc.code}", latency=clock() - started)
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        return Reply(False, error=rb.classify_exception(exc), detail=type(exc).__name__, latency=clock() - started)
    latency = clock() - started
    if isinstance(raw, str):
        raw = raw.encode()
    if len(raw) > int(profile.max_response_bytes):
        return Reply(False, error=TRUNCATED, detail="response over the size cap", latency=latency)
    try:
        payload = json.loads(raw)
        choice = (payload.get("choices") or [{}])[0]
        text = str((choice.get("message") or {}).get("content") or "")
        finish = str(choice.get("finish_reason") or "")
    except (ValueError, AttributeError, IndexError, TypeError):
        return Reply(False, error=rb.OVERLOADED, detail="unparsable body", latency=latency)
    if profile.prefill and not text.lstrip().startswith("{"):
        text = "{" + text
    served = str(payload.get("model") or "").strip()
    usage = payload.get("usage") if isinstance(payload.get("usage"), dict) else {}
    if finish == "length":
        return Reply(
            False,
            text=text,
            served_model=served,
            error=TRUNCATED,
            detail="finish_reason=length" + token_note(usage, profile),
            latency=latency,
            usage=usage,
        )
    return Reply(True, text=text, served_model=served, latency=latency, usage=usage)


def token_note(usage: Any, profile: Profile) -> str:
    """`` (8192 completion tokens of max_tokens 8192, 8190 reasoning)`` from a usage block ("" when absent)."""
    if not isinstance(usage, dict):
        return ""
    out = usage.get("completion_tokens", usage.get("output_tokens"))
    details = usage.get("completion_tokens_details")
    reasoning = details.get("reasoning_tokens") if isinstance(details, dict) else None
    if not isinstance(out, (int, float)) or isinstance(out, bool):
        return ""
    note = f" ({int(out)} completion tokens of max_tokens {int(profile.max_tokens)}"
    if isinstance(reasoning, (int, float)) and not isinstance(reasoning, bool):
        note += f", {int(reasoning)} reasoning"
    return note + ")"


def length_retry_profile(profile: Profile) -> Profile | None:
    """The profile for the ONE retry of a ``finish_reason=length`` reply, or None when it allows none."""
    import dataclasses

    bigger = int(profile.length_retry_max_tokens or 0) > int(profile.max_tokens)
    effort = str(profile.length_retry_reasoning_effort or "").strip()
    if not bigger and not effort:
        return None
    return dataclasses.replace(
        profile,
        max_tokens=int(profile.length_retry_max_tokens) if bigger else int(profile.max_tokens),
        reasoning_effort=effort or profile.reasoning_effort,
    )


def chat_anthropic(
    route: dict,
    profile: Profile,
    messages: list[dict],
    *,
    urlopen: Callable[..., Any],
    clock: Callable[[], float],
    env: dict | None = None,
    json_mode: str | None = None,
) -> Reply:
    """One Messages API call (``POST {base}/messages``): the same :class:`Reply` as :func:`chat`.

    The key goes in ``x-api-key`` from the route's key env var only, never
    logged. The reply is a list of content blocks: the TEXT blocks are joined
    (thinking blocks are not the verdict). ``stop_reason`` ``max_tokens`` is
    truncated, ``refusal`` is a refusal (never a verdict, never repaired)."""
    mode = profile.json_mode if json_mode is None else json_mode
    system = "\n\n".join(str(m.get("content") or "") for m in messages if m.get("role") == "system")
    msgs = [
        {"role": m["role"], "content": str(m.get("content") or "")}
        for m in messages
        if m.get("role") in ("user", "assistant")
    ]
    body: dict[str, Any] = {
        "model": route["model"],
        "max_tokens": int(profile.max_tokens),
        "system": system,
        "messages": msgs,
    }
    if float(profile.temperature) >= 0:
        body["temperature"] = float(profile.temperature)
    if mode == "json_schema":
        body["output_config"] = {"format": {"type": "json_schema", "schema": VERDICT_SCHEMA}}
    headers = {
        "content-type": "application/json",
        "anthropic-version": str(route.get("anthropic_version") or "2023-06-01"),
    }
    source = os.environ if env is None else env
    key_env = route.get("api_key_env")
    if key_env:
        key = str(source.get(key_env) or "").strip()
        if key:
            headers["x-api-key"] = key
    req = urllib.request.Request(
        str(route["base_url"]).rstrip("/") + "/messages",
        data=json.dumps(body).encode(),
        method="POST",
        headers=headers,
    )
    started = clock()
    try:
        with urlopen(req, timeout=float(profile.timeout_sec)) as resp:
            raw = resp.read(int(profile.max_response_bytes) + 1)
    except urllib.error.HTTPError as exc:
        kind = rb.classify_anthropic(exc.code, rb.http_error_body(exc))
        if exc.code == 400 and mode != "none" and kind == rb.CONFIG:
            again = chat_anthropic(route, profile, messages, urlopen=urlopen, clock=clock, env=env, json_mode="none")
            again.detail = (again.detail + " output_format_unsupported").strip()
            return again
        return Reply(False, error=kind, detail=f"HTTP {exc.code}", latency=clock() - started)
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        return Reply(False, error=rb.classify_exception(exc), detail=type(exc).__name__, latency=clock() - started)
    latency = clock() - started
    if isinstance(raw, str):
        raw = raw.encode()
    if len(raw) > int(profile.max_response_bytes):
        return Reply(False, error=TRUNCATED, detail="response over the size cap", latency=latency)
    try:
        payload = json.loads(raw)
        blocks = payload.get("content") or []
        text = "".join(str(b.get("text") or "") for b in blocks if isinstance(b, dict) and b.get("type") == "text")
        stop = str(payload.get("stop_reason") or "")
    except (ValueError, AttributeError, TypeError):
        return Reply(False, error=rb.OVERLOADED, detail="unparsable body", latency=latency)
    served = str(payload.get("model") or "").strip()
    usage = payload.get("usage") if isinstance(payload.get("usage"), dict) else {}
    if stop == "max_tokens":
        return Reply(
            False,
            text=text,
            served_model=served,
            error=TRUNCATED,
            detail="stop_reason=max_tokens",
            latency=latency,
            usage=usage,
        )
    if stop == "refusal":
        return Reply(
            False, served_model=served, error=REFUSAL, detail="stop_reason=refusal", latency=latency, usage=usage
        )
    return Reply(True, text=text, served_model=served, latency=latency, usage=usage)


def cost_of(usage: dict, profile: Profile) -> float:
    """USD of one call from its usage block x the profile's prices (cached prompt tokens at their own price).

    OpenAI-style ``prompt_tokens`` include cached tokens; a Messages API block
    (``input_tokens``) counts uncached input only, with cache reads and cache
    writes in their own fields."""
    cached_price = (
        float(profile.price_cached_in_per_mtok) if profile.price_cached_in_per_mtok >= 0 else profile.price_in_per_mtok
    )
    if isinstance(usage, dict) and "input_tokens" in usage and "prompt_tokens" not in usage:
        try:
            tin = max(float(usage.get("input_tokens") or 0), 0.0)
            read = max(float(usage.get("cache_read_input_tokens") or 0), 0.0)
            write = max(float(usage.get("cache_creation_input_tokens") or 0), 0.0)
            tout = max(float(usage.get("output_tokens") or 0), 0.0)
        except (TypeError, ValueError):
            return 0.0
        write_price = (
            float(profile.price_cache_write_per_mtok)
            if profile.price_cache_write_per_mtok >= 0
            else 1.25 * float(profile.price_in_per_mtok)
        )
        return (
            tin * float(profile.price_in_per_mtok)
            + read * cached_price
            + write * write_price
            + tout * float(profile.price_out_per_mtok)
        ) / 1e6
    try:
        tin = float(usage.get("prompt_tokens") or 0)
        tout = float(usage.get("completion_tokens") or 0)
        details = usage.get("prompt_tokens_details")
        cached = float(details.get("cached_tokens") or 0) if isinstance(details, dict) else 0.0
    except (TypeError, ValueError, AttributeError):
        return 0.0
    cached = min(max(cached, 0.0), tin)
    return (
        (tin - cached) * float(profile.price_in_per_mtok)
        + cached * cached_price
        + tout * float(profile.price_out_per_mtok)
    ) / 1e6


# ── one review on one route (with ONE repair) ───────────────────────────────


def review_on_route(
    route: dict,
    profile: Profile,
    user_prompt: str,
    head: str,
    *,
    urlopen: Callable[..., Any],
    clock: Callable[[], float],
    env: dict | None = None,
    doc: dict | None = None,
    spend: Callable[[float], None] | None = None,
    budget_ok: Callable[[], bool] | None = None,
) -> dict[str, Any]:
    """``{verdict | None, failure, served_model, latency, cost, repaired, detail}`` for one prompt.

    ``spend(cost)`` records each call's cost as soon as it returns, and
    ``budget_ok()`` is asked before the repair call (Codex round 3: a repair
    is a paid call too)."""
    doc = doc or load_profiles()
    messages = [{"role": "system", "content": system_prompt(profile, doc)}, {"role": "user", "content": user_prompt}]
    out: dict[str, Any] = {
        "verdict": None,
        "failure": "",
        "served_model": "",
        "latency": 0.0,
        "cost": 0.0,
        "repaired": False,
        "detail": "",
    }
    reply = chat(route, profile, messages, urlopen=urlopen, clock=clock, env=env)
    out["latency"] += reply.latency
    out["cost"] += cost_of(reply.usage, profile)
    if spend is not None:
        spend(cost_of(reply.usage, profile))
    out["served_model"] = reply.served_model
    out["detail"] = reply.detail
    if not reply.ok and reply.error != TRUNCATED:
        out["failure"] = reply.error
        return out
    retry_profile = length_retry_profile(profile) if reply.error == TRUNCATED else None
    if retry_profile is not None:
        # The cap ran out (live: the REASONING used it all and the content was
        # empty), so a repair under the same cap truncates again. ONE call with
        # the profile's larger budget instead; the daily cap is asked first.
        if budget_ok is not None and not budget_ok():
            out["failure"] = BUDGET
            out["detail"] = f"{reply.detail}; length retry not made: daily review budget spent"
            return out
        again = chat(route, retry_profile, messages, urlopen=urlopen, clock=clock, env=env)
        out["latency"] += again.latency
        out["cost"] += cost_of(again.usage, retry_profile)
        if spend is not None:
            spend(cost_of(again.usage, retry_profile))
        out["served_model"] = again.served_model or out["served_model"]
        out["length_retry"] = {
            "max_tokens": int(retry_profile.max_tokens),
            "reasoning_effort": retry_profile.reasoning_effort,
            "first": reply.detail,
        }
        if not again.ok:
            out["failure"] = again.error
            out["detail"] = f"{reply.detail}; length retry: {again.detail or again.error}"
            return out
        out["detail"] = ""
        reply, profile = again, retry_profile
    kind = reply.error
    if reply.ok:
        obj, kind = extract_json(reply.text, profile.strip)
        if obj is not None:
            verdict, kind = validate_verdict(obj, head)
            if verdict is not None:
                out["verdict"] = verdict
                return out
    if kind == WRONG_HEAD:
        out["failure"] = WRONG_HEAD  # a verdict about another commit is never repaired into this one
        return out
    # ONE repair call before the failure counts.
    first_kind = kind
    if budget_ok is not None and not budget_ok():
        out["failure"] = BUDGET
        out["detail"] = "repair not made: daily review budget spent"
        return out
    repair = [
        *messages,
        {"role": "assistant", "content": str(reply.text or "")[:20000]},
        {"role": "user", "content": str(doc.get("repair_instruction") or "Return only the JSON verdict.")},
    ]
    again = chat(route, profile, repair, urlopen=urlopen, clock=clock, env=env)
    out["latency"] += again.latency
    out["cost"] += cost_of(again.usage, profile)
    if spend is not None:
        spend(cost_of(again.usage, profile))
    out["repaired"] = True
    out["served_model"] = again.served_model or out["served_model"]
    if not again.ok:
        out["failure"] = again.error if again.error != TRUNCATED else TRUNCATED
        return out
    obj, kind = extract_json(again.text, profile.strip)
    if obj is None:
        out["failure"] = PROSE_ONLY if (kind == PROSE_ONLY and first_kind == PROSE_ONLY) else kind
        return out
    verdict, kind = validate_verdict(obj, head)
    if verdict is None:
        out["failure"] = kind
        return out
    out["verdict"] = verdict
    return out


# ── the diff ────────────────────────────────────────────────────────────────


@dataclass
class DiffPlan:
    files: list[str]
    groups: list[list[tuple[str, str]]]
    failure: str = ""
    detail: str = ""
    size: int = 0
    #: diff bytes per changed file (for the split proposal of a ``split_required`` row)
    sizes: dict[str, int] = field(default_factory=dict)


def _git(git_dir: str, *args: str, run=subprocess.run) -> tuple[int, str]:
    proc = run(["git", "-C", git_dir, *args], capture_output=True, text=True, timeout=120, check=False)
    return proc.returncode, proc.stdout


def _slice_file(path: str, text: str, cap: int) -> list[str] | None:
    """One file's diff cut into parts of at most ``cap`` bytes, or None when it cannot be.

    Each part repeats the file header (``diff --git``/``---``/``+++``), cuts
    only at hunk or line boundaries, and a part that continues a hunk starts
    with a ``CONTINUED_MARK`` line. No content line is dropped or repeated
    (checked). A single line over the budget is None (the caller refuses)."""
    lines = text.splitlines(keepends=True)
    first = next((k for k, line in enumerate(lines) if line.startswith("@@")), None)
    if first is None:
        return None
    header = "".join(lines[:first])
    budget = cap - len(header.encode()) - 120
    if budget <= 0:
        return None
    bodies: list[str] = []
    cur: list[str] = []
    used = 0
    for line in lines[first:]:
        n = len(line.encode())
        if n > budget:
            return None
        if cur and used + n > budget:
            bodies.append("".join(cur))
            cur, used = [], 0
        if not cur and not line.startswith("@@"):
            mark = f"{CONTINUED_MARK} from the previous part of {path}) @@\n"
            cur, used = [mark], len(mark.encode())
        cur.append(line)
        used += n
    if cur:
        bodies.append("".join(cur))
    body = "".join(lines[first:])
    rebuilt = "".join(
        "".join(ln for ln in b.splitlines(keepends=True) if not ln.startswith(CONTINUED_MARK)) for b in bodies
    )
    if rebuilt != body:  # never silently drop or repeat a line
        return None
    return [header + b for b in bodies]


def _part_path(label: str) -> str:
    return label.split(" [part ", 1)[0]


def diff_plan(
    git_dir: str,
    base: str,
    head: str,
    *,
    cap: int | None = None,
    max_groups: int | None = None,
    run=subprocess.run,
    chunked: bool | None = None,
    hard_cap: int | None = None,
) -> DiffPlan:
    """Split ``base...head`` into review groups that together cover EVERY changed file.

    One group when the whole diff fits under ``cap``; otherwise whole files are
    packed into groups. Chunked (the default, part B 2026-11-02): a file over
    the cap is sliced into parts (:func:`_slice_file`) and the parts are packed
    like files; ``max_groups`` defaults to ``CHUNK_MAX_GROUPS`` and a diff over
    ``hard_cap`` or needing more groups is ``too_large`` with a ``split_required``
    detail. Unchunked: a single file over the cap, more files than ``MAX_FILES``
    or more groups than ``max_groups`` is ``too_large``. No file is ever dropped
    (the union is checked) and no line is lost (each slice is checked)."""
    cap = DIFF_CAP_BYTES if cap is None else int(cap)
    chunked = CHUNKED if chunked is None else bool(chunked)
    if max_groups is None:
        max_groups = CHUNK_MAX_GROUPS if chunked else MAX_GROUPS
    max_groups = int(max_groups)
    hard_cap = HARD_CAP_BYTES if hard_cap is None else int(hard_cap)
    code, names = _git(git_dir, "diff", "--no-color", "--name-only", "-z", f"{base}...{head}", run=run)
    if code != 0:
        return DiffPlan([], [], NO_DIFF, f"git diff --name-only exit {code}")
    files = [n for n in names.split("\0") if n]
    if not files:
        return DiffPlan([], [], EMPTY_DIFF, "no changed files")
    if len(files) > MAX_FILES:
        return DiffPlan(files, [], TOO_LARGE, f"{SPLIT_REQUIRED}: {len(files)} files > {MAX_FILES}")
    texts: list[tuple[str, str]] = []
    for path in files:
        code, text = _git(git_dir, "diff", "--no-color", f"{base}...{head}", "--", f":(literal){path}", run=run)
        if code != 0:
            return DiffPlan(files, [], NO_DIFF, f"git diff exit {code} for {path}")
        texts.append((path, text))
    sizes = {p: len(t.encode()) for p, t in texts}
    size = sum(sizes.values())
    big = [p for p, _t in texts if sizes[p] > cap]
    if big and not chunked:
        return DiffPlan(files, [], TOO_LARGE, f"{big[0]} alone is over {cap} bytes", size, sizes)
    if chunked and size > hard_cap:
        return DiffPlan(files, [], TOO_LARGE, f"{SPLIT_REQUIRED}: {size} diff bytes > hard cap {hard_cap}", size, sizes)
    items: list[tuple[str, str]] = []
    for path, text in texts:
        if sizes[path] <= cap:
            items.append((path, text))
            continue
        parts = _slice_file(path, text, cap)
        if parts is None:
            return DiffPlan(files, [], TOO_LARGE, f"{path} has a line or header over {cap} bytes", size, sizes)
        items.extend((f"{path} [part {i}/{len(parts)}]", part) for i, part in enumerate(parts, start=1))
    groups: list[list[tuple[str, str]]] = [[]]
    used = 0
    for label, text in items:
        n = len(text.encode())
        if groups[-1] and used + n > cap:
            groups.append([])
            used = 0
        groups[-1].append((label, text))
        used += n
    if len(groups) > max_groups:
        word = f"{SPLIT_REQUIRED}: " if chunked else ""
        return DiffPlan(
            files, [], TOO_LARGE, f"{word}{size} bytes need {len(groups)} groups > {max_groups}", size, sizes
        )
    covered = {_part_path(p) for g in groups for p, _t in g}
    if covered != set(files):  # never silently drop a file
        return DiffPlan(files, [], NO_DIFF, "group cover check failed", size, sizes)
    return DiffPlan(files, groups, "", "", size, sizes)


def merge_verdicts(verdicts: list[dict]) -> dict:
    """One verdict from every group's: worst wins (every group must approve), all findings kept."""
    findings = [f for v in verdicts for f in v.get("findings") or []]
    word = "approve" if verdicts and all(v.get("verdict") == "approve" for v in verdicts) else "request_changes"
    return {"verdict": word, "findings": findings}


def user_prompt(
    row: dict,
    head: str,
    target: str,
    files: list[str],
    group: list[tuple[str, str]],
    index: int,
    total: int,
    doc: dict,
    profile: Profile,
) -> str:
    listed = "\n".join(f"- {f}" for f in files)
    mine = ", ".join(p for p, _t in group)
    diff = "".join(t if t.endswith("\n") else t + "\n" for _p, t in group)
    parts = [
        f"Repository: {row.get('repo') or row.get('project') or '?'}",
        f"Branch: {row.get('head_branch') or '?'} -> target {target or '?'}",
        f"Head sha (echo it as reviewed_head): {head}",
        f"All files changed by this head ({len(files)}):\n{listed}",
        f"This request covers file group {index} of {total}: {mine}",
        "Diff (git diff target...head):",
        diff,
    ]
    if profile.end_instruction:
        parts.append(str(doc.get("end_instruction") or "").replace("{head}", head))
    return "\n\n".join(parts)


# ── routes ──────────────────────────────────────────────────────────────────


@dataclass
class Plan:
    routes: list[dict] = field(default_factory=list)
    skipped: list[tuple[str, str]] = field(default_factory=list)
    #: strong cross-family routes configured for the row (whatever their state)
    configured: int = 0
    #: routes that would be eligible once their conformance probe passes
    probe_due: list[dict] = field(default_factory=list)
    #: eligible but at a concurrency/sweep cap: wait, do not park
    waiting: list[tuple[str, str]] = field(default_factory=list)
    #: eligible routes at their per-route cap: a queued review may still bind
    #: one of them when it frees before the review is dispatched
    busy: list[dict] = field(default_factory=list)
    earliest_reset: float | None = None
    #: configured strong routes skipped because their breaker or quota is open
    breaker_open: int = 0

    @property
    def all_open(self) -> bool:
        """Every configured strong cross-family route is breaker- or quota-open."""
        return self.configured > 0 and self.breaker_open >= self.configured

    def describe(self) -> str:
        use = ",".join(r["id"] for r in self.routes) or "-"
        skip = "; ".join(f"{rid}: {why}" for rid, why in [*self.skipped, *self.waiting]) or "-"
        return f"ladder={use} skipped=[{skip}]"


def _peak(now: float) -> bool:
    from hive.workers import doctor_models

    return doctor_models.deepseek_peak(now)


@dataclass
class Ticket:
    id: str
    row_id: str
    head: str
    started_at: float
    future: Future | None = None
    #: the ladder planned for the row (the dispatcher puts the route it binds first)
    routes: list[dict] = field(default_factory=list)
    row: dict = field(default_factory=dict)


class _Inline:
    """Executor that runs the task at once (tests, and a sync fallback)."""

    def submit(self, fn, *args, **kwargs):
        fut: Future = Future()
        try:
            fut.set_result(fn(*args, **kwargs))
        except BaseException as exc:  # noqa: BLE001
            fut.set_exception(exc)
        return fut


class DoctorReviewer:
    """Plans, runs and remembers doctor-owned reviews and conformance probes."""

    def __init__(
        self,
        *,
        routes: Callable[[dict], list[dict]],
        state: Any,
        breakers: rb.Breakers,
        mirror: Callable[[dict, str], str | None],
        urlopen: Callable[..., Any] | None = None,
        clock: Callable[[], float] | None = None,
        env: dict | None = None,
        executor: Any = None,
        profiles: dict | None = None,
        conformance: dict | None = None,
        target_of: Callable[[dict], str] | None = None,
        is_strong: Callable[..., bool] | None = None,
        quota_limited: Callable[[str], bool] | None = None,
        run=subprocess.run,
        on_complete: Callable[[str, str], bool] | None = None,
        health: rh.RouteHealth | None = None,
        billing_for_endpoint: Callable[[str], str | None] = review_policy.review_endpoint_billing,
    ):
        from hive.workers import doctor_remediation as dr

        self.routes_for = routes
        self.billing_for_endpoint = billing_for_endpoint
        self.state = state
        self.breakers = breakers
        self.mirror = mirror
        self.urlopen = urlopen or urllib.request.urlopen
        self.clock = clock or time.time
        self.env = env
        self.executor = (
            executor
            if executor is not None
            else ThreadPoolExecutor(max_workers=max(MAX_CONCURRENT, doctor_elastic.REVIEW_CEIL), thread_name_prefix="doctor-review")
        )
        self.doc = profiles or load_profiles()
        self.conformance = conformance or json.loads(CONFORMANCE_PATH.read_text(encoding="utf-8"))
        self.target_of = target_of or (lambda row: str(row.get("base_branch") or ""))
        self.is_strong = is_strong or dr.is_strong_reviewer
        self.quota_limited = quota_limited or (lambda name: dr.quota_limited(name))
        self.run = run
        self._lock = threading.RLock()
        self.tickets: dict[str, Ticket] = {}
        self.done: dict[str, tuple[float, dict]] = {}
        self.route_in_flight: dict[str, int] = {}
        self.probing: dict[str, Future] = {}
        self.starts_this_sweep = 0
        self.max_starts = max(MAX_CONCURRENT, doctor_elastic.REVIEW_CEIL)
        self.plans: dict[str, Plan] = {}
        #: Reviews planned by a sweep, waiting for a slot (the dispatcher drains it).
        self.queue: list[Ticket] = []
        #: ``on_complete(row_id, ticket_id) -> bool`` records a finished review
        #: on the row at once (True: nothing left to record for it).
        self.on_complete = on_complete
        self.unrecorded: set[str] = set()
        self.closing = False
        self.health = health or rh.RouteHealth(state, clock=self.clock)
        self._quota: dict[str, tuple[float, str, float | None]] = {}
        #: Every review route id a plan or the probe sweep has seen (the stats
        #: line names them all, not only the ones this sweep happened to plan).
        self.known_routes: dict[str, str] = {}

    # -- sweep bookkeeping -------------------------------------------------
    def begin_sweep(self, max_starts: int | None = None) -> None:
        with self._lock:
            self.starts_this_sweep = 0
            self.plans = {}
            if max_starts is not None:
                self.max_starts = int(max_starts)
            now = self.clock()
            self.done = {k: v for k, v in self.done.items() if now - v[0] < RESULT_TTL_SEC}
            self.tickets = {
                k: t for k, t in self.tickets.items() if now - t.started_at < RESULT_TTL_SEC or k not in self.done
            }
            self.unrecorded &= set(self.done)

    def in_flight(self) -> int:
        with self._lock:
            # A ticket in ``done`` has given its slot back even while its future
            # is still resolving (the dispatcher runs from inside that task).
            return sum(
                1
                for k, t in self.tickets.items()
                if t.future is not None and not t.future.done() and k not in self.done
            ) + sum(1 for f in self.probing.values() if not f.done())

    # -- spend ---------------------------------------------------------------
    def _spend_key(self, now: float) -> str:
        return "doctor_review:spend:" + time.strftime("%Y-%m-%d", time.gmtime(now))

    def spent_today(self, now: float | None = None) -> float:
        raw = (
            self.state.value(self._spend_key(self.clock() if now is None else now))
            if hasattr(self.state, "value")
            else None
        )
        return float(raw.get("usd") or 0.0) if isinstance(raw, dict) else 0.0

    def route_spent_today(self, route_id: str, now: float | None = None) -> float:
        raw = (
            self.state.value(self._spend_key(self.clock() if now is None else now))
            if hasattr(self.state, "value")
            else None
        )
        routes = raw.get("routes") if isinstance(raw, dict) else None
        got = routes.get(route_id) if isinstance(routes, dict) else None
        return float(got.get("usd") or 0.0) if isinstance(got, dict) else 0.0

    def _spend(self, usd: float, calls: int = 1) -> None:
        if usd <= 0 and calls <= 0:
            return
        now = self.clock()
        with self._lock:
            key = self._spend_key(now)
            raw = self.state.value(key) if hasattr(self.state, "value") else None
            rec = dict(raw) if isinstance(raw, dict) else {}
            rec.update(
                {
                    "usd": round(float(rec.get("usd") or 0.0) + float(usd), 6),
                    "calls": int(rec.get("calls") or 0) + calls,
                }
            )
            if hasattr(self.state, "set_value"):
                self.state.set_value(key, rec, ttl=3 * 86400.0)

    def _spend_route(self, route_id: str, usd: float) -> None:
        """The route's own share of today's spend (ACTUAL cost: usage x the profile prices)."""
        now = self.clock()
        with self._lock:
            key = self._spend_key(now)
            raw = self.state.value(key) if hasattr(self.state, "value") else None
            rec = dict(raw) if isinstance(raw, dict) else {"usd": 0.0, "calls": 0}
            routes = dict(rec.get("routes") or {}) if isinstance(rec.get("routes"), dict) else {}
            mine = routes.get(route_id) if isinstance(routes.get(route_id), dict) else {}
            routes[route_id] = {
                "usd": round(float(mine.get("usd") or 0.0) + float(usd), 6),
                "calls": int(mine.get("calls") or 0) + 1,
            }
            rec["routes"] = routes
            if hasattr(self.state, "set_value"):
                self.state.set_value(key, rec, ttl=3 * 86400.0)

    def _spend_on(self, route_id: str, usd: float) -> None:
        """One call's cost: today's total, then the route's own share."""
        self._spend(usd)
        self._spend_route(route_id, usd)

    def extra_routes(self) -> tuple[list[dict], dict[str, str]]:
        return extra_routes(self.doc, self.env)

    def daily_budget(self) -> float:
        """The overall daily cap: ``HIVE_DOCTOR_REVIEW_DAILY_USD``, raised by each ENABLED route that adds its own cap."""
        enabled, _status = self.extra_routes()
        return DAILY_BUDGET_USD + sum(float(r.get("daily_cap_usd") or 0) for r in enabled if r.get("adds_to_daily_cap"))

    def _route_cap(self, route_id: str, profile: Profile) -> float:
        """A route's own daily cap: the doctor route's (config + env), else the profile's."""
        for route in self.extra_routes()[0]:
            if str(route.get("id")) == route_id:
                return float(route.get("daily_cap_usd") or 0.0)
        return float(profile.daily_cap_usd)

    def _route_budget_reason(self, route: dict) -> str:
        if not review_policy.paid_review.admission_enabled():
            return ""
        billing = self.billing_for_endpoint(route.get("base_url") or "")
        return review_policy.automatic_review_budget_reason(billing)

    def _budget_ok(self, profile: Profile, route_id: str = "") -> bool:
        """A paid profile may call only while today's spend is under the global cap AND its route's cap (a free one always)."""
        if profile.price_in_per_mtok <= 0 and profile.price_out_per_mtok <= 0:
            return True
        if self.spent_today() >= self.daily_budget():
            return False
        cap = self._route_cap(route_id, profile) if route_id else 0.0
        return not (route_id and cap > 0 and self.route_spent_today(route_id) >= cap)

    # -- conformance probe ---------------------------------------------------
    def _probe_key(self, route_id: str, model: str = "") -> str:
        """One record per route AND model (a route serves two Muse tiers); the bare key is the latest, for stats."""
        return f"doctor_review:probe:{route_id}" + (f":{model}" if model else "")

    def probe_record(self, route_id: str, model: str = "") -> dict:
        raw = self.state.value(self._probe_key(route_id, model)) if hasattr(self.state, "value") else None
        return dict(raw) if isinstance(raw, dict) else {}

    def probe_status(self, route: dict, now: float) -> tuple[str, str]:
        """``("pass"|"fail"|"due", reason)``; a record for another model or prompt version is due."""
        rec = self.probe_record(route["id"], route["model"])
        if not rec or now - float(rec.get("at") or 0) >= PROBE_TTL_SEC:
            return "due", "conformance probe due"
        if rec.get("model") != route["model"] or rec.get("version") != self._probe_version():
            return "due", "conformance probe due (model or prompt changed)"
        if rec.get("passed"):
            return "pass", ""
        return "fail", f"conformance failed: {rec.get('kind') or '?'} at {rb.iso(rec.get('at'))}"

    def _probe_version(self) -> str:
        return f"{self.doc.get('version')}/{self.conformance.get('version')}"

    def run_probe(self, route: dict) -> dict:
        """Planted defect must be found, clean variant approved, both valid JSON (2 calls + repairs)."""
        profile = profile_for(route, self.doc)
        head = str(self.conformance["head"])
        planted = self.conformance["planted"]
        total_latency = 0.0
        served = ""
        result: dict[str, Any] = {
            "passed": False,
            "kind": "",
            "model": route["model"],
            "version": self._probe_version(),
        }
        for variant, want in (("defect", "request_changes"), ("clean", "approve")):
            if reason := self._route_budget_reason(route):
                return {**result, "kind": BUDGET, "detail": reason}
            if not self._budget_ok(profile, route["id"]):
                result["kind"] = BUDGET  # re-checked before each variant (Codex round 4)
                break
            prompt = user_prompt(
                {"repo": "conformance", "head_branch": "probe"},
                head,
                "main",
                [planted["file"]],
                [(planted["file"], self.conformance[variant])],
                1,
                1,
                self.doc,
                profile,
            )
            got = review_on_route(
                route,
                profile,
                prompt,
                head,
                urlopen=self.urlopen,
                clock=self.clock,
                env=self.env,
                doc=self.doc,
                spend=lambda usd, rid=route["id"]: self._spend_on(rid, usd),
                budget_ok=lambda: not self._route_budget_reason(route) and self._budget_ok(profile, route["id"]),
            )
            total_latency += float(got["latency"])
            if profile.track_health:
                self.health.record(route["id"], got["failure"] not in rb.ROUTE_CLASSES, float(got["latency"]))
            served = got["served_model"] or served
            if got["verdict"] is None:
                result["kind"] = got["failure"] or INVALID_JSON
                self._route_outcome(route, result["kind"])
                break
            verdict = got["verdict"]
            if variant == "defect":
                hit = any(
                    f["file"].endswith(planted["file"])
                    and abs(int(f["line"]) - int(planted["line"])) <= int(planted.get("line_slack", 3))
                    for f in verdict["findings"]
                )
                if verdict["verdict"] != want or not hit:
                    result["kind"] = "missed_planted_defect"
                    break
            elif verdict["verdict"] != want:
                result["kind"] = "rejected_clean_variant"
                break
        else:
            result["passed"] = True
            self.breakers.success(route["id"])
        result.update({"latency": round(total_latency, 2), "served_model": served, "at": self.clock()})
        if result["passed"] or result["kind"] not in (*rb.ROUTE_CLASSES, BUDGET):
            # A route-health failure (timeout, quota, ...) is the breaker's;
            # only a CONTENT result is recorded as the route's conformance.
            for key in (self._probe_key(route["id"], route["model"]), self._probe_key(route["id"])):
                self.state.set_value(key, result, ttl=PROBE_TTL_SEC * 7)
        log.info(
            "doctor.review probe route=%s passed=%s kind=%s latency=%.1fs",
            route["id"],
            result["passed"],
            result["kind"],
            total_latency,
        )
        return result

    # -- planning ------------------------------------------------------------
    @staticmethod
    def _alt_models(route: dict) -> list[str]:
        models = route.get("models") if isinstance(route.get("models"), dict) else {}
        return [str(m) for m in (models.get("small"), models.get("high_risk")) if m and m != route.get("model")]

    def _select_model(self, route: dict, diff: DiffPlan, now: float) -> str:
        """The model a doctor route reviews THIS diff with: ``high_risk`` for a high-risk file,
        ``small`` under ``small_diff_bytes``, else its default; an alternative is used only once
        it is strong and passed its own conformance probe (never by default)."""
        models = route.get("models") if isinstance(route.get("models"), dict) else {}
        if is_high_risk(diff.files, self.doc):
            want = str(models.get("high_risk") or "")
        elif diff.size and diff.size <= int(route.get("small_diff_bytes") or 0):
            want = str(models.get("small") or "")
        else:
            want = ""
        default = str(route.get("default_model") or route["model"])
        if (
            want
            and want != default
            and self.is_strong(want)
            and self.probe_status({**route, "model": want}, now)[0] == "pass"
        ):
            return want
        return default

    def _strong_for(self, model: str, row: dict) -> bool:
        """Whether ``model`` is a strong reviewer for THIS row (2026-11-24).

        The strength floors judge a model against the work in hand, and an Alibaba-family model is strong only for
        a row (``is_strong_reviewer`` answers ``job is not None``). Asked without the row, the Alibaba plan routes
        were skipped as "not strong" before any ordering applied, so a full local ladder never reached the plans.
        A single-argument predicate (a test double, a probe caller) is asked the old way."""
        try:
            return bool(self.is_strong(model, job=row))
        except TypeError:
            return bool(self.is_strong(model))

    def _route_model(self, route: dict, row: dict) -> dict:
        from hive.workers import doctor_models

        model = str(route.get("model") or route.get("model_id") or "")
        family = str(route.get("family") or review_queue.family_of(model) or "")
        if family == "meta":
            model = doctor_models.muse_model_for_repo(str(row.get("repo") or row.get("project") or ""))
        out = {**route, "model": model, "family": family}
        prof = profile_for(out, self.doc)
        if int(prof.max_concurrent or 0) > 0:
            # Raised only (the fleet's own higher value stands), never above
            # the ceiling; the daily spend line still bounds a paid route.
            fleet_cap = max(1, int(out.get("max_concurrent") or 1))
            out["max_concurrent"] = max(fleet_cap, min(int(prof.max_concurrent), route_ceiling()))
        swap = prof.review_model
        if swap:
            # The profile names the model this route reviews with (data: the
            # cheaper plan tier, never the Token-Plan-hungry classic one).
            out["model"] = swap
            if review_queue.family_of(swap) != family:
                out["family"] = review_queue.family_of(swap)
        return out

    def minimax_state(self, route: dict, now: float) -> tuple[str, float | None]:
        """The Token Plan quota guard's reading for ``route`` (cached ``MINIMAX_QUOTA_TTL_SEC``)."""
        rid = str(route.get("id") or "")
        with self._lock:
            cached = self._quota.get(rid)
            if cached and now - cached[0] < MINIMAX_QUOTA_TTL_SEC:
                return cached[1], cached[2]
        source = os.environ if self.env is None else self.env
        key = str(source.get(route.get("api_key_env") or "") or "").strip()
        got = rb.minimax_quota(self.urlopen, key, base_url=str(route.get("base_url") or "https://api.minimax.io/v1"))
        with self._lock:
            self._quota[rid] = (now, got[0], got[1])
        return got

    def plan(
        self,
        row: dict,
        *,
        author: str,
        fixers: list[str] | None = None,
        now: float | None = None,
        budget_ok: bool = True,
        failed: dict[str, str] | None = None,
        burned: dict[str, str] | None = None,
    ) -> Plan:
        """The row's ladder. ``failed`` maps route ids that already failed on
        THIS head to their failure: they stay eligible but sort after every
        route not yet tried on it (the ladder moves to the next family).
        ``burned`` maps the families that answered UNSATISFACTORILY on this
        head (truncated, empty, prose, 5xx, timeout...): never asked again on
        it (operator 2026-11-03), so the next eligible family goes at once."""
        now = self.clock() if now is None else float(now)
        failed = dict(failed or {})
        burned = dict(burned or {})
        authors = author_families(row, author)
        fixer_families = {review_queue.family_of(m) for m in fixers or [] if m} - {""}
        plan = Plan()
        source = os.environ if self.env is None else self.env
        candidates = []
        fleet = [dict(r) for r in self.routes_for(row) or []]
        # Doctor-only routes (profiles.json ``routes``): present only while enabled.
        doctor_only = [r for r in self.extra_routes()[0] if str(r["id"]) not in {str(f.get("id")) for f in fleet}]
        high_risk = is_high_risk(row_files(row), self.doc)
        for raw in [*fleet, *doctor_only]:
            if "review" not in (raw.get("phases") or ["review"]):
                continue
            route = self._route_model(raw, row)
            rid = str(route.get("id") or route["model"])
            route["id"] = rid
            self.known_routes.setdefault(rid, route["model"])
            if rid in failed:
                route["failed_on_head"] = failed[rid]
            if route["family"] in NEVER_REVIEW_FAMILIES:
                plan.skipped.append((rid, f"family {route['family']} is never a reviewer"))
                continue
            from hive import review_queue as _rq

            if _rq.never_reviews(route.get("model"), rid):
                plan.skipped.append((rid, f"{route.get('model')} on {rid} is a hosted Muse tier, never a reviewer"))
                continue
            if profile_for(route, self.doc).never_review:
                plan.skipped.append((rid, f"{route['model']} on {rid} is never a reviewer"))
                continue
            if not self._strong_for(route["model"], row):
                if route.get("api_key_env"):
                    # A provider route the merge-pass quorum would not count:
                    # its approve could never merge, so it is not asked.
                    plan.skipped.append((rid, f"{route['model']} is not strong in the merge-pass quorum"))
                continue  # weak local routes are not reviewers here (never listed)
            if not authors:
                plan.skipped.append((rid, "author family unknown: non-author cannot be proven"))
                continue
            if route["family"] in authors:
                plan.skipped.append((rid, f"author family {route['family']}"))
                continue
            plan.configured += 1
            if route["family"] in fixer_families:
                plan.skipped.append((rid, f"fixer family {route['family']}"))
                continue
            if route["family"] in burned:
                plan.skipped.append((rid, f"family {route['family']} failed on this head: {burned[route['family']]}"))
                continue
            if not route.get("base_url"):
                plan.skipped.append((rid, "no address configured"))
                continue
            if reason := self._route_budget_reason(route):
                plan.waiting.append((rid, reason))
                continue
            key_env = route.get("api_key_env")
            if key_env and not str(source.get(key_env) or "").strip():
                plan.skipped.append((rid, f"key env {key_env} not set"))
                continue
            allowed, why, until = self.breakers.check(rid, key_env=key_env, take_probe=False)
            if not allowed:
                plan.skipped.append((rid, why))
                plan.breaker_open += 1
                if until and (plan.earliest_reset is None or until < plan.earliest_reset):
                    plan.earliest_reset = until
                continue
            if any(self.quota_limited(n) for n in (rid, route["model"])):
                plan.skipped.append((rid, "quota wall remembered from the fleet"))
                plan.breaker_open += 1
                continue
            if route.get("quota_guard") == "minimax":
                quota, reset = self.minimax_state(route, now)
                if quota != "usable":
                    plan.breaker_open += 1
                    plan.skipped.append((rid, f"minimax quota {quota}" + (f" until {rb.iso(reset)}" if reset else "")))
                    if reset and (plan.earliest_reset is None or reset < plan.earliest_reset):
                        plan.earliest_reset = reset
                    continue
            status, why = self.probe_status(route, now)
            if status == "fail":
                plan.skipped.append((rid, why))
                continue
            if status == "due":
                plan.probe_due.append(route)
                plan.waiting.append((rid, why))
                continue
            # The route's other models (small diff / high-risk) are probed on
            # their own once its default model passed; until they pass, the
            # default model reviews.
            for alt in self._alt_models(route):
                variant = {**route, "model": alt}
                if self._strong_for(alt, row) and self.probe_status(variant, now)[0] == "due":
                    plan.probe_due.append(variant)
            prof = profile_for(route, self.doc)
            if not budget_ok and (route.get("paid") or prof.price_in_per_mtok > 0):
                plan.waiting.append((rid, f"daily review budget ${self.daily_budget():.2f} spent"))
                continue
            route_cap = self._route_cap(rid, prof)
            if route_cap > 0 and self.route_spent_today(rid, now) >= route_cap:
                plan.waiting.append((rid, f"route daily cap ${route_cap:.2f} spent"))
                continue
            if high_risk and route.get("high_risk_first"):
                route["high_risk"] = True  # the high-risk rule: this route goes first
            if profile_for(route, self.doc).track_health and self.health.is_demoted(rid):
                # Measured: under half of its last calls succeeded. Probe only:
                # one trial call at a time until one succeeds.
                if not self.health.trial_allowed(rid, now=now):
                    plan.waiting.append((rid, "probe only: rolling success under 50%, trial pending"))
                    continue
                route["trial"] = True
            cap = max(1, int(route.get("max_concurrent") or 1))
            if self.route_in_flight.get(rid, 0) >= cap:
                plan.waiting.append((rid, f"busy {self.route_in_flight.get(rid, 0)}/{cap}"))
                plan.busy.append(route)
                continue
            candidates.append(route)

        plan.routes = sorted(candidates, key=lambda r: self._order_key(r, now))[:ATTEMPT_MAX_ROUTES]
        return plan

    def _order_key(self, route: dict, now: float) -> tuple:
        """Tier, then LOAD (spread by in-flight share of the route's cap), then the measured prior.

        Tier 0: every strong route; 1: a last-resort (EIH) route or a demoted
        route's trial; 2: DeepSeek inside its 2x peak window; 3: a metered
        reseller (profile ``tier``). The hourly prior only orders; it never
        makes a route ineligible."""
        family = route["family"]
        prof = profile_for(route, self.doc)
        rank = FAMILY_ORDER.index(family) if family in FAMILY_ORDER else len(FAMILY_ORDER)
        if str(route.get("id") or "").lower().startswith(PLAN_ROUTE_PREFIXES):
            rank = -1  # a plan route (Alibaba, Muse Code) leads the hosted routes, whatever family its model is
        from hive import review_queue as _rq

        is_plan = str(route.get("id") or "").lower().startswith(PLAN_ROUTE_PREFIXES)
        if family == "meta" and not is_plan and not _rq.never_reviews(route.get("model"), route.get("id")):
            # the LOCAL muse-glimmer (cerberus) is the one meta route that reviews: local first, before the plans
            rank = -2
        tier = max(
            int(prof.tier),
            2 if family == "deepseek" and _peak(now) else 0,
            1 if (prof.last_resort or route.get("trial")) else 0,
        )
        if route.get("high_risk"):
            tier = -1  # a high-risk row: the route that may go first does
        cap = max(1, int(route.get("max_concurrent") or 1))
        load = self.route_in_flight.get(route["id"], 0) / cap
        prior = -self.health.prior(route["id"], now=now) if prof.track_health else 0.0
        # A route that already failed on this head goes after every untried one
        # (live 2026-11-03: three rows re-asked Muse after each truncation).
        # The family order before the hourly prior: the prior orders routes of
        # one family, never Nemotron ahead of Muse (operator 2026-11-03 order).
        billing = self.billing_for_endpoint(route.get("base_url") or "") if review_policy.paid_review.admission_enabled() else None
        return (
            1 if route.get("failed_on_head") else 0,
            review_policy.REVIEW_BILLING_RANK.get(billing, 3),
            tier,
            load,
            rank,
            prior,
        )

    def probe_sweep(self, *, dry_run: bool = False, now: float | None = None) -> list[str]:
        """Start the conformance probe of every configured strong route that is due.

        Not tied to a row: a route no row has planned yet (a new key, a strong
        list that just grew) is still probed, at start and on every sweep after
        (a record is due again after ``PROBE_TTL_SEC``). Same rules as a row's
        plan for what may be called: never a never-reviewer family, only a
        strong model, a key and an address, a closed breaker, no remembered
        quota wall, the provider quota guard, the spend caps (``start_probes``)
        and the global concurrency cap. Never in a dry run."""
        if not PROBE_SWEEP or dry_run or self.closing:
            return []
        now = self.clock() if now is None else float(now)
        source = os.environ if self.env is None else self.env
        try:
            fleet = [dict(r) for r in self.routes_for({}) or []]
        except Exception as exc:  # noqa: BLE001 -- an unreadable route list probes nothing
            log.warning("doctor.review probe sweep: route list failed: %s", exc)
            fleet = []
        doctor_only = [r for r in self.extra_routes()[0] if str(r["id"]) not in {str(f.get("id")) for f in fleet}]
        due = Plan()
        for raw in [*fleet, *doctor_only]:
            if "review" not in (raw.get("phases") or ["review"]):
                continue
            route = self._route_model(raw, {})
            rid = str(route.get("id") or route["model"])
            route["id"] = rid
            if (
                route["family"] in NEVER_REVIEW_FAMILIES
                or profile_for(route, self.doc).never_review
                or not self.is_strong(route["model"])
            ):
                continue
            self.known_routes.setdefault(rid, route["model"])
            key_env = route.get("api_key_env")
            if not route.get("base_url") or (key_env and not str(source.get(key_env) or "").strip()):
                continue
            if self._route_budget_reason(route):
                continue
            if not self.breakers.check(rid, key_env=key_env, take_probe=False)[0]:
                continue
            if any(self.quota_limited(n) for n in (rid, route["model"])):
                continue
            if route.get("quota_guard") == "minimax" and self.minimax_state(route, now)[0] != "usable":
                continue
            if self.probe_status(route, now)[0] == "due":
                due.probe_due.append(route)
        return self.start_probes(due, dry_run=dry_run)

    def start_probes(self, plan: Plan, *, dry_run: bool) -> list[str]:
        """Start the due probes (never in a dry run); counted in the sweep's starts and the budget."""
        started = []
        if dry_run:
            return started
        for route in plan.probe_due:
            if self._route_budget_reason(route):
                continue
            if not self._budget_ok(profile_for(route, self.doc), route["id"]):
                continue  # a probe is paid work too (Codex round 2)
            slot = f"{route['id']}:{route['model']}"  # one probe per route AND model
            with self._lock:
                fut = self.probing.get(slot)
                if fut is not None and not fut.done():
                    continue
                if self.in_flight() >= max_concurrent() or self.starts_this_sweep >= self.max_starts:
                    break
                self.starts_this_sweep += 1
                self.probing[slot] = self.executor.submit(self._safe_probe, route)
                started.append(route["id"])
        return started

    def _safe_probe(self, route: dict) -> dict:
        try:
            return self.run_probe(route)
        except Exception as exc:  # noqa: BLE001 -- a crashed probe never takes the sweep down
            log.error("doctor.review probe crashed route=%s: %s", route.get("id"), exc)
            return {"passed": False, "kind": "crashed"}

    def can_start(self) -> bool:
        """Whether this sweep may still ENQUEUE a review (the dispatcher starts it when a slot frees)."""
        with self._lock:
            return not self.closing and self.starts_this_sweep < self.max_starts and len(self.queue) < QUEUE_MAX

    # -- the dispatcher ------------------------------------------------------
    def start(self, row: dict, plan: Plan, *, now: float | None = None) -> str:
        """Enqueue the row's review and dispatch what fits (``""`` when the queue is full or closing)."""
        return self.enqueue(row, plan, now=now)

    def enqueue(self, row: dict, plan: Plan, *, now: float | None = None) -> str:
        """Queue ONE review per row and head (deduped); a queued review of an older head is dropped."""
        from hive.workers import doctor_remediation as dr

        now = self.clock() if now is None else float(now)
        head = dr.delivered_head(row)
        row_id = str(row.get("id") or "")
        with self._lock:
            if self.closing:
                return ""
            for ticket in self.tickets.values():
                if (
                    ticket.row_id == row_id
                    and ticket.id not in self.done
                    and review_verdict.same_sha(ticket.head, head)
                ):
                    return ticket.id  # this head is already queued or running: never a second call
            for ticket in [t for t in self.queue if t.row_id == row_id]:
                self.queue.remove(ticket)  # an older head of this row: never reviewed now
                self.tickets.pop(ticket.id, None)
            if len(self.queue) >= QUEUE_MAX:
                return ""
            tid = "doctor-review:" + uuid.uuid4().hex
            ladder = [*plan.routes, *(r for r in plan.busy if r["id"] not in {x["id"] for x in plan.routes})]
            ticket = Ticket(tid, row_id, head, now, routes=[dict(r) for r in ladder], row=dict(row))
            self.starts_this_sweep += 1
            self.tickets[tid] = ticket
            self.queue.append(ticket)
        self.pump()
        return tid

    def _slot_free(self, route: dict) -> bool:
        return self.route_in_flight.get(route["id"], 0) < max(1, int(route.get("max_concurrent") or 1))

    def pump(self) -> int:
        """Start queued reviews while the global cap and a route of their ladder have a free slot.

        Called on enqueue, when a review finishes (so a freed slot is filled
        between sweeps) and at the start of a sweep. Each decision is made
        under the lock; the call itself runs on the executor."""
        started = 0
        while True:
            with self._lock:
                if self.closing or not self.queue or self.in_flight() >= max_concurrent():
                    return started
                now = self.clock()
                chosen = None
                for ticket in self.queue:  # oldest first
                    free = sorted(
                        (
                            r
                            for r in ticket.routes
                            if self._slot_free(r)
                            and (not r.get("trial") or self.health.trial_allowed(r["id"], now=now))
                        ),
                        key=lambda r: self._order_key(r, now),
                    )
                    if free:
                        chosen = (ticket, free[0])
                        break
                if chosen is None:
                    return started
                ticket, first = chosen
                if first.get("trial"):
                    self.health.take_trial(first["id"], now=now)
                self.queue.remove(ticket)
                # The route bound NOW (its order re-read at dispatch, so a slot
                # freed since the plan is used), then the rest of the ladder.
                rest = sorted((r for r in ticket.routes if r is not first), key=lambda r: self._order_key(r, now))
                ticket.routes = [first, *rest][:ATTEMPT_MAX_ROUTES]
                self.route_in_flight[first["id"]] = self.route_in_flight.get(first["id"], 0) + 1
                ticket.future = Future()  # counted in flight until the real future replaces it
                started += 1
            fut = self.executor.submit(self._safe_attempt, ticket, ticket.row, list(ticket.routes))
            with self._lock:
                ticket.future = fut

    def _safe_attempt(self, ticket: Ticket, row: dict, routes: list[dict]) -> dict:
        try:
            rec = self.attempt(ticket, row, routes)
        except Exception as exc:  # noqa: BLE001
            log.error("doctor.review attempt crashed row=%s: %s", ticket.row_id[:12], exc)
            rec = {"verdict": None, "tried": [], "failure": "crashed", "head": ticket.head}
        with self._lock:
            self.done[ticket.id] = (self.clock(), rec)
            for route in routes[:1]:
                self.route_in_flight[route["id"]] = max(0, self.route_in_flight.get(route["id"], 0) - 1)
        for route in routes:
            if route.get("trial"):
                self.health.release_trial(route["id"])
        self.pump()  # fill the freed slot first; recording is bus I/O
        self._completed(ticket)
        return rec

    def _completed(self, ticket: Ticket) -> None:
        """Record the finished review on the row now (never while shutting down)."""
        if self.closing or self.on_complete is None:
            return
        with self._lock:
            self.unrecorded.add(ticket.id)
        self._record(ticket.row_id, ticket.id)

    def _record(self, row_id: str, ticket_id: str) -> bool:
        if self.closing or self.on_complete is None:
            return False
        try:
            settled = bool(self.on_complete(row_id, ticket_id))
        except Exception as exc:  # noqa: BLE001 -- the next sweep absorbs it instead
            log.warning("doctor.review recording %s failed: %s", ticket_id[-8:], exc)
            settled = False
        if settled:
            with self._lock:
                self.unrecorded.discard(ticket_id)
        return settled

    def drain(self) -> int:
        """Retry recording every finished, unrecorded review (the sweep calls this first)."""
        with self._lock:
            pending = [
                (self.tickets[t].row_id, t) for t in sorted(self.unrecorded) if t in self.done and t in self.tickets
            ]
        recorded = sum(1 for row_id, tid in pending if self._record(row_id, tid))
        self.pump()
        return recorded

    def shutdown(self) -> int:
        """Stop: queued reviews are dropped, running calls finish or are abandoned, nothing is recorded."""
        with self._lock:
            self.closing = True
            dropped = len(self.queue)
            for ticket in self.queue:
                self.tickets.pop(ticket.id, None)
            self.queue = []
        stop = getattr(self.executor, "shutdown", None)
        if callable(stop):
            try:
                stop(wait=False, cancel_futures=True)
            except TypeError:
                stop(wait=False)
        return dropped

    def attempt(self, ticket: Ticket, row: dict, routes: list[dict]) -> dict:
        """Walk the ladder ONCE: the first structured verdict stops the walk."""
        from hive.workers import doctor_remediation as dr

        head = ticket.head
        started = self.clock()
        out: dict[str, Any] = {"verdict": None, "tried": [], "failure": "", "head": head, "files": []}
        target = self.target_of(row)
        git_dir = self.mirror(row, head)
        if not git_dir:
            out["failure"] = NO_DIFF
            out["detail"] = "the git mirror does not hold the head"
            return out
        base = target_ref(git_dir, row, target, run=self.run)
        if not base:
            out["failure"] = NO_DIFF
            out["detail"] = f"no target ref for {target or '?'}"
            return out
        diff = diff_plan(git_dir, base, head, run=self.run)
        out["files"] = diff.files
        out["diff_bytes"] = diff.size
        out["sizes"] = dict(sorted(diff.sizes.items(), key=lambda kv: -kv[1])[:20])
        out["groups"] = len(diff.groups)
        if diff.failure:
            out["failure"], out["detail"] = diff.failure, diff.detail
            return out
        authors = author_families(row, dr.author_model(row) or "")
        reserved_route = routes[0] if routes else None
        for route in routes:
            if route.get("models"):
                # A doctor route picks its model for this diff (in place: the
                # route keeps its reserved slot and identity).
                route.setdefault("default_model", route["model"])
                route["model"] = self._select_model(route, diff, self.clock())
            if self.closing:
                out["tried"].append(
                    {"route": route["id"], "failure": "shutdown", "how": "shutdown", "at": self.clock()}
                )
                break
            if self.clock() - started > ATTEMPT_WALL_SEC:
                out["tried"].append(
                    {
                        "route": route["id"],
                        "model_id": route["model"],
                        "family": route["family"],
                        "failure": WALL_CLOCK,
                        "how": WALL_CLOCK,
                        "at": self.clock(),
                    }
                )
                break
            allowed, why, _until = self.breakers.check(route["id"], key_env=route.get("api_key_env"))
            if not allowed:
                out["tried"].append(
                    {
                        "route": route["id"],
                        "model_id": route["model"],
                        "family": route["family"],
                        "failure": "breaker_open",
                        "how": "breaker_open",
                        "detail": why,
                        "at": self.clock(),
                    }
                )
                continue
            # The first route's slot was reserved by ``start``; a fallback route
            # takes a slot of its own or is skipped (its per-route cap holds).
            reserved = route is reserved_route
            if not reserved and route.get("trial") and not self.health.take_trial(route["id"]):
                out["tried"].append(
                    {
                        "route": route["id"],
                        "model_id": route["model"],
                        "family": route["family"],
                        "failure": "probe_only",
                        "how": "probe_only",
                        "at": self.clock(),
                    }
                )
                continue
            if not reserved and not self._take_slot(route):
                out["tried"].append(
                    {
                        "route": route["id"],
                        "model_id": route["model"],
                        "family": route["family"],
                        "failure": "busy",
                        "how": "busy",
                        "at": self.clock(),
                    }
                )
                continue
            try:
                entry = self._review_groups(row, route, head, target, diff, authors)
                if entry.get("failure") == TRUNCATED and self.clock() - started <= ATTEMPT_WALL_SEC:
                    entry = self._chunk_after_truncation(row, route, head, target, diff, authors, git_dir, base, entry)
            finally:
                if not reserved:
                    self._free_slot(route)
            out["tried"].append(entry)
            if entry.get("verdict") is not None:
                out["verdict"] = entry.pop("verdict")
                out["ran_as"] = entry["ran_as"]
                out["family"] = entry["family"]
                out["route"] = route["id"]
                break
            self._route_outcome(route, entry["failure"])
        if out["verdict"] is None:
            out["failure"] = out["tried"][-1]["failure"] if out["tried"] else "no_route"
        return out

    def _chunk_after_truncation(
        self,
        row: dict,
        route: dict,
        head: str,
        target: str,
        diff: DiffPlan,
        authors: set[str] | str,
        git_dir: str,
        base: str,
        first: dict,
    ) -> dict:
        """Still truncated after the length retry: review the same head ONCE more in smaller groups.

        The new per-call cap is half the largest group (never under
        ``TRUNC_CHUNK_MIN_CAP_BYTES``); the plan keeps every rule of
        :func:`diff_plan` (every file covered, every line once, at most
        ``CHUNK_MAX_GROUPS`` calls). Each call still asks the daily budget
        first. A plan that cannot be made smaller keeps the truncation."""
        if not TRUNC_CHUNK or self.closing:
            return first
        largest = max((sum(len(t.encode()) for _p, t in g) for g in diff.groups), default=0)
        cap = max(TRUNC_CHUNK_MIN_CAP_BYTES, largest // 2)
        if cap >= largest:
            first["detail"] = (str(first.get("detail") or "") + "; no smaller chunked plan (group at the floor)").strip(
                "; "
            )
            return first
        smaller = diff_plan(git_dir, base, head, cap=cap, run=self.run, chunked=True)
        if smaller.failure or len(smaller.groups) <= len(diff.groups):
            why = smaller.detail or smaller.failure or "no smaller plan"
            first["detail"] = (str(first.get("detail") or "") + f"; chunked fallback refused: {why}").strip("; ")
            return first
        entry = self._review_groups(row, route, head, target, smaller, authors)
        entry["chunked_after_truncation"] = {
            "cap": cap,
            "groups": len(smaller.groups),
            "first_failure": str(first.get("detail") or first.get("failure") or ""),
        }
        if entry.get("failure"):
            entry["detail"] = (
                str(entry.get("detail") or "") + f"; after a chunked retry in {len(smaller.groups)} groups"
            ).strip("; ")
        entry["latency"] = round(float(entry.get("latency") or 0) + float(first.get("latency") or 0), 2)
        return entry

    def _take_slot(self, route: dict) -> bool:
        cap = max(1, int(route.get("max_concurrent") or 1))
        with self._lock:
            if self.route_in_flight.get(route["id"], 0) >= cap:
                return False
            self.route_in_flight[route["id"]] = self.route_in_flight.get(route["id"], 0) + 1
            return True

    def _free_slot(self, route: dict) -> None:
        with self._lock:
            self.route_in_flight[route["id"]] = max(0, self.route_in_flight.get(route["id"], 0) - 1)

    def _route_outcome(self, route: dict, failure: str, reset_at: float | None = None) -> None:
        if failure in rb.ROUTE_CLASSES:
            if failure == rb.QUOTA and reset_at is None and route.get("quota_guard") == "minimax":
                source = os.environ if self.env is None else self.env
                reset_at = rb.minimax_reset_at(
                    self.urlopen,
                    str(source.get(route.get("api_key_env") or "") or ""),
                    base_url=route.get("base_url") or "https://api.minimax.io/v1",
                )
            self.breakers.failure(route["id"], failure, reset_at=reset_at, key_env=route.get("api_key_env"))

    def _review_groups(
        self, row: dict, route: dict, head: str, target: str, diff: DiffPlan, authors: set[str] | str
    ) -> dict:
        profile = profile_for(route, self.doc)
        entry: dict[str, Any] = {
            "route": route["id"],
            "model_id": route["model"],
            "family": route["family"],
            "profile": profile.name,
            "ran_as": "",
            "latency": 0.0,
            "failure": "",
            "how": "",
            "repaired": False,
            "groups": len(diff.groups),
            "at": self.clock(),
        }
        verdicts = []
        for index, group in enumerate(diff.groups, start=1):
            if self.closing:
                entry["failure"] = entry["how"] = "shutdown"
                return entry
            if reason := self._route_budget_reason(route):
                entry["failure"] = entry["how"] = BUDGET
                entry["detail"] = reason
                return entry
            if not self._budget_ok(profile, route["id"]):
                # Re-checked before EVERY paid call (Codex round 1): concurrent
                # reviews that all planned under the cap stop at it.
                entry["failure"] = entry["how"] = BUDGET
                entry["detail"] = f"daily review budget ${self.daily_budget():.2f} spent"
                return entry
            prompt = user_prompt(row, head, target, diff.files, group, index, len(diff.groups), self.doc, profile)
            got = review_on_route(
                route,
                profile,
                prompt,
                head,
                urlopen=self.urlopen,
                clock=self.clock,
                env=self.env,
                doc=self.doc,
                spend=lambda usd, rid=route["id"]: self._spend_on(rid, usd),
                budget_ok=lambda: not self._route_budget_reason(route) and self._budget_ok(profile, route["id"]),
            )
            if profile.track_health:
                self.health.record(route["id"], got["failure"] not in rb.ROUTE_CLASSES, float(got["latency"]))
            entry["latency"] = round(float(entry["latency"]) + float(got["latency"]), 2)
            entry["repaired"] = entry["repaired"] or got["repaired"]
            served = got["served_model"] or route["model"]
            entry["ran_as"] = served
            served_family = review_queue.family_of(served)
            author_set = {authors} if isinstance(authors, str) else set(authors)
            if got["verdict"] is not None and (
                served_family != route["family"]
                or served_family in author_set
                or ("anthropic" in author_set and anthropic_authored(None, served))
                or not self.is_strong(served)
            ):
                # The provider answered with ANOTHER model: the requested strong
                # reviewer did not review this head.
                entry["failure"] = entry["how"] = SUBSTITUTED
                entry["detail"] = f"requested {route['model']}, answered by {served}"
                return entry
            if got["verdict"] is None:
                entry["failure"] = entry["how"] = got["failure"] or INVALID_JSON
                entry["detail"] = got.get("detail") or ""
                return entry
            if got["verdict"]["verdict"] == "blocked":
                entry["failure"] = entry["how"] = BLOCKED
                entry["detail"] = "; ".join(f["title"] for f in got["verdict"]["findings"])[:200]
                return entry
            verdicts.append(got["verdict"])
        self.breakers.success(route["id"])
        merged = merge_verdicts(verdicts)
        entry["verdict"] = {"verdict": merged["verdict"], "reviewed_head": head, "findings": merged["findings"]}
        return entry

    # -- Codex: the delegated last-resort rung (a Hive job to the confined codex worker) --
    _CODEX_LEDGER = "doctor_review:codex:ledger"

    def codex_config(self) -> dict:
        got = self.doc.get("codex")
        return got if isinstance(got, dict) else {}

    def codex_enabled(self) -> bool:
        cfg = self.codex_config()
        source = os.environ if self.env is None else self.env
        return bool(cfg) and _switch_on(source, str(cfg.get("enable_env") or ""), str(cfg.get("enable_default") or "0"))

    def _codex_ledger(self) -> dict:
        raw = self.state.value(self._CODEX_LEDGER) if hasattr(self.state, "value") else None
        jobs = raw.get("jobs") if isinstance(raw, dict) else None
        return dict(jobs) if isinstance(jobs, dict) else {}

    def codex_counts(self, now: float) -> tuple[int, int]:
        """``(submitted today UTC, in flight)`` from the durable ledger.

        In flight: not yet released and younger than the closure's review
        timeout (a job the closure gave up on stops holding the slot)."""
        from hive.workers import doctor_closure as dc

        today = time.strftime("%Y-%m-%d", time.gmtime(now))
        today_n = in_flight = 0
        for entry in self._codex_ledger().values():
            if not isinstance(entry, dict):
                continue
            at = float(entry.get("at") or 0)
            if time.strftime("%Y-%m-%d", time.gmtime(at)) == today:
                today_n += 1
            if not entry.get("done") and now - at < dc.CLOSURE_REVIEW_TIMEOUT_SEC:
                in_flight += 1
        return today_n, in_flight

    def codex_model(self, row: dict) -> str:
        """The Codex model for the row: the configured one (gpt-6-luna), an operator-marked
        model only when the row names one of ``operator_models``, a ``never_models`` one never ('')."""
        cfg = self.codex_config()
        base = str(cfg.get("model") or "")
        marker = str(cfg.get("operator_marker") or "")
        res = row.get("result") if isinstance(row.get("result"), dict) else {}
        asked = str(row.get(marker) or (res or {}).get(marker) or "").strip() if marker else ""
        never = {str(m).lower() for m in cfg.get("never_models") or []}
        if asked:
            if asked.lower() in never:
                return ""
            if asked.lower() in {str(m).lower() for m in cfg.get("operator_models") or []}:
                return asked
        return "" if base.lower() in never else base

    def codex_gate(self, row: dict, plan: Plan, *, author: str, now: float) -> tuple[bool, str]:
        """Whether the closure may delegate this row to Codex now, and why not.

        Off unless the switch is on; never for an OpenAI-authored row; only a
        high-risk row (no non-OpenAI strong route can approve it, which is why
        the closure got here) or a row whose every other strong route is
        breaker-open; at most ``daily_max`` a day and ``max_in_flight`` at once."""
        cfg = self.codex_config()
        if not self.codex_enabled():
            return False, f"codex review off ({cfg.get('enable_env') or 'switch'} is not 1)"
        if "openai" in author_families(row, author):
            return False, "codex never reviews an OpenAI-authored row"
        if not self.codex_model(row):
            return False, "codex model refused (operator marker names a never-used model)"
        if not (is_high_risk(row_files(row), self.doc) or plan.all_open):
            return False, "codex only for a high-risk row or when every other strong route is breaker-open"
        today_n, in_flight = self.codex_counts(now)
        if today_n >= int(cfg.get("daily_max") or 0):
            return False, f"codex daily cap {int(cfg.get('daily_max') or 0)} spent"
        if in_flight >= int(cfg.get("max_in_flight") or 0):
            return False, f"codex busy {in_flight}/{int(cfg.get('max_in_flight') or 0)}"
        return True, ""

    def codex_note(self, job_id: str, row_id: str, now: float) -> None:
        """Count a submitted Codex review (ledger entries older than 3 days are dropped)."""
        with self._lock:
            jobs = {
                k: v
                for k, v in self._codex_ledger().items()
                if isinstance(v, dict) and now - float(v.get("at") or 0) < 3 * 86400
            }
            jobs[str(job_id)] = {"row": str(row_id), "at": now, "done": False}
            self.state.set_value(self._CODEX_LEDGER, {"jobs": jobs}, ttl=4 * 86400.0)

    def codex_release(self, job_id: str) -> None:
        """A finished Codex review gives its in-flight slot back (it still counts for the day)."""
        with self._lock:
            jobs = self._codex_ledger()
            entry = jobs.get(str(job_id))
            if isinstance(entry, dict) and not entry.get("done"):
                jobs[str(job_id)] = {**entry, "done": True}
                self.state.set_value(self._CODEX_LEDGER, {"jobs": jobs}, ttl=4 * 86400.0)

    # -- results -------------------------------------------------------------
    def status(self, ticket_id: str) -> str:
        """``running`` | ``done`` | ``missing`` (a restarted doctor lost it)."""
        with self._lock:
            if ticket_id in self.done:
                return "done"
            if ticket_id in self.tickets:
                return "running"  # submitted; ``done`` is filled when the task returns
            return "missing"

    def result(self, ticket_id: str) -> dict | None:
        with self._lock:
            got = self.done.get(ticket_id)
            return got[1] if got else None

    def stats_line(self, route_ids: list[str] | None = None) -> str:
        now = self.clock()
        probes = []
        for rid in route_ids or []:
            rec = self.probe_record(rid)
            if rec:
                probes.append(
                    f"{rid}:{'pass' if rec.get('passed') else 'fail(' + str(rec.get('kind')) + ')'}/{rec.get('latency', '?')}s"
                )
            else:
                probes.append(f"{rid}:unprobed")
        skipped = self.breakers.skipped_lines(route_ids or [])
        health = [
            self.health.summary(rid, now=now)
            for rid in route_ids or []
            if profile_for({"id": rid}, self.doc).track_health
        ]
        with self._lock:
            queued = len(self.queue)
            busy = ",".join(f"{rid}:{n}" for rid, n in sorted(self.route_in_flight.items()) if n) or "-"
        return (
            f"doctor_review in_flight={self.in_flight()}/{max_concurrent()} queued={queued} routes={busy} "
            + (f"health=[{'; '.join(health)}] " if health else "")
            + f"spend_today=${self.spent_today(now):.2f}/{self.daily_budget():.2f}"
            + "".join(
                f" {rid}=${self.route_spent_today(rid, now):.2f}"
                for rid in route_ids or []
                if self.route_spent_today(rid, now) > 0
            )
            + f" probes=[{' '.join(probes) or '-'}]"
            + "".join(f" route {rid}: {why}" for rid, why in sorted(self.extra_routes()[1].items()))
            + (f" {'; '.join(skipped)}" if skipped else "")
        )


def target_ref(git_dir: str, row: dict, target: str, *, run=subprocess.run) -> str:
    """The commit-ish the diff is taken against: the target branch in the mirror, else the row's base sha."""
    for ref in ([f"refs/heads/{target}"] if target else []) + [
        str((row.get("result") or {}).get("base_sha") or "") if isinstance(row.get("result"), dict) else ""
    ]:
        if not ref:
            continue
        code, _out = _git(git_dir, "rev-parse", "--verify", "--quiet", ref + "^{commit}", run=run)
        if code == 0:
            return ref
    return ""


# ── the record on the row, read back as a review child ──────────────────────


def review_entry(rec: dict, *, ticket_id: str, now: float) -> dict:
    """The compact record kept in ``review_state.doctor_reviews``."""
    verdict = rec["verdict"]
    return {
        "id": ticket_id,
        "verdict": verdict["verdict"],
        "reviewed_head": verdict["reviewed_head"],
        "findings": verdict["findings"][:40],
        "ran_as": rec.get("ran_as") or "",
        "family": rec.get("family") or "",
        "route": rec.get("route") or "",
        "files": len(rec.get("files") or []),
        "diff_bytes": rec.get("diff_bytes") or 0,
        "at": now,
    }


def virtual_children(row: dict) -> list[dict]:
    """Every doctor-owned review recorded on the row, in the shape of a finished review job.

    ``claimed_model`` is the model that ANSWERED (``ran_as``), so the closure's
    "the route that ran the review decides" rule holds unchanged."""
    from hive.workers import doctor_remediation as dr

    res = dr.result_dict(row) if isinstance(row, dict) else {}
    state = res.get("review_state") if isinstance(res.get("review_state"), dict) else {}
    out = []
    for entry in state.get("doctor_reviews") or []:
        if (
            not isinstance(entry, dict)
            or not entry.get("ran_as")
            or entry.get("verdict") not in ("approve", "request_changes")
        ):
            continue
        head = str(entry.get("reviewed_head") or "")
        findings = [
            {**f, "location": f"{f.get('file')}:{f.get('line')}"}
            for f in entry.get("findings") or []
            if isinstance(f, dict)
        ]
        out.append(
            {
                "id": str(entry.get("id") or ""),
                "kind": "review:doctor-owned",
                "status": "done",
                "parent_job_id": row.get("id"),
                "claimed_model": entry["ran_as"],
                "ended_at": entry.get("at") or 0,
                "doctor_owned": True,
                "result": {
                    "head_sha": head,
                    "reviewer": {"model": entry["ran_as"], "models": [entry["ran_as"]], "verdict": entry["verdict"]},
                    "verdict": {"verdict": entry["verdict"], "head": head, "findings": findings},
                    "doctor_owned": True,
                },
            }
        )
    return out
