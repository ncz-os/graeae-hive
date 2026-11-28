"""Review queue with a cross-family reviewer roster (operator rule 2026-10-31).

Always have an alternate review protocol or a review queue; add every local
and provider model to the roster; ALWAYS pair reviewer and author from
different model families.

Today a loop whose reviewer endpoint is busy ends ``reviewer_unavailable`` and
fails (all 8 slots of the CERBERUS gpt-oss-20b endpoint were busy and about 20
loops failed in one night). This module owns the pieces of the fix that are
pure data and pure functions, so the worker (``deploy/hive_worker.py``) and the
doctor (``hive/workers/doctor.py``) share ONE definition of each:

* **the model-family table** -- ``hive/core/model-families.json``, one source
  of truth; ``family_of`` answers for a model id, a role id (through the fleet
  role map) or an agent alias. An unknown model is its own family and matches
  nothing;
* **the reviewer roster** -- ``hive/core/reviewer-roster.json``, one row per
  reviewer-capable route (every local route and every provider model) with
  family, location, concurrency limit, cost class and flags. MiMo is never a
  reviewer; StepFun and Meta are contributor tiers for operator-approved repos
  only; the EIH Nemotron route is allowed but slow and sorts last;
* **the pairing function** -- ``pick_reviewers`` returns an ordered list of
  routes whose family differs from the author's (and every known co-author's),
  skipping unhealthy or saturated routes, with a deterministic tie-break.
  Empty is a valid answer: the job is PARKED, never self-reviewed;
* **route load** -- ``route_load_fn`` reads llama-server ``/slots`` (or vLLM
  metrics) for local routes, cached for 30 s and cheap;
* **the row state** -- ``review_state``/``make_review_state`` are the
  ``result.review_state`` block a ``needs-review`` row carries while it waits.
  There is NO separate review queue, table or status: the review queue IS the
  triage queue (the worker's ``needs-review`` rows the doctor's needs-review
  sweep already reads), and ``review_state='awaiting_review'`` says where a row
  is inside it.

Pure functions and stdlib only (the family table is read through the same
JSON loader on the worker and the bus lines); no I/O beyond the two data
files, the optional role map and the optional load probe.
"""

from __future__ import annotations

import fnmatch
import functools
import json
import math
import os
import re
import threading
import time
import urllib.request
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from hive import review_policy

DATA_DIR = Path(__file__).resolve().parent / "core"
FAMILY_TABLE_PATH = DATA_DIR / "model-families.json"
ROSTER_PATH = DATA_DIR / "reviewer-roster.json"

#: ``result.review_state.state`` of a row waiting for a cross-family review.
AWAITING_REVIEW = "awaiting_review"
#: How many review attempts a row gets before it waits for an owner.
MAX_REVIEW_ATTEMPTS = 3
#: First backoff step; each further attempt doubles it (REVIEW_BACKOFF*2**n).
REVIEW_BACKOFF_SEC = 900.0
#: Delays beyond two hours are pointless: the row is effectively owner-waiting.
MAX_BACKOFF_SEC = 7200.0
#: Minimum sha prefix length for abbreviation matching (matches envelope/review_verdict).
_MIN_SHA_PREFIX = 7
#: Placeholder reviewer model values that never count as a named verdict.
_PLACEHOLDER_MODELS = frozenset({"(failed)", "unknown", "none", "auto", "reviewer"})
#: Load probes are cached this long (operator: "cheap, cached for 30 s").
LOAD_CACHE_SEC = 30.0

#: Repos the StepFun and Meta contributor tiers may review (operator list).
APPROVED_REPOS = ("graeae-hive", "fleet-ops", "tokenomics", "ncz-screensavers", "zoder")

#: Codex (operator 2026-10-31): a reviewer ROUTE served by the confined local
#: Hive Codex worker. Its roster row carries the ladder and the sandbox; the
#: gate below (worker online + config switch + plan usage + cooldown marker)
#: decides whether a sweep may use it at all. Nothing here logs in, refreshes
#: or reads the OAuth token: PYTHIA holds the master token, full stop.
CODEX_ROUTE_ID = "codex-worker"
CODEX_WORKER_KIND = "codex"
#: ``HIVE_REVIEW_CODEX_ENABLED``: unset means ON, but only while the codex
#: worker is online (and the usage/quota guard passes); 0/false/no/off is off.
CODEX_ENABLED_ENV = "HIVE_REVIEW_CODEX_ENABLED"
#: The plan-usage guard: skip Codex when less than this share remains.
CODEX_MIN_REMAINING_PCT = 30.0
#: Cooldown marker the worker writes when Codex reports a usage limit.
CODEX_COOLDOWN_PROVIDER = "codex"
CODEX_COOLDOWN_SECS = 6 * 3600.0
#: Review lanes: bulk (default) and hard (architecture or security-sensitive).
LANE_BULK = "bulk"
LANE_HARD = "hard"

#: Returned by a load probe when the route's load cannot be read (unknown).
LOAD_UNKNOWN = object()

UNKNOWN_FAMILY_PREFIX = "model:"

#: Families this fleet may never review with, whatever a roster says: the
#: routing rule forbids Anthropic-backed models and the reviewer can never be
#: the author's own family. Kept in step with the worker's forbidden-route rule.
FORBIDDEN_FAMILIES = frozenset({"anthropic"})
#: MiMo has no reviewer placement (operator 2026-10-26); belt and braces, the
#: model's family is refused even if a roster row were added by mistake.
NEVER_REVIEW_FAMILIES = frozenset({"xiaomi"})
#: Hosted Muse tiers are not a review rung (operator 2026-11-24: "we are escalating to muse, which should not
#: happen"). Matched by model-id prefix, NOT family: the local muse-glimmer on cerberus-reviewer is family
#: ``meta`` too and stays the first local reviewer.
NEVER_REVIEW_MODEL_PREFIXES = ("muse-spark", "muse-wonder", "muse-ember")


def never_reviews(model: Any = None, route_id: Any = None) -> bool:
    """Whether a model id / route id names a hosted Muse tier, which never reviews."""
    for name in (model, route_id):
        low = str(name or "").strip().lower()
        if any(low.startswith(prefix) for prefix in NEVER_REVIEW_MODEL_PREFIXES):
            return True
    return False


#: THE review escalation order (operator 2026-11-09: "GPT-OSS, then gemini, then qwen, THEN APIs"; the APIs follow
#: the worker ladder, MiniMax -> Muse -> MiMo -> DeepSeek, then the rest). A lower rank is asked first; a rank yields
#: to the next only when it has no headroom (saturated, unhealthy) or its family already failed this head, so the
#: local routes take the load and the hosted APIs are the escalation. qwen38 is the last local rung: its engine is
#: shared with authoring, and its load reader reports authoring requests too, so it reviews only when not busy.
#: Matched by substring of the lower-cased "<model id> <route id>"; the first match wins. MiMo is ranked for when
#: it is enabled as a reviewer, but NEVER_REVIEW_FAMILIES still excludes it today.
REVIEW_ORDER: tuple[tuple[str, int], ...] = (
    # AMD TokenLab routes (2026-11-12) are named by their route id, matched FIRST (the first needle wins, and their model
    # ids also contain "deepseek" / "qwen" / "gemma"): after the local routes, MiniMax and Muse Spark, the TokenLab
    # DeepSeek ahead of the direct key and Muse Wonder (rank 8); Gemma (0.449, light rows only) after everything
    ("tokenlab-gemma", 9),
    ("tokenlab-", 7),
    # the PLANS are the first escalation after the local routes (operator 2026-11-24: "minimax and alibaba are the
    # first in our escalation chain before APIs"; 2026-11-25: Muse Code joins them): every alibaba-plan-* route,
    # whatever model it serves (qwen or glm), and every muse-code route rank with MiniMax, ahead of every metered
    # API. Matched before the generic qwen/glm needles. The needles never match the hosted Muse ids
    # (muse-spark/muse-wonder/muse-ember), which keep their unknown rank and never review.
    ("alibaba-plan", 4),
    ("muse-code", 4),
    ("musecode", 4),
    ("gpt-oss", 0),
    ("cerberus-reviewer", 0),
    ("gemma4-31b", 1),
    ("cerberus-gemma", 1),
    ("tydeus-reviewer", 2),
    ("gemma", 2),
    ("qwen", 3),
    ("m3.1-flash", 4),
    ("m3-1-flash", 4),
    ("minimax", 5),
    ("mimo", 7),
    ("deepseek", 8),
)
# an unknown route ranks after every named rung (TokenLab Gemma, 9, is the last named one since 2026-11-12)
DEFAULT_REVIEW_RANK = 10


def review_rank(*names: Any) -> int:
    """The escalation rank of a reviewer route named by its model id and/or route id (see REVIEW_ORDER)."""
    text = " ".join(str(n or "") for n in names).lower()
    for needle, rank in REVIEW_ORDER:
        if needle in text:
            return rank
    return DEFAULT_REVIEW_RANK


_EXACT_CACHE: dict = {"key": None, "values": {}, "patterns": (), "lower": {}, "families": frozenset()}
_ROSTER_CACHE: dict = {"key": None, "routes": ()}
_ALIAS_CACHE: dict = {"key": None, "aliases": {}}
_SEED_LOCK = threading.Lock()

_ALIAS_RE = re.compile(r"^[a-z0-9]+([._-][a-z0-9]+)*$")
_ALIAS_STOPWORDS = frozenset(
    {"auto", "default", "local", "provider", "eih", "unknown", "none", "null", "reviewer", "coder"}
)


# ---------------------------------------------------------------------------
# The review job's verdict ref and artifact names: ONE spelling.
# ---------------------------------------------------------------------------
# The doctor's review brief and the worker's delivery brief / overreach guard
# must name the same ref and file (r4 review, DeepSeek): both derive them here.


def review_branch_name(head_branch: str | None) -> str:
    """The author branch as it appears in a review ref: trimmed of blanks and ``/``."""
    return str(head_branch or "").strip().strip("/") or "no-branch"


def review_ref_slug(head_branch: str | None) -> str:
    """The verdict-artifact branch part: path and glob characters folded to ``-``."""
    slug = re.sub(r"[^A-Za-z0-9._-]+", "-", review_branch_name(head_branch)).strip("-")
    return slug or "no-branch"


def review_ref_prefix(head_branch: str | None) -> str:
    """``review/<branch>-``: the review ref up to the review job's own id."""
    return f"review/{review_branch_name(head_branch)}-"


def _review_job_part(job_id: str | None) -> str:
    return str(job_id or "").strip().strip("/") or "no-job"


def review_verdict_ref(head_branch: str | None, job_id: str | None) -> str:
    """The ref a review job publishes its verdict artifact on: ``review/<branch>-<job>``."""
    return review_ref_prefix(head_branch) + _review_job_part(job_id)


def review_verdict_paths(head_branch: str | None, job_id: str | None) -> list[str]:
    """The verdict artifact names a review job may write (its own, either spelling)."""
    return [f"REVIEW_VERDICT_{review_ref_slug(head_branch)}.json", f"review-verdict-{_review_job_part(job_id)}.json"]


# ---------------------------------------------------------------------------
# The family table.
# ---------------------------------------------------------------------------


def _read_json(path: Path) -> dict:
    with open(path, encoding="utf-8") as fh:
        data = json.load(fh)
    if not isinstance(data, dict):
        raise ValueError(f"{path.name}: expected a JSON object")
    return data


def _load_exact(path: Path = FAMILY_TABLE_PATH) -> tuple[dict, tuple]:
    """The exact table plus its (pattern, family) list; refuses duplicate claims.

    One model may be claimed by many patterns of the SAME family (``gpt-oss*``
    and ``gpt-6*`` are both OpenAI); a model claimed by patterns of DIFFERENT
    families would make the answer order-dependent, so the loader refuses it.
    """
    try:
        st = path.stat()
        key = (st.st_mtime_ns, st.st_size)
    except OSError:
        return {}, ()
    if _EXACT_CACHE["key"] == key:
        return _EXACT_CACHE["values"], _EXACT_CACHE["patterns"]
    data = _read_json(path)
    values: dict[str, dict] = {}
    pattern_owner: dict[str, str] = {}
    for name, entry in (data.get("exact") or {}).items():
        if not isinstance(entry, dict) or not str(entry.get("family") or "").strip():
            raise ValueError(f"family table: {name} has no family")
        family = str(entry["family"]).strip().lower()
        patterns = [str(p).strip().lower() for p in (entry.get("patterns") or []) if str(p).strip()]
        if not patterns:
            raise ValueError(f"family table: {name} has no patterns")
        for pattern in patterns:
            owner = pattern_owner.get(pattern)
            if owner is not None and owner != family:
                raise ValueError(f"family table: pattern {pattern} claimed by {owner} and {family}")
            pattern_owner[pattern] = family
        values[name] = {"family": family, "patterns": patterns}
    patterns = tuple(sorted(pattern_owner.items(), key=lambda item: len(item[0]), reverse=True))
    lower = {name.lower(): entry["family"] for name, entry in values.items()}
    families = frozenset(entry["family"] for entry in values.values())
    with _SEED_LOCK:
        _EXACT_CACHE.update(key=key, values=values, patterns=patterns, lower=lower, families=families)
    return values, patterns


def load_family_table() -> dict:
    """The whole family table as data (``{"schema_version", "exact"}``)."""
    values, _ = _load_exact()
    return {"schema_version": 1, "exact": values}


def known_family(name: str) -> bool:
    """True when ``name`` is a family the table knows (not a model, a family).

    A generated roster row (``hive.core.fleet_zoder``) names a family the fleet
    config chose; this is the check that keeps a typo (``quantium``) from
    becoming a roster family that silently pairs with nothing.
    """
    _load_exact()
    return str(name or "").strip().lower() in _EXACT_CACHE["families"]


def _table_family(name: str) -> str | None:
    """The table's family for ``name`` (case-insensitive), or None: not listed."""
    _load_exact()
    low = str(name or "").strip().lower()
    if not low:
        return None
    hit = _EXACT_CACHE["lower"].get(low)
    if hit:
        return hit
    for needle, family in _EXACT_CACHE["patterns"]:
        if fnmatch.fnmatchcase(low, needle):
            return family
    return None


def _roster_aliases(path: Path = ROSTER_PATH) -> dict:
    """``{lower-cased route id / role id / unique provider id: model id}``.

    Read straight from the roster file (not ``load_roster``, which validates
    each route through ``family_of`` and would recurse). A row may name the
    route it ran on (``tydeus-qwen38``) or the fleet role id it was served
    under (``cerberus-reviewer``) instead of the model: both are the route's
    model, and therefore its family.
    """
    try:
        st = path.stat()
        key = (st.st_mtime_ns, st.st_size)
    except OSError:
        return {}
    if _ALIAS_CACHE["key"] == key:
        return _ALIAS_CACHE["aliases"]
    try:
        routes = _read_json(path).get("routes") or []
    except (OSError, ValueError):
        return {}
    aliases: dict[str, str] = {}
    providers: dict[str, set] = {}
    for route in routes:
        if not isinstance(route, dict) or not route.get("model_id"):
            continue
        model = str(route["model_id"])
        for name in [route.get("id"), route.get("role_id"), *(route.get("roles") or [])]:
            if str(name or "").strip():
                aliases[str(name).strip().lower()] = model
        if str(route.get("provider_id") or "").strip():
            providers.setdefault(str(route["provider_id"]).strip().lower(), set()).add(model)
    for provider, models in providers.items():
        # ``local`` backs two CERBERUS models: a shared provider id names no model.
        if len(models) == 1:
            aliases.setdefault(provider, next(iter(models)))
    with _SEED_LOCK:
        _ALIAS_CACHE.update(key=key, aliases=aliases)
    return aliases


@functools.lru_cache(maxsize=2048)
def _family_of_cached(raw: str) -> str:
    # 1. the table itself (model ids, any letter case, any listed pattern);
    family = _table_family(raw)
    if family:
        return family
    # 2. a roster route id or role id -> the route's model;
    model = _roster_aliases().get(raw.lower())
    if model:
        family = _table_family(model)
        if family:
            return family
    # 3. the deployed role map / agent aliases, when importable.
    family = _resolve_role_or_alias(raw)
    if family:
        return family
    return UNKNOWN_FAMILY_PREFIX + raw.lower()


def family_of(model: str) -> str:
    """The operator's family for ``model``, or its own family when unknown.

    Accepts a model id (``gpt-oss-20b``, any letter case), a roster route id or
    fleet role id (``tydeus-qwen38``, ``cerberus-reviewer``) or an agent alias
    (``minimax_flash``). The table is asked first, so a known name never
    depends on which optional resolver modules happen to be importable; role
    ids then resolve through the roster, and only then through the deployed
    llm-roles map and ``provenance`` aliases. An unknown model returns
    ``model:<lower-cased id>`` -- never a guessed family, so it can never pair
    with anything but itself.
    """
    raw = str(model or "").strip()
    if not raw:
        return ""
    return _family_of_cached(raw)


def _resolve_role_or_alias(raw: str) -> str | None:
    """A family through the deployed role map or agent aliases; None: no answer."""
    try:
        from hive import llm_roles

        if llm_roles.is_role_id(raw):
            backing = llm_roles.backing_model(raw)
            family = _table_family(backing) if backing else None
            if family:
                return family
            mapped = str(llm_roles.family(raw) or "").strip().lower()
            if mapped:
                # The map knows the family but not a model this table lists.
                mapped = {"gemini": "gemma"}.get(mapped, mapped)
                family = _table_family(mapped)
                if family:
                    return family
                if mapped in _EXACT_CACHE["families"]:
                    return mapped
    except Exception:  # noqa: BLE001 -- the map is optional
        pass
    if _ALIAS_RE.match(raw.lower()) and raw.lower() not in _ALIAS_STOPWORDS:
        try:
            import provenance

            resolved = provenance.primary_model(raw)
            family = _table_family(str(resolved)) if resolved else None
            if family:
                return family
        except Exception:  # noqa: BLE001 -- provenance ships on the worker only
            pass
    return None


# ---------------------------------------------------------------------------
# The reviewer roster.
# ---------------------------------------------------------------------------


_CODEX_LADDER = ("gpt-6-luna", "gpt-6.1-terra", "gpt-6.2-sol")
_CODEX_LEGACY_SOL = "gpt-6-sol"
_CODEX_AUTHORIZATION_MODELS = ("gpt-6.2-astra", "gpt-6-astra")


def _codex_authorization_only(model: Any) -> bool:
    name = str(model or "").strip().lower().removeprefix("openai/").strip()
    return name in _CODEX_AUTHORIZATION_MODELS


def _active_roster(routes: list[dict]) -> list[dict]:
    """Filter provider/model stops at selection time, including after cache expiry."""
    from hive.core import model_registry

    active = []
    for route in routes:
        names = [route.get("id"), route.get("provider_id"), route.get("model_id"), *(route.get("roles") or [])]
        if not model_registry.off_until_active(*names):
            active.append(route)
    return active


def load_roster(path: Path = ROSTER_PATH) -> list[dict]:
    """Every reviewer-capable route, in file order (a copied, frozen list).

    Each entry is validated once: required fields, a route id unique in the
    file, and a family that agrees with the family table. A roster that
    disagrees with the table is a configuration bug, not something to paper
    over at pick time.
    """
    from hive.core.fleet_zoder import fleet_roster

    fleet = fleet_roster() if path == ROSTER_PATH else None
    key = None
    if fleet is None:
        try:
            st = path.stat()
            key = (str(path), st.st_mtime_ns, st.st_size)
        except OSError:
            return []
        if _ROSTER_CACHE["key"] == key:
            return list(_ROSTER_CACHE["routes"])
        data = _read_json(path)
    else:
        # Direct credit workers have no Zoder role. Retain the operator's fleet
        # roster and append these packaged transports; only fresh worker
        # capabilities, manifest grants and a reservation can activate them.
        declared = {r["id"] for r in fleet}
        credits = [
            r
            for r in _read_json(path).get("routes", [])
            if r.get("flags", {}).get("bounded_credit") and r["id"] not in declared
        ]
        data = {"routes": [*fleet, *credits]}
    routes: list[dict] = []
    seen: set[str] = set()
    for raw in data.get("routes") or []:
        if not isinstance(raw, dict):
            raise ValueError("roster: route entries must be objects")
        entry = dict(raw)
        for field in ("model_id", "provider_id", "family", "location", "concurrency", "cost_class"):
            if field not in entry:
                raise ValueError(f"roster: {entry.get('id')} is missing {field}")
        if _codex_authorization_only(entry["model_id"]):
            continue
        route_id = str(entry.get("id") or entry["model_id"])
        if route_id in seen:
            raise ValueError(f"roster: duplicate route {route_id}")
        seen.add(route_id)
        entry["id"] = route_id
        entry["flags"] = dict(entry.get("flags") or {})
        expected = family_of(entry["model_id"])
        if entry["family"] != expected:
            raise ValueError(f"roster: {route_id} family {entry['family']} != table {expected}")
        routes.append(entry)
    if fleet is None:
        with _SEED_LOCK:
            _ROSTER_CACHE.update(key=key, routes=tuple(routes))
    return list(routes)


def launch_name(route: dict | None) -> str:
    """The name the worker's zoder config serves (``roles[0]``, else the model id).

    Every job pin (``preferred_models``) reduces a roster route to THIS name
    (live 2026-11-09 06:20Z): the roster ``model_id`` is not necessarily a
    configured route -- ``cerberus-reviewer`` carries model_id ``gpt-oss-20b``
    while no worker serves that id (its launch name is ``roles[0]``,
    ``cerberus-reviewer``), and a review child pinned to the model id dies
    exit 40 ``reviewer_unavailable`` on every claim. Same computation as
    ``hive.cp.routes.route_from_roster``. A route without roles/model_id (a
    bare ladder name) yields ``""`` and the caller keeps its own name.
    """
    if not route:
        return ""
    roles = [str(r).strip() for r in (route.get("roles") or []) if str(r or "").strip()]
    return roles[0] if roles else str(route.get("model_id") or route.get("model") or "").strip()


def contributors(repo: str | None) -> list[str]:
    """Contributor-tier routes allowed on ``repo`` (operator-approved repos only)."""
    name = str(repo or "").strip()
    allowed = []
    for entry in load_roster():
        tier = entry["flags"].get("contributor_tier")
        if not isinstance(tier, dict):
            continue
        if name and name in (tier.get("repos") or []):
            allowed.append(entry["id"])
    return allowed


# ---------------------------------------------------------------------------
# Route load (cheap, cached 30 s).
# ---------------------------------------------------------------------------


class _Probe:
    """Per-route load cache: {route id: (expires_at, value)}."""

    def __init__(self, urlopen, clock):
        self.urlopen = urlopen
        self.clock = clock
        self.cache: dict[str, tuple[float, Any]] = {}

    def __call__(self, route: dict) -> Any:
        if is_codex_route(route):
            # A worker-driven route serves NO slot endpoint: its load is the
            # number of codex review jobs the worker is running, which the
            # caller adds from the in-flight count (the worker's own claim gate
            # enforces the concurrency cap of 1). Probing it would return
            # LOAD_UNKNOWN and silently retire the route from every pick.
            return 0
        if str(route.get("location")) != "local":
            # Provider routes expose no slot endpoint; there is nothing cheap
            # to read and the concurrency cap is enforced at dispatch time.
            return 0
        route_id = str(route.get("id") or route.get("model_id"))
        now = self.clock()
        hit = self.cache.get(route_id)
        if hit and hit[0] > now:
            return hit[1]
        value = self._fetch(route)
        self.cache[route_id] = (now + LOAD_CACHE_SEC, value)
        return value

    def _fetch(self, route: dict) -> Any:
        base = _server_root(route)
        if not base:
            return LOAD_UNKNOWN
        # The server kind is declared on the route, so a llama-server is never
        # probed with a vLLM metrics request (and vice versa): one request per
        # probe, and a 404 body cannot be mistaken for load.
        try:
            if str(route.get("server") or "") == "vllm":
                return _vllm_load(self._fetch_json(base + "/metrics"))
            slots = self._fetch_json(base + "/slots")
        except Exception:  # noqa: BLE001 -- any probe failure is "unknown"
            return LOAD_UNKNOWN
        if isinstance(slots, dict):
            slots = slots.get("slots")
        if not isinstance(slots, list):
            return LOAD_UNKNOWN
        busy = sum(1 for slot in slots if isinstance(slot, dict) and slot.get("is_processing"))
        return busy

    def _fetch_json(self, url: str):
        with self.urlopen(url, timeout=2) as resp:  # noqa: S310 -- operator-configured base
            body = resp.read(1 << 20)
        text = body.decode("utf-8", "replace") if isinstance(body, bytes) else str(body)
        try:
            return json.loads(text)
        except ValueError:
            return text


def _server_root(route: dict) -> str:
    """``http://<inventory address>:<port>`` for a local route; ``""``: unknown.

    llama-server's ``/slots`` and vLLM's ``/metrics`` live at the server ROOT,
    not under the OpenAI ``/v1`` prefix. The address comes from the operator's
    fleet inventory (``HIVE_FLEET_INVENTORY``) by the route's ``host`` name --
    never from the roster, never the bare hostname, never a guess.
    """
    try:
        port = int(route.get("port"))
    except (TypeError, ValueError):
        return ""
    if not 0 < port < 65536:
        return ""
    try:
        from hive.core import fleet_inventory

        addr = fleet_inventory.address(route.get("host"))
    except Exception:  # noqa: BLE001 -- no inventory: the load is unknown
        return ""
    if not addr:
        return ""
    if ":" in addr and not addr.startswith("["):
        addr = f"[{addr}]"  # IPv6 literal
    return f"http://{addr}:{port}"


def _vllm_load(text: str) -> Any:
    """Running+waiting requests from vLLM's Prometheus text (None: unparsable)."""
    running = waiting = None
    for line in text.splitlines():
        if line.startswith("vllm:num_requests_running"):
            running = _metric_value(line)
        elif line.startswith("vllm:num_requests_waiting"):
            waiting = _metric_value(line)
    if running is None:
        return LOAD_UNKNOWN
    return running + (waiting or 0)


def _metric_value(line: str) -> float | None:
    try:
        return float(line.rsplit(None, 1)[-1])
    except (IndexError, ValueError):
        return None


def route_load_fn(urlopen=None, clock=None):
    """A cached per-route load reader (``urlopen``/``clock`` injectable for tests)."""
    return _Probe(urlopen or urllib.request.urlopen, clock or time.time)


# ---------------------------------------------------------------------------
# Pairing.
# ---------------------------------------------------------------------------


def _available(entry: dict, health, load) -> bool:
    """Healthy and not saturated (unknown health is unhealthy: fail closed)."""
    try:
        if not health(entry):
            return False
    except Exception:  # noqa: BLE001 -- a broken check is not proof of health
        return False
    try:
        current = load(entry)
    except Exception:  # noqa: BLE001 -- unreadable load is saturated
        return False
    if current is None or current is LOAD_UNKNOWN:
        return False
    limit = int(entry.get("concurrency") or 1)
    return float(current) < limit


# ---------------------------------------------------------------------------
# Codex (operator 2026-10-31: "codex needs to be part of our review system").
#
# Codex is a reviewer route like any other -- family openai -- served ONLY by
# the confined local Hive Codex worker (kind codex, workspace-write limited to
# the job workspace, CERBERUS ``hive-worker-codex.service``). It is never an
# EIH route, never an Azure/AWS/GCP/OCI route and never the retired :4100
# gateway. PYTHIA holds the master OAuth token; nothing in this module logs
# in, refreshes or reads it -- the worker that owns the token runs the job.
#
# The gate every automatic dispatch goes through:
#
#   1. the config switch ``HIVE_REVIEW_CODEX_ENABLED`` (unset = on, but only
#      while the worker is online; 0/false/no/off = off);
#   2. the codex worker must be ONLINE (a review job of kind codex is only
#      claimable by it -- an offline worker would strand the review);
#   3. the quota guard: the plan usage must be readable and at least 30 % of
#      the share must remain, and no cooldown marker may be live (the worker
#      writes one when Codex reports a usage limit);
#   4. the concurrency cap of 1 the roster row carries.
#
# Priority: BELOW local and DeepSeek/M3 reviewers for bulk review, ABOVE
# everything for the hard lane (architecture or security-sensitive changes).
# ---------------------------------------------------------------------------


#: Spellings that mean OFF, whatever their case or surrounding whitespace.
_FALSY_WORDS = frozenset({"", "0", "0.0", "false", "no", "off"})


def _truthy(value: Any) -> bool:
    """Whether a switch is on: anything but an explicit falsy spelling.

    ``0``, ``False``, an empty string and ``0/false/no/off`` (any case, either
    side of whitespace) are OFF; anything else -- including an unset value the
    caller already defaulted -- is ON. ``str(value or "")`` used to erase
    ``0``/``False``/``""`` *before* the membership test, so all three read as
    the empty string and came back True: ``HIVE_REVIEW_CODEX_ENABLED=0`` could
    not turn Codex off except through the exact words.
    """
    if value is None or value is True or value is False:
        return bool(value)
    if isinstance(value, (int, float)):
        return bool(value)
    return str(value).strip().lower() not in _FALSY_WORDS


def _codex_flags(entry: dict | None) -> dict:
    """The ``flags.codex`` block of a roster entry ({} when absent)."""
    if not isinstance(entry, dict):
        return {}
    flags = entry.get("flags")
    block = flags.get("codex") if isinstance(flags, dict) else None
    return block if isinstance(block, dict) else {}


def is_codex_route(entry: dict | None) -> bool:
    """True for the Codex reviewer route: the KIND is codex and it is local."""
    if not isinstance(entry, dict):
        return False
    return str(entry.get("kind") or "").lower() == CODEX_WORKER_KIND or entry.get("id") == CODEX_ROUTE_ID


def codex_ladder(entry: dict | None = None) -> list[str]:
    """The automatic model ladder: gpt-6-luna, then gpt-6.1-terra, then gpt-6.2-sol.

    A roster with a retired or authorization-only model uses the current ladder.
    """
    entry = entry if entry is not None else next((e for e in load_roster() if is_codex_route(e)), None)
    ladder = [str(m).strip() for m in (_codex_flags(entry).get("ladder") or []) if str(m).strip()]
    if ladder and all(model in _CODEX_LADDER for model in ladder):
        return ladder
    return list(_CODEX_LADDER)


def codex_supported_models(entry: dict | None = None) -> tuple[str, ...]:
    """Models accepted for explicit dispatch, with legacy IDs for in-flight jobs."""
    return tuple(dict.fromkeys((*codex_ladder(entry), _CODEX_LEGACY_SOL, *_CODEX_AUTHORIZATION_MODELS)))


def codex_job_allowed(entry: dict | None, model: str, *, job: dict | None = None) -> bool:
    """Whether a codex review job may run ``model`` for ``job``.

    Accept ladder models and legacy Sol reviews already in flight. Either
    Astra version requires a matching ``codex_model_authorization`` on the job.
    """
    wanted = str(model or "").strip().lower()
    if not wanted:
        return False
    if wanted == _CODEX_LEGACY_SOL or wanted in codex_ladder(entry):
        return True
    if wanted not in _CODEX_AUTHORIZATION_MODELS:
        return False
    recorded = str((job or {}).get("codex_model_authorization") or "").strip().lower()
    return recorded == wanted


def codex_review_available(entry: dict | None = None, *, usage: Any = None) -> dict:
    """The Codex model a READY route would run: ``{"model", "ladder"}``.

    Never returns the authorization-only model: an automatic pick is always the
    first ladder rung (``gpt-6-luna``).
    """
    ladder = codex_ladder(entry)
    return {"model": ladder[0], "ladder": ladder}


def codex_cooldown_path(state_dir: str | None = None) -> Path:
    """Where the Codex usage-limit marker lives (worker state dir, or XDG)."""
    root = str(state_dir or "").strip()
    if not root:
        root = os.environ.get("HIVE_WORKER_STATE_DIR", "").strip() or os.path.join(
            os.environ.get("XDG_STATE_HOME", "").strip() or os.path.expanduser("~/.local/state"), "hive-worker"
        )
    return Path(os.path.expanduser(root)) / "cooldowns" / f"{CODEX_COOLDOWN_PROVIDER}.json"


def read_codex_cooldown(*, now: float | None = None, state_dir: str | None = None) -> dict | None:
    """The LIVE Codex cooldown marker, else None (expired/corrupt markers are inert)."""
    path = codex_cooldown_path(state_dir)
    try:
        marker = json.loads(path.read_text(encoding="utf-8"))
        expires_at = float(marker["expires_at"])
    except (OSError, ValueError, KeyError, TypeError):
        return None
    if float(time.time() if now is None else now) >= expires_at:
        return None
    return marker


def write_codex_cooldown(
    *,
    reason: str = "",
    model: str = "",
    ttl_secs: float = CODEX_COOLDOWN_SECS,
    now: float | None = None,
    state_dir: str | None = None,
) -> dict:
    """Write the Codex usage-limit marker the gate honours (never shortened)."""
    path = codex_cooldown_path(state_dir)
    now_epoch = float(time.time() if now is None else now)
    marker = {
        "provider": CODEX_COOLDOWN_PROVIDER,
        "model": str(model or ""),
        "created_at": now_epoch,
        "expires_at": now_epoch + float(ttl_secs),
        "reason": str(reason or "")[:500],
    }
    current = read_codex_cooldown(now=now_epoch, state_dir=state_dir)
    if current is not None:
        # ``read_codex_cooldown`` guarantees a live ``expires_at`` is a number,
        # but NOT that the marker's ``created_at`` is one (an older or hand-
        # written marker may carry a string, and a malformed created_at must
        # never take down the worker's usage-limit path). An unusable
        # created_at cannot shorten the marker: keep the one being written.
        try:
            prior_created = float(current.get("created_at"))
        except (TypeError, ValueError):
            prior_created = now_epoch
        marker["created_at"] = min(prior_created, now_epoch)
        marker["expires_at"] = max(float(current["expires_at"]), marker["expires_at"])
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(marker), encoding="utf-8")
    os.replace(tmp, path)
    return marker


def codex_gate(
    *,
    entry: dict | None = None,
    worker_online: bool | None,
    env: dict | None = None,
    usage: Any = None,
    now: float | None = None,
    state_dir: str | None = None,
) -> dict:
    """Whether an automatic Codex review may be dispatched, and why not.

    ``worker_online`` is the doctor's live view of the codex kind: ``None``
    means the bus could not say (fail closed as ``codex_worker_unknown``),
    ``False`` means it said the worker is not online. ``usage`` is the injected plan
    usage source returning ``{"remaining_pct": float}`` (or None when it cannot
    be read -- an unknown share fails closed). Returns
    ``{"allowed": bool, "reason": str, "model": str|None}`` with a reason from
    ``codex_disabled``, ``codex_worker_unknown``, ``codex_worker_offline``,
    ``codex_usage_unknown``,
    ``codex_quota_low``, ``codex_cooldown`` or ``""`` (allowed).
    """
    entry = entry if entry is not None else next((e for e in load_roster() if is_codex_route(e)), None)
    env = os.environ if env is None else env
    flags = _codex_flags(entry)
    minimum = float(flags.get("min_remaining_pct") or CODEX_MIN_REMAINING_PCT)
    model = codex_review_available(entry)["model"]

    def answer(allowed: bool, reason: str) -> dict:
        return {"allowed": allowed, "reason": reason, "model": model if allowed else None}

    if not _truthy(env.get(CODEX_ENABLED_ENV, "1")):
        return answer(False, "codex_disabled")
    if worker_online is None:
        # The doctor cannot see the worker list at all (bus down / probe
        # failed). That is not the same fact as "the codex worker is offline",
        # and it must never be read as permission: fail closed, but say which.
        return answer(False, "codex_worker_unknown")
    if not worker_online:
        return answer(False, "codex_worker_offline")
    if read_codex_cooldown(now=now, state_dir=state_dir) is not None:
        return answer(False, "codex_cooldown")
    try:
        reading = usage() if callable(usage) else usage
    except Exception:  # noqa: BLE001 -- a broken probe is an unknown share
        reading = None
    remaining = reading.get("remaining_pct") if isinstance(reading, dict) else None
    # A quota share is a FINITE number or nothing: ``inf`` would otherwise pass
    # the >= minimum test and open the gate on a reading that means "no data".
    # ``finite_load`` alone is not enough here because it accepts an infinite
    # float, and it is shared with the load reader where that is a separate
    # question. A numeric string ("45") is accepted rather than treated as an
    # unreadable share; anything else is unknown and fails closed.
    if isinstance(remaining, str) and remaining.strip():
        try:
            remaining = float(remaining)
        except ValueError:
            remaining = None
    if not isinstance(remaining, (int, float)) or isinstance(remaining, bool) or not math.isfinite(remaining):
        return answer(False, "codex_usage_unknown")
    if float(remaining) < minimum:
        return answer(False, "codex_quota_low")
    return answer(True, "")


#: Path components (case-insensitive) that make a change SECURITY-SENSITIVE:
#: security, auth, redaction and budget code (operator 2026-10-31).
_HARD_PATH_RES = (
    re.compile(r"(^|[/_.-])(security|secrets?|auth|authn|authz|oauth)($|[/_.-])", re.IGNORECASE),
    re.compile(r"(^|[/_.-])redact", re.IGNORECASE),
    re.compile(r"(^|[/_.-])budget", re.IGNORECASE),
    re.compile(r"(^|[/_.-])architect", re.IGNORECASE),
)


def review_lane(*, repo: str | None = None, paths: list[str] | None = None, kind: str | None = None) -> str:
    """``hard`` for architecture or security-sensitive work, else ``bulk``.

    The hard lane is where Codex is the FIRST reviewer (authoring review of
    architecture or a security/auth/redaction/budget change); everything else
    is bulk review, where local and DeepSeek/M3 reviewers come first.

    The REPO is part of what is being reviewed, not just a label: a change in
    a repo that itself names a security-sensitive area (``auth-service``,
    ``redaction-tools``) is hard-lane work even when the paths look ordinary.
    The repo name is matched against the SAME patterns as a path, so no
    approved repo (``APPROVED_REPOS``) escalates by accident.
    """
    parts = [str(kind or ""), str(repo or ""), *(str(p) for p in paths or [])]
    for pattern in _HARD_PATH_RES:
        if any(pattern.search(part) for part in parts):
            return LANE_HARD
    return LANE_BULK


def _reviewable(entry: dict, *, repo: str | None, author_routes: set[str], purpose: str = "review") -> bool:
    if (entry.get("flags") or {}).get("bounded_credit"):
        return False  # Only the control plane can attest a live, budget-aware credit worker.
    family = str(entry.get("family") or "")
    if family in FORBIDDEN_FAMILIES or family in NEVER_REVIEW_FAMILIES:
        return False
    model = entry.get("model_id")
    if _codex_authorization_only(model) or str(model or "").lower().startswith("mimo"):
        return False
    # hosted Muse never REVIEWS (operator 2026-11-24); other purposes (the decision-logic judge) keep it
    if purpose == "review" and never_reviews(model, entry.get("id")):
        return False
    if entry["id"] in author_routes:
        return False
    # Same reason as ``_bulk_key``: a hand-built route may carry no flags block.
    flags = entry.get("flags") if isinstance(entry.get("flags"), dict) else {}
    if isinstance(flags.get("seat"), dict) or str(entry.get("location") or "") == "seat":
        # A STUDIO seat (agy, Freebuff; 2026-11-10) is filled by its own seat daemon only: an automatic
        # pick would park children nobody else can claim whenever the daemon is paused.
        return False
    tier = flags.get("contributor_tier")
    # A contributor tier is allowed only on the operator-approved repos.
    return not (isinstance(tier, dict) and str(repo or "").strip() not in (tier.get("repos") or []))


def _int_flag(value: Any) -> int:
    """A roster flag as an int, 0 when it is absent or not a number.

    ``load_roster`` does not type-check ``flags`` (they are operator data), so
    a typo (``"priority": "high"``) would otherwise raise ValueError from
    ``int()`` in the middle of a sort and take the whole sweep down. A flag the
    roster cannot express is the default, which is what every missing flag
    already means.
    """
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int):
        return value
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return 0


def _bulk_key(entry: dict, lane: str = LANE_BULK) -> tuple:
    """Deterministic tie-break for a review LANE.

    Bulk: roster priority first (slow routes last, and Codex, which is lower
    priority than local and DeepSeek/M3 for bulk review, sorts behind them),
    then local before provider before eih, then id. Hard: ``hard_lane_priority``
    first, so Codex leads the authoring review of hard-lane work.
    """
    # ``load_roster`` normalises ``flags`` on every entry, but the pick is also
    # reached with hand-built routes (test doubles, probe callers), so a route
    # without the block sorts by its defaults instead of raising KeyError.
    flags = entry.get("flags") if isinstance(entry.get("flags"), dict) else {}
    if lane == LANE_HARD:
        hard = _int_flag(flags.get("hard_lane_priority"))
        return (-hard, -_int_flag(flags.get("priority")), entry["id"])
    priority = _int_flag(flags.get("priority"))
    if review_policy.enabled():
        # cost class, then strength (operator 2026-11-09); the rank table is the no-snapshot fallback
        return (
            review_policy.route_order_key(entry["id"], entry.get("model_id") or entry["id"]),
            -priority,
            {"local": 0, "provider": 1, "eih": 2}.get(str(entry.get("location")), 3),
            entry["id"],
        )
    return (
        review_rank(entry.get("model_id"), entry.get("id")),
        -priority,
        {"local": 0, "provider": 1, "eih": 2}.get(str(entry.get("location")), 3),
        entry["id"],
    )


def pick_reviewers(
    author_model: str,
    roster: list[dict] | None = None,
    health=None,
    load=None,
    *,
    co_authors: list[str] | None = None,
    repo: str | None = None,
    author_routes: list[str] | None = None,
    lane: str = LANE_BULK,
    codex_worker_online: bool | None = None,
    codex_usage: Any = None,
    codex_env: dict | None = None,
    codex_now: float | None = None,
    tier: str | None = None,
    strong_only: bool = False,
    automatic: bool = False,
    bounded_capabilities: frozenset[str] = frozenset(),
) -> list[dict]:
    """Ordered reviewer routes whose family differs from the author's.

    ``tier`` (``hive.review_policy``): only reviewers whose strength meets the tier's floor are returned
    (operator 2026-11-09: fewest reviews, local first), so the first review asked is one that can close the
    row -- amended 2026-11-11: a route whose ``flags.first_pass`` names the tier may take the row below the
    floor as the cheap first pass (its approve is ADVISORY and the strong review it triggers closes the row),
    sorted before the paid ladder, but never after an advisory approve of the head (``strong_only``: no weak
    review is asked twice for the same head).

    ``author_model`` is the model id, role id or agent alias the author ran as;
    ``co_authors`` are further author models known for the job (all of them are
    excluded by family). ``health(route) -> bool`` and ``load(route) -> int``
    are injected; unhealthy or saturated routes are skipped. ``lane`` orders the
    cross-family pick (``hard`` puts Codex first, ``bulk`` last).

    The Codex route is only an option when its GATE passes: the config switch,
    an online codex worker (``codex_worker_online``; ``None``/unset means the
    gate cannot vouch for a worker -- fail closed), the injected plan usage
    (``codex_usage``, a callable or a ``{"remaining_pct"}`` dict), no live
    cooldown marker and the route's own concurrency cap.

    An empty result means there is NO cross-family reviewer: the caller PARKS
    the row -- it must never fall back to the author's own family or to a
    self-review.
    """
    if not str(author_model or "").strip():
        # No author means no family to exclude: there is no cross-family
        # guarantee to give, so the row PARKS (never "any route will do").
        return []
    routes = _active_roster(list(roster if roster is not None else load_roster()))
    authors = [m for m in [author_model, *(co_authors or [])] if str(m or "").strip()]
    backer = str(author_model or "").split(":", 1)[-1].lower()
    author_routes = set(author_routes or [])
    if backer:
        author_routes.add(backer)
    blocked = {family_of(m) for m in authors}
    healthy = health or (lambda _route: True)
    loads = load or (lambda _route: 0)
    billing = review_policy.review_provider_billing() if review_policy.paid_review.admission_enabled() else {}
    codex_ok = None
    picked = []
    for entry in routes:
        if automatic and review_policy.paid_review.admission_enabled():
            contract = review_policy.paid_review.roster_contract(entry)
            bounded = bool(contract and contract.capability in bounded_capabilities)
            if review_policy.automatic_cp_review_reason(entry, billing, bounded_worker=bounded):
                continue
        if entry.get("family") in blocked:
            continue
        if not _reviewable(entry, repo=repo, author_routes=author_routes):
            continue
        if (
            tier is not None
            and not review_policy.reviewer_eligible(entry.get("model_id") or entry["id"], tier)
            and (strong_only or not review_policy.is_first_pass(entry.get("flags"), tier))
        ):
            # 2026-11-11: below the tier floor only the flagged first pass may take the row (advisory
            # approve), and only before one exists (strong_only: the strong review is what is wanted now).
            continue
        if is_codex_route(entry):
            # Every automatic Codex dispatch is behind the roster gate.
            if codex_ok is None:
                codex_ok = codex_gate(
                    entry=entry,
                    worker_online=codex_worker_online,
                    env=codex_env,
                    usage=codex_usage,
                    now=codex_now,
                )
            if not codex_ok["allowed"]:
                continue
        if not _available(entry, healthy, loads):
            continue
        picked.append(entry)
    # 2026-11-11: the cheap first-pass rung (flags.first_pass names the tier) sorts before the paid ladder
    first_pass = {
        id(entry) for entry in picked if tier is not None and review_policy.is_first_pass(entry.get("flags"), tier)
    }
    picked.sort(
        key=lambda route: (
            review_policy.REVIEW_BILLING_RANK.get(billing.get(route.get("provider_id")), 3),
            0 if id(route) in first_pass else 1,
            _bulk_key(route, lane),
        )
    )
    return picked


# ---------------------------------------------------------------------------
# Row state inside the triage queue.
# ---------------------------------------------------------------------------

#: Failure kinds that mean "the reviewer could not answer" -- retryable, and
#: NEVER an approval (a prose-only, empty, truncated, 503 or non-JSON review).
REVIEWER_FAILURE_KINDS = frozenset(
    {"review_busy", "review_timeout", "review_prose_only", "review_empty", "review_truncated", "review_http_503",
     "review_diff_too_large", "review_invalid_json", "review_author_empty", "review_deadline", "provider_error"}
)


def tried_route_names(state: dict, roster: list[dict]) -> set[str]:
    """Expand attempted routes to their roster IDs, model IDs and launch aliases."""
    names = set()
    for entry in state.get("tried", []) or []:
        if isinstance(entry, dict):
            for k in ("model_id", "route", "route_id"):
                value = entry.get(k)
                if not isinstance(value, str) or not value.strip():
                    continue  # skip None/empty: str(None) yields the literal "None"
                names.add(value.strip().lower())
    names.discard("")
    for route in roster:
        aliases = {str(route.get(k) or "").strip().lower() for k in ("id", "model_id", "launch")}
        aliases.update(str(role).strip().lower() for role in (route.get("roles") or []))
        aliases.discard("")
        if names.intersection(aliases):
            names.update(aliases)
    return names


def has_structured_verdict(evidence: Any, *, head_sha: str | None = None) -> bool:
    """True only when ``evidence`` carries a structured ``reviewers[].model`` verdict.

    The worker's answer to "did the reviewer actually review?": prose, an empty
    body, a truncated fragment, a 503 object or JSON without a reviewer list is
    NEVER an approval (operator 2026-10-31). A verdict naming a DIFFERENT head
    is a real review of the wrong commit -- also not a verdict for this head.
    """
    payload = evidence
    if isinstance(payload, dict) and isinstance(payload.get("result"), dict):
        payload = payload["result"]
    if not isinstance(payload, dict):
        return False
    if payload.get("http_status") == 503 or payload.get("status_code") == 503:
        return False
    entries = payload.get("reviewers")
    if not isinstance(entries, list) or not entries:
        return False
    models = []
    for entry in entries:
        if not isinstance(entry, dict):
            return False
        model = _named_reviewer_model(entry)
        if model is None:
            return False
        models.append(model)
    reviewed = str(payload.get("head_sha") or "").strip()
    if head_sha and reviewed and not same_head(reviewed, head_sha):
        return False
    return bool(models)


def same_head(left: Any, right: Any) -> bool:
    """Shas refer to the same commit (full or abbreviated, either direction).

    Abbreviated shas must be at least ``_MIN_SHA_PREFIX`` (7) characters: a 1- or
    2-character prefix would match almost any head (see ``hive/engine/envelope.py``).
    """
    a = str(left or "").strip().lower()
    b = str(right or "").strip().lower()
    if not a or not b:
        return False
    if a == b:
        return True
    if len(a) < _MIN_SHA_PREFIX or len(b) < _MIN_SHA_PREFIX:
        return False
    return a.startswith(b) or b.startswith(a)


def _named_reviewer_model(entry: dict) -> str | None:
    """A real reviewer model name from a structured verdict entry.

    Returns the model string, or ``None`` when it is empty or a placeholder
    (``(failed)``, ``unknown``, ``none``, ``auto``, ``reviewer``). A placeholder-only
    payload has no named reviewer and therefore is never a structured verdict.
    """
    model = str(entry.get("model") or entry.get("model_id") or "").strip().lower()
    if not model:
        return None
    if model in _PLACEHOLDER_MODELS:
        return None
    return model


def backoff_seconds(attempt: int) -> float:
    """Delay before review attempt ``attempt+1``: 15 min, 30 min, 1 h, ... <= 2 h."""
    step = max(0, int(attempt))
    return float(min(REVIEW_BACKOFF_SEC * (2**step), MAX_BACKOFF_SEC))


REVIEW_HEAD_LIFETIME_CAP = max(1, int(os.environ.get("HIVE_REVIEW_HEAD_LIFETIME_CAP", "4")))


def review_children_gate(children, repo, head_branch, head_sha, lane, now):
    """Pure cross-source-job gate for reviews of one delivered branch head."""
    from hive import review_verdict

    lane = str(lane or "zoder").strip().lower()
    matches = []
    for child in children or ():
        if not isinstance(child, dict):
            continue
        result = child.get("result") if isinstance(child.get("result"), dict) else {}
        recorded_sha = str(child.get("review_head_sha") or child.get("reviewed_head_sha") or child.get("head_sha") or "")
        if not recorded_sha:
            verdict = review_verdict.child_verdict(result)
            recorded_sha = str((verdict or {}).get("head") or "")
        if not recorded_sha:
            match = re.search(r"\bHEAD\s+([0-9a-f]{7,40})", str(child.get("description") or ""), re.I)
            recorded_sha = match.group(1) if match else ""
        if (
            str(child.get("repo") or ""),
            str(child.get("head_branch") or ""),
            recorded_sha,
        ) != (str(repo or ""), str(head_branch or ""), str(head_sha or "")):
            continue
        child_lane = str(child.get("review_lane") or "zoder").lower()
        if child_lane != lane:
            continue
        matches.append(child)
    active = next(
        (c for c in matches if str(c.get("status") or "").lower() in {"queued", "offered", "claimed", "running"}), None
    )
    if active:
        return {"decision": "adopt", "child_id": str(active.get("id") or "")}
    for child in matches:
        result = child.get("result") if isinstance(child.get("result"), dict) else {}
        verdict = review_verdict.child_verdict(result)
        normalized = review_verdict.normalize_verdict((verdict or {}).get("verdict"))
        verdicts = [
            review_verdict.normalize_verdict(item.get("verdict"))
            for item in result.get("reviewers", [])
            if isinstance(item, dict)
        ]
        accepted = normalized in {"approve", "request_changes"} or any(
            value in {"approve", "request_changes"} for value in verdicts
        )
        if has_structured_verdict(result, head_sha=head_sha) and accepted:
            return {"decision": "accepted", "child_id": str(child.get("id") or "")}
    terminal = [c for c in matches if str(c.get("status") or "").lower() in {"done", "failed", "cancelled", "dead-letter", "needs-review"}]
    failures = []
    for child in terminal:
        result = child.get("result") if isinstance(child.get("result"), dict) else {}
        verdict = review_verdict.child_verdict(result)
        normalized = review_verdict.normalize_verdict((verdict or {}).get("verdict"))
        verdicts = [
            review_verdict.normalize_verdict(item.get("verdict"))
            for item in result.get("reviewers", [])
            if isinstance(item, dict)
        ]
        accepted = normalized in {"approve", "request_changes"} or any(
            value in {"approve", "request_changes"} for value in verdicts
        )
        if not (has_structured_verdict(result, head_sha=head_sha) and accepted):
            failures.append(child)
    count = len(failures)
    if count >= REVIEW_HEAD_LIFETIME_CAP:
        return {"decision": "review_head_exhausted", "count": count}
    if failures:
        newest = max(float(c.get("ended_at") or c.get("finished_at") or c.get("updated_at") or 0) for c in failures)
        retry_at = newest + backoff_seconds(count - 1)
        if float(now) < retry_at:
            return {"decision": "review_head_backoff", "count": count, "next_attempt_at": retry_at}
    return {"decision": "submit"}


def make_review_state(
    author_model: str,
    tried: list[dict] | None,
    *,
    attempt: int = 0,
    next_attempt_at: float | None = None,
    now: float | None = None,
    author_family: str | None = None,
    parked_reason: str | None = None,
    last_failure: str | None = None,
) -> dict:
    """The ``result.review_state`` block for a row awaiting a cross-family review."""
    now = time.time() if now is None else float(now)
    entries = []
    for item in tried or []:
        if isinstance(item, dict) and item.get("model_id"):
            entry = {
                "model_id": str(item["model_id"]),
                "family": item.get("family") or family_of(str(item["model_id"])),
                "failure": str(item.get("failure") or ""),
                "at": item.get("at", now),
            }
            for key in ("attempt", "route", "review_job_id"):
                if key in item:
                    entry[key] = item[key]
            entries.append(entry)
    state = {
        "state": AWAITING_REVIEW,
        "author": str(author_model or ""),
        "author_family": author_family or family_of(str(author_model or "")),
        "tried": entries,
        "attempt": int(attempt),
        "max_attempts": MAX_REVIEW_ATTEMPTS,
        "next_attempt_at": next_attempt_at,
        "last_failure": last_failure,
        "updated_at": now,
    }
    if parked_reason:
        state["parked_reason"] = parked_reason
    return state


def review_state(job: dict) -> dict | None:
    """The ``awaiting_review`` block of a row, or None when the row is not one."""
    result = job.get("result") if isinstance(job, dict) else None
    if isinstance(result, (str, bytes)):
        # Some bus dialects hand ``result`` back as JSON text.
        try:
            result = json.loads(result)
        except ValueError:
            result = None
    result = result if isinstance(result, dict) else {}
    state = result.get("review_state")
    if not isinstance(state, dict):
        return None
    if str(state.get("state") or "") != AWAITING_REVIEW:
        return None
    return state


def awaiting_review_status(
    loop_teardown: str | None, *, exit_code: int, ready: bool, cancelled: bool
) -> tuple[str, str | None]:
    """Disposition for a loop that authored work but got no reviewer.

    ``reviewer_unavailable`` (a busy endpoint, a timeout, a 503) is the reviewer
    queue's problem, not the job's work: the branch is delivered and the row is
    ``needs-review``. Anything else keeps the worker's own mapping
    (``resolve_delivery_status``): a rescued branch is needs-review, a cancel or
    an author failure stays failed.
    """
    if cancelled:
        return "failed", "loop_unresolved"
    teardown = str(loop_teardown or "").strip().lower()
    if teardown == "reviewer_unavailable":
        return "needs-review", "reviewer_unavailable"
    if teardown == "author_failed":
        # The AUTHOR failed: delivering a branch does not make the work done.
        return "failed", "loop_unresolved"
    if exit_code == 0:
        return ("done", None) if ready else ("needs-review", "completion_evidence_missing")
    if ready:
        return "needs-review", "loop_unresolved_work_rescued"
    return "failed", "loop_unresolved"


def awaiting_review_reason(job: dict) -> str:
    """The human-readable reason a row is waiting, for the triage listing."""
    state = review_state(job) or {}
    # A block written by a bus dialect or a partial repair may hold a non-list
    # ``tried``: the listing renders the row instead of failing (2026-10-31).
    rounds = state.get("tried") if isinstance(state.get("tried"), list) else []
    tried = ", ".join(
        f"{t.get('model_id')}({t.get('failure') or 'unavailable'})" for t in rounds if isinstance(t, dict)
    )
    base = "reviewer unavailable" if tried else "no cross-family reviewer attempted"
    family = state.get("author_family") or "unknown"
    text = f"{base}: author family {family}"
    if tried:
        text += f"; tried {tried}"
    # The last recorded outcome (``reviewer_unavailable``, ``review_busy``, ...)
    # is what an operator reading the triage listing needs most.
    if state.get("last_failure"):
        text += f"; last failure {state['last_failure']}"
    if state.get("parked_reason"):
        text += f"; {state['parked_reason']}"
    next_at = state.get("next_attempt_at")
    if isinstance(next_at, (int, float)) and next_at:
        text += f"; next attempt at {time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(next_at))}"
    return text


def triage_reason(job: dict) -> str | None:
    """``review-queue: ...`` when the row is an awaiting_review row, else None."""
    state = review_state(job)
    if state is None:
        return None
    return f"review-queue: {awaiting_review_reason(job)}"


def attempts_remain(state: dict | None) -> bool:
    """Attempts left: an unreadable ``attempt`` counts as 0 (never raises)."""
    if not state:
        return False
    attempt = state.get("attempt") if _is_int(state.get("attempt")) else 0
    limit = state.get("max_attempts") if _is_int(state.get("max_attempts")) else MAX_REVIEW_ATTEMPTS
    return attempt < limit


def in_backoff(state: dict | None, now: float | None = None) -> bool:
    if not state:
        return False
    next_at = state.get("next_attempt_at")
    if not isinstance(next_at, (int, float)) or isinstance(next_at, bool) or not next_at:
        return False
    return float(next_at) > (time.time() if now is None else float(now))


def is_parked(state: dict | None) -> bool:
    """Parked: no cross-family reviewer is available (never a self-review)."""
    return bool(state and state.get("parked_reason") == "no_cross_family_reviewer")


def is_resolved(state: dict | None) -> bool:
    """A review finished: approved, or changes handed back to the author."""
    return bool(state and (state.get("approved") or state.get("request_changes")))


def finite_load(value: Any) -> bool:
    """A usable load reading (not unknown, not NaN)."""
    return value is not LOAD_UNKNOWN and isinstance(value, (int, float)) and not math.isnan(value)


# ---------------------------------------------------------------------------
# Adopting legacy rows (operator 2026-10-31).
# ---------------------------------------------------------------------------
# The queue can only advance a row that carries ``result.review_state``, and
# only the new worker line writes that block. The deployed workers still run the
# older ``deploy/hive-canonical`` line, so their needs-review rows were invisible
# to the sweep: production logged ``review_queue scanned=0 submitted=0`` while
# thirteen rows sat unapproved. A legacy row is ADOPTED -- its review_state is
# built FROM the row, in pure data, status untouched.

#: Why a legacy row was adopted: the shape its ``result`` records.
ADOPTION_NO_REVIEWER = "no_reviewer"
ADOPTION_DID_NOT_APPROVE = "review_did_not_approve"
ADOPTION_SUPERSEDED_HEAD = "review_superseded_head"
#: The review_state fields a consumer reads. A block missing any is a partial
#: write, so such a row is adopted again instead of skipped forever.
ADOPTION_REQUIRED_FIELDS = ("author", "attempt", "max_attempts")


def _result_dict(value: Any) -> dict:
    """``result`` as a dict, tolerating the bus dialect that stores JSON text."""
    if isinstance(value, (str, bytes)):
        try:
            value = json.loads(value)
        except ValueError:
            return {}
    return value if isinstance(value, dict) else {}


def verdict_word(value: Any) -> str:
    """Lower-case verdict with ``-`` read as ``_`` (``request-changes`` == ``request_changes``)."""
    return str(value or "").strip().lower().replace("-", "_")


def _reviewer_name(entry: dict) -> str:
    return str(entry.get("model") or entry.get("model_id") or entry.get("reviewer_model") or "").strip()


def _evidence_dicts(result: dict) -> list[dict]:
    """Every dict on a row that may record a review round (reading order)."""
    out: list[dict] = []

    def add(value):
        if isinstance(value, dict):
            out.append(value)

    add(result.get("review_evidence"))
    add(result.get("reviewer"))
    for key in ("hive_reviews", "review_rounds", "reviews"):
        for entry in result.get(key) or []:
            add(entry)
    loop = result.get("loop_result")
    if isinstance(loop, dict):
        for entry in loop.get("verdicts") or []:
            add(entry)
        add(loop.get("teardown"))
    for entry in result.get("result_history") or []:
        add(entry)
    return out


def worker_review_sources(result: dict) -> list[dict]:
    """Normalize delivery reviews from both worker generations, never brief reviews.

    Old workers attach the delivered HEAD beside review_evidence rather than
    inside it. Preserve an explicit evidence head; never substitute the parent
    head or a SHA quoted in a task/log. A differing delivered head still needs
    the doctor's existing descendant/overreach check before it can count.
    """
    head = str(result.get("head_sha") or "").strip()
    evidence = result.get("review_evidence")
    if isinstance(evidence, dict) and evidence.get("reviewers"):
        explicit = [str(evidence[key]).strip() for key in ("head_sha", "head", "reviewed_head") if evidence.get(key)]
        if any(not same_head(value, explicit[0]) for value in explicit[1:]):
            return [{"reviewers": []}]
        return [{**evidence, "head_sha": explicit[0] if explicit else head}]
    record = result.get("reviewer")
    records = []
    if isinstance(record, dict) and record.get("source") == "zoder_verdict":
        records = [record]
    if not records:
        rounds = result.get("hive_reviews")
        records = (
            [
                entry
                for entry in rounds
                if isinstance(entry, dict)
                and entry.get("stage") == "delivery"
                and entry.get("source") == "zoder_verdict"
            ]
            if isinstance(rounds, list)
            else []
        )
    if not records or any(not known_family(family_of(_reviewer_name(record))) for record in records):
        return []
    return [{"reviewers": records, "head_sha": head}]


def _structured_approve_for_head(result: dict, head: str) -> bool:
    """A structured ``reviewers[]`` approve naming EXACTLY ``head``."""
    for evidence in [result, *_evidence_dicts(result)]:
        entries = evidence.get("reviewers")
        if not isinstance(entries, list) or not entries:
            continue
        words = [verdict_word(entry.get("verdict")) for entry in entries if isinstance(entry, dict)]
        if "approve" not in words or any(w in ("request_changes", "blocked") for w in words):
            continue
        reviewed = ""
        for key in ("head_sha", "head", "reviewed_head"):
            if isinstance(evidence.get(key), str) and evidence[key].strip():
                reviewed = evidence[key].strip()
                break
        if head and reviewed and same_head(reviewed, head):
            return True
    return False


def legacy_review_failure(result: dict) -> str | None:
    """The structured failure kind a legacy row's ``result`` records, or None."""
    texts = []
    for evidence in _evidence_dicts(result):
        for key in ("failure", "failure_reason", "verdict", "error", "final_verdict", "reason"):
            if isinstance(evidence.get(key), str):
                texts.append(evidence[key].lower())
    for key in ("failure_reason", "error", "verdict", "error_message"):
        if isinstance(result.get(key), str):
            texts.append(result[key].lower())
    haystack = " ".join(texts)
    for marker in EMPTY_DIFF_MARKERS:
        if marker in haystack:
            return "empty_diff"
    for needle, kind in (
        ("no review chunks", "review_busy"),
        ("reviewer_unavailable", "reviewer_unavailable"),
        ("reviewer unavailable", "reviewer_unavailable"),
        ("review_busy", "review_busy"),
        ("review_timeout", "review_timeout"),
        ("timeout", "review_timeout"),
        ("timed out", "review_timeout"),
        ("prose", "review_prose_only"),
        ("truncat", "review_truncated"),
        ("empty", "review_empty"),
        ("503", "review_http_503"),
    ):
        if needle in haystack:
            return kind
    return None


def legacy_review_tried(result: dict) -> list[dict]:
    """``tried[]`` for an adopted row, from the reviewer/rounds its result records.

    Only NAMES are read from the row (the reviewer a round named); the failure
    kind is classified here, so a row can never inject its own outcome.
    """
    failure = legacy_review_failure(result)
    tried: list[dict] = []
    seen: set[str] = set()
    for evidence in _evidence_dicts(result):
        model = _reviewer_name(evidence)
        if not model or model.lower() in seen:
            continue
        seen.add(model.lower())
        tried.append({"model_id": model, "failure": failure or "review_reported"})
    return tried


#: deepest nesting of author lists/objects read; anything deeper is refused as an unknown author
_AUTHOR_MODELS_MAX_DEPTH = 8
_AUTHOR_TOO_DEEP = "unparseable-author-too-deep"


def author_models(claimed_model: Any, result: Mapping[str, Any] | None) -> list[str]:
    """EVERY author id a row records: ``claimed_model`` plus ``models.author(s)``, ``author_model`` and ``author``
    (strings, lists of strings, or objects with a model/name/id). ``review_queue.legacy_author_model`` answers only
    the first of them, so a row claimed by qwen38 that Claude co-authored looked clean (lane B review M2)."""
    out: list[str] = []

    def add(value: Any, depth: int = 0) -> None:
        if depth > _AUTHOR_MODELS_MAX_DEPTH and isinstance(value, (str, list, tuple, Mapping)):
            # an author structure nested this deep is not a real record: name an id no family table knows, so the
            # Claude seat refuses the row (author_family_route) instead of recursing into an unhandled 500
            out.append(_AUTHOR_TOO_DEEP)
            return
        if isinstance(value, str):
            if value.strip():
                out.append(value.strip())
        elif isinstance(value, (list, tuple)):
            for item in value:
                add(item, depth + 1)
        elif isinstance(value, Mapping):
            for key in ("model", "name", "id"):
                add(value.get(key), depth + 1)

    result = result if isinstance(result, Mapping) else {}
    models = result.get("models") if isinstance(result.get("models"), Mapping) else {}
    for candidate in (
        claimed_model,
        models.get("author"),
        models.get("authors"),
        result.get("author_model"),
        result.get("author"),
    ):
        add(candidate)
    return out


def legacy_author_model(job: dict, result: dict | None = None) -> str:
    """The author model a legacy row names: ``claimed_model`` then ``result`` fields.

    ``claimed_model`` is the AUTHOR route of the job (hive/review_record.py); the
    result's ``models.author`` / ``author_model`` are the older line's fallbacks.
    No author recorded answers "" -- the caller PARKS, it never guesses.
    """
    result = result if isinstance(result, dict) else {}
    models = result.get("models") if isinstance(result.get("models"), dict) else {}
    for candidate in (
        job.get("claimed_model"),
        models.get("author"),
        result.get("author_model"),
        result.get("author"),
    ):
        if isinstance(candidate, str) and candidate.strip():
            return candidate.strip()
    return ""


def legacy_effective_head(job: dict, result: dict | None = None) -> str:
    """The head a legacy row delivered: ``result.head_sha``, ``result.head``, the row, the last commit.

    ``result.head`` is a real delivery spelling (the driver's own delivery receipt
    writes it); reading only ``head_sha`` adopted a legacy row with an EMPTY head,
    which the queue then re-adopted on every pass (2026-11-08).
    """
    result = result if isinstance(result, dict) else {}
    for value in (
        result.get("head_sha"),
        result.get("head"),
        job.get("head_sha") if isinstance(job, dict) else None,
    ):
        if isinstance(value, str) and value.strip():
            return value.strip()
    for entry in reversed(result.get("commits") if isinstance(result.get("commits"), list) else []):
        sha = entry.get("sha") if isinstance(entry, dict) else entry
        if isinstance(sha, str) and sha.strip():
            return sha.strip()
    return ""


def _is_int(value: Any) -> bool:
    """A real integer (bools are not counts); ``"3"`` is a string, not a count."""
    return isinstance(value, int) and not isinstance(value, bool)


def state_problem(state: dict | None) -> str:
    """Why a review_state block cannot be advanced as written; "" when it can.

    The fields the advance reads must be PRESENT and of the right shape:
    ``author`` a string, ``attempt``/``max_attempts`` integers (a block the
    worker wrote always has them; a partial write, a hand edit or a bus dialect
    that stringified the JSON does not). Naming the defect lets the caller both
    refuse the block and record what it repaired (review 2026-10-31).
    """
    if not isinstance(state, dict):
        return "no_state"
    missing = [field for field in ADOPTION_REQUIRED_FIELDS if field not in state]
    if missing:
        return "missing:" + ",".join(missing)
    malformed = [field for field in ("attempt", "max_attempts") if not _is_int(state.get(field))]
    if malformed:
        return "malformed:" + ",".join(malformed)
    if not isinstance(state.get("author"), str):
        return "malformed:author"
    if not isinstance(state.get("tried", []), list):
        return "malformed:tried"
    return ""


def usable_review_state(job: dict) -> dict | None:
    """The row's review_state ONLY when it is complete enough to advance.

    ``review_state()`` answers "is this row in the queue"; this answers "can a
    sweep act on it". A block missing a field the advance reads (author,
    attempt, max_attempts), or carrying one of the wrong shape, is a partial
    write: None here, and ``needs_adoption`` then REPAIRS it -- it is never a
    reason to skip the row forever (review 2026-10-31).
    """
    state = review_state(job)
    if state_problem(state):
        return None
    return state


# ---------------------------------------------------------------------------
# Review chains: a review job is never itself reviewed (PYTHIA 2026-11-01).
# ---------------------------------------------------------------------------

#: The kind prefix every review job carries (doctor follow-up, review queue,
#: Codex lane alike).
REVIEW_KIND_PREFIX = "review:"
#: The deepest a review child may sit below its work row, whatever the kinds
#: along the way say: work row -> child (hop 1) -> its review (hop 2).
MAX_REVIEW_CHAIN_HOPS = 2

#: Why :func:`review_chain_refusal` refused a review child.
REFUSE_REVIEW_OF_REVIEW = "review_of_review"
REFUSE_CHAIN_TOO_DEEP = "review_chain_too_deep"
REFUSE_CHAIN_UNREADABLE = "review_chain_unreadable"


def is_review_kind(job: Any) -> bool:
    """Whether ``job`` is itself a review job (its kind starts ``review:``).

    Live incident 2026-11-01: a review job that ended needs-review was treated
    as finished work waiting for review, and every review of it ended the same
    way -- a ten-deep review-of-review chain, one new row per sweep. Matched
    case-insensitively: the bus writes lowercase kinds, but ``Review:`` is the
    same child and must not be reviewed twice over a capital R."""
    if not isinstance(job, dict):
        return False
    return str(job.get("kind") or "").strip().lower().startswith(REVIEW_KIND_PREFIX)


def carries_own_delivery(job: dict) -> bool:
    """Whether a WORK row carries delivered work of its own: its own commits or
    its own changed files (the one definition beside :func:`is_empty_delivery`).

    A review child records the reviewed head but delivers nothing of its own;
    so does a mislabelled review row -- the 2026-11-01 incident's shape, which
    the chain walk below therefore never trusts as an anchor."""
    if not isinstance(job, dict) or is_review_kind(job):
        return False
    res = _result_dict(job.get("result"))
    commits = res.get("commits")
    files = res.get("files_changed")
    return bool(isinstance(commits, list) and commits) or bool(isinstance(files, list) and files)


def _chain_hop(row: dict, parent: dict | None) -> bool:
    """Whether ``row`` is a CHAIN hop rather than an anchor (2026-11-11 10:06Z).

    A review row always is.  A "work" row is one when it carries no delivery
    of its own: no commits and no changed files, no recorded head, or only
    ``parent``'s recorded head re-labelled (a mislabelled copy: the 2026-11-01
    shape).  Only a delivered work row of its own anchors a fix-round chain."""
    if is_review_kind(row):
        return True
    if not carries_own_delivery(row):
        return True
    res = _result_dict(row.get("result"))
    head = str(res.get("head_sha") or "").strip().lower()
    if not head:
        return True  # absence of proof is not proof of one's own delivery
    pres = _result_dict((parent or {}).get("result"))
    parent_head = str(pres.get("head_sha") or "").strip().lower()
    return head == parent_head


def review_chain_refusal(job: dict, get_job) -> str:
    """Why a review child must NOT be created for ``job``, or ``""``.

    * ``job`` is itself a review job: :data:`REFUSE_REVIEW_OF_REVIEW`;
    * the new review child would sit more than :data:`MAX_REVIEW_CHAIN_HOPS`
      chain hops below the nearest delivered work row of its own:
      :data:`REFUSE_CHAIN_TOO_DEEP` (a cycle counts as too deep).  Only chain
      hops count -- a review row, or a "work" row carrying no delivery of its
      own -- and the new child is one of them, so a review of a genuine work
      row is allowed at any fix-round depth while the 2026-11-01 mislabelled
      chain stays capped (orchestrator 2026-11-11 10:06Z);
    * the chain cannot be read: :data:`REFUSE_CHAIN_UNREADABLE` (fail closed --
      the row only waits for the next sweep).

    ``get_job(job_id)`` returns the row, ``None`` when the bus no longer has it
    (a purged ancestor ends the walk: that row is the root), and raises when
    the bus cannot answer."""
    if is_review_kind(job):
        return REFUSE_REVIEW_OF_REVIEW
    seen = {str(job.get("id") or "")}
    hops = 1  # the new review child itself
    current = job
    parent = str(job.get("parent_job_id") or "").strip()
    while parent:
        if parent in seen:
            return REFUSE_CHAIN_TOO_DEEP
        seen.add(parent)
        try:
            row = get_job(parent)
        except Exception:  # noqa: BLE001 -- an unreadable chain is not a shallow one
            return REFUSE_CHAIN_UNREADABLE
        if row is not None and not isinstance(row, dict):
            return REFUSE_CHAIN_UNREADABLE
        if not _chain_hop(current, row if isinstance(row, dict) else None):
            break  # a delivered work row of its own: the anchor
        hops += 1
        if hops > MAX_REVIEW_CHAIN_HOPS:
            return REFUSE_CHAIN_TOO_DEEP
        if row is None:
            break  # a purged parent is the chain root
        current = row
        parent = str(row.get("parent_job_id") or "").strip()
    return ""


def is_empty_delivery(job: dict) -> bool:
    """Whether a WORK row delivered nothing: the branch is the base, untouched.

    All of: no commits, no changed files, and a recorded ``head_sha`` that
    equals the recorded ``base_sha``. A row missing either sha is NOT called
    empty (absence of proof is not proof), and a review/verify/triage row never
    is. The one definition: the doctor (``doctor_remediation``), the adoption
    below and the bus review dispatch all read this."""
    if not isinstance(job, dict):
        return False
    kind = str(job.get("kind") or "")
    if is_review_kind(job) or kind.startswith(("review:", "triage:", "verify:")):
        return False
    res = _result_dict(job.get("result"))
    commits = res.get("commits")
    files = res.get("files_changed")
    if not isinstance(commits, list) or commits or not isinstance(files, list) or files:
        return False
    head = str(res.get("head_sha") or "").strip().lower()
    base = str(res.get("base_sha") or "").strip().lower()
    return bool(head) and head == base


#: zoder's empty-review text and the worker's empty-delivery text: a row whose
#: evidence carries one of these has NOTHING to review -- not a reviewer outage.
#: The one definition: ``loop_outcome``'s classification, the doctor's S1
#: detector, ``legacy_review_failure`` and the review dispatch's close all read
#: this (operator 2026-11-10: "never classify it reviewer_unavailable").
EMPTY_DIFF_MARKERS = (
    "no review chunks were generated",
    "review incomplete: no review chunks",
    "no commits on top of base",
)


def evidence_says_nothing_to_review(result: dict) -> bool:
    """Whether a result's failure-ish text carries an empty-diff marker."""
    if not isinstance(result, dict):
        return False
    blob = " ".join(
        str(result.get(k) or "") for k in ("error", "failure_reason", "tail", "raw", "note", "verdict")
    ).lower()
    return any(marker in blob for marker in EMPTY_DIFF_MARKERS)


def empty_diff_close_reason(job: dict) -> tuple[str, dict] | None:
    """Why ``job``'s review must CLOSE (nothing to review / already merged), or None.

    The close-side twin of :func:`is_empty_delivery` (same module: the one
    definition of "there is no review to run here"). Operator 2026-11-10:
    "before dispatching a review, if head is already in the base (or the diff is
    empty) close the review as nothing-to-review/merged with evidence instead of
    running zoder". Returns ``(reason, closure_evidence)`` with ``reason``
    ``"merged_into_target"`` or ``"nothing_to_review"``, or None when a review
    is due. This reads the row's own evidence; the dispatch's head-keyed
    dead-review check covers the marker that only a review child carries.
    """
    if not isinstance(job, dict):
        return None
    res = _result_dict(job.get("result"))
    head = str(res.get("head_sha") or job.get("head_sha") or "").strip()
    branch = str(job.get("head_branch") or "").strip()
    evidence = {"head_sha": head, "head_branch": branch, "by": "review_dispatch/close"}
    if res.get("head_merged_into_target") is True:
        return "merged_into_target", {**evidence, "reason": "merged_into_target"}
    if is_empty_delivery(job):
        return "nothing_to_review", {**evidence, "reason": "nothing_to_review"}
    commits, files = res.get("commits"), res.get("files_changed")
    if isinstance(commits, list) and not commits and isinstance(files, list) and not files:
        return "nothing_to_review", {**evidence, "reason": "nothing_to_review"}
    if evidence_says_nothing_to_review(res):
        return "nothing_to_review", {**evidence, "reason": "nothing_to_review"}
    return None


def _approval_covers_head(block: Any, head: str) -> bool:
    """An approval block (``approved``/``approved_mergeable``) naming ``head`` with a reviewer."""
    if not isinstance(block, dict) or not block.get("reviewers"):
        return False
    named = block.get("head_sha")
    return bool(head) and isinstance(named, str) and same_head(named, head)


def needs_adoption(job: dict) -> tuple[bool, str]:
    """Whether a needs-review row should be adopted, and the shape it records.

    Not adopted: no pushed head branch; the queue owns a COMPLETE row; a review
    is in flight; an approve already covers the delivered head (a LATER head is
    a different review and is adopted again). Otherwise the row is legacy, and
    the reason names its shape -- ``review_state_partial`` for a block the queue
    wrote but cannot advance (it is repaired, not skipped; review 2026-10-31,
    high) -- or the recorded failure kind (``reviewer_unavailable``,
    ``review_prose_only``, a 503 ...), ``review_superseded_head`` (evidence for
    an older head), ``review_did_not_approve`` or ``no_reviewer``.

    A review job (kind ``review:``) is never adopted: it IS a review, and
    adopting it queues a review of the review (PYTHIA 2026-11-01).
    """
    if not isinstance(job, dict) or not str(job.get("head_branch") or "").strip():
        return False, ""
    if is_review_kind(job):
        return False, ""
    result = _result_dict(job.get("result"))
    if is_empty_delivery(job):
        # Nothing was delivered: the author is rerun, never reviewed (live
        # 2026-11-03, 01a1a219: an empty run adopted as "reviewer_unavailable"
        # was reviewed and recorded approved_mergeable on head == base).
        return False, ""
    state = review_state(job)
    if state is not None and state.get("review_job_id"):
        return False, ""  # a review is in flight: never a second one
    if state is not None and state.get("approved"):
        return False, ""  # already approved
    head = legacy_effective_head(job, result)
    if _structured_approve_for_head(result, head):
        return False, ""
    raw = result.get("review_state")
    if (
        isinstance(raw, dict)
        and not state_problem(raw)
        and any(_approval_covers_head(raw.get(k), head) for k in ("approved_mergeable", "approved"))
    ):
        # ``review_state()`` only admits the in-flight ``awaiting_review`` shape,
        # so a COMPLETE block the doctor already resolved (``approved_mergeable``)
        # read as "no block" and the row was re-adopted, wiping the approval and
        # buying a second strong review of the same head (live 2026-11-03,
        # 01a19873: approved at b714ad439663, re-adopted 80 s later as
        # review_superseded_head). An approval of the delivered head is final.
        return False, ""
    # A legacy row (no block at all) and a PARTIAL block take the same path:
    # the block is rebuilt from the row. Only a complete block means "owned".
    if state is not None and not state_problem(state):
        return False, ""
    failure = legacy_review_failure(result)
    if failure:
        return True, failure
    has_review = bool(
        result.get("review_evidence")
        or result.get("reviewer")
        or result.get("hive_reviews")
        or result.get("review_rounds")
        or (isinstance(result.get("loop_result"), dict) and result["loop_result"].get("verdicts"))
    )
    if not has_review:
        return True, ADOPTION_NO_REVIEWER
    heads = []
    for evidence in _evidence_dicts(result):
        for key in ("head_sha", "head", "reviewed_head"):
            if isinstance(evidence.get(key), str) and evidence[key].strip():
                heads.append(evidence[key].strip())
    if heads and head and not any(same_head(h, head) for h in heads):
        return True, ADOPTION_SUPERSEDED_HEAD
    return True, ADOPTION_DID_NOT_APPROVE


def adoption_review_state(job: dict, *, now: float | None = None) -> dict | None:
    """The ``review_state`` an adopted legacy row gets, or None (not adoptable).

    Built FROM the row: author/family from ``claimed_model``/``result``,
    ``tried[]`` from the reviewer its result recorded, attempt 0 (a legacy row
    spent no queue attempts). ``adopted_from``/``adopted_head`` record the
    provenance of the block, so a later reader can tell an adopted row from one
    the worker tagged.

    A PARTIAL block on the row is repaired rather than skipped (review
    2026-10-31, high). Whatever of it is still trustworthy is kept -- the author
    it named, the attempts it spent, a pending backoff and a parked_reason -- so
    a repair neither re-forges a known author nor spends the retry budget twice;
    the defect is recorded in ``adopted_from``/``repaired_from``.
    """
    adopt, reason = needs_adoption(job)
    if not adopt:
        return None
    result = _result_dict(job.get("result"))
    partial = review_state(job)
    problem = state_problem(partial) if partial is not None else ""
    if partial is not None and not problem:
        return None  # complete: nothing to repair
    author = ""
    attempt = 0
    if partial is not None:
        if isinstance(partial.get("author"), str) and partial["author"].strip():
            author = partial["author"].strip()
        if _is_int(partial.get("attempt")):
            attempt = partial["attempt"]
    author = author or legacy_author_model(job, result)
    tried = legacy_review_tried(result)
    if partial is not None and isinstance(partial.get("tried"), list):
        kept = [entry for entry in partial["tried"] if isinstance(entry, dict) and entry.get("model_id")]
        if kept and not tried:
            tried = kept
    state = make_review_state(
        author,
        tried,
        attempt=attempt,
        last_failure=(partial or {}).get("last_failure") or reason or None,
        now=now,
    )
    if partial is not None:
        next_at = partial.get("next_attempt_at")
        if isinstance(next_at, (int, float)) and not isinstance(next_at, bool):
            state["next_attempt_at"] = next_at
        if isinstance(partial.get("parked_reason"), str) and partial["parked_reason"]:
            state["parked_reason"] = partial["parked_reason"]
        if isinstance(partial.get("review_job_id"), str) and partial["review_job_id"]:
            state["review_job_id"] = partial["review_job_id"]
        state["repaired_from"] = problem
        state["adopted_from"] = f"partial-review-state:{problem}"
    else:
        state["adopted_from"] = f"legacy-needs-review:{reason or 'unknown'}"
    state["adopted_head"] = legacy_effective_head(job, result)
    return state
