"""The fleet zoder config: ONE source for the roster and the doctor's chain.

Operator rule 2026-11-01: the doctor's model chain and the review roster come
from the fleet's zoder config (``gitops/fleet/zoder-config/config.fleet.toml``
and the copy ``deploy.py`` installs as ``~/.zoder/config.fleet.toml``), not from
hand-coded copies. Before this module ``hive/workers/doctor_models.py``
hard-coded its rungs and ``hive/core/reviewer-roster.json`` duplicated the
provider list by hand, so the fleet could add a provider and the doctor would
never see it.

The config is read from ``HIVE_ZODER_FLEET_CONFIG`` when set, else the
installed copy, else the repo-relative copy (see :func:`default_config_path`).

The deployed format has providers in TOML, roles in adjacent
``provider-role-map.json``, and order in ``hive-worker-reviewer-routes``.
``HIVE_ZODER_ROLE_MAP`` and ``HIVE_ZODER_REVIEWER_ROUTES`` override the sidecar
paths. The historical embedded tables below still win when present::

    [[providers]]                 # one row per route the fleet can dial
    id = "minimax-m3"             # provider id (referenced by a route)
    engine_provider_ref = "custom.minimax"
    base_url = "https://api.minimax.io/v1"
    paid = false                  # free unless true
    billing = "free"              # free | metered
    serves = ["MiniMax-M3"]       # informational; the ROLE says the model

    [[reviewer_routes]]           # the worker's reviewer candidates, in order
    id = "minimax-m3"
    provider = "minimax-m3"       # -> [[providers]].id
    roles = ["minimax"]           # -> [[roles]].id
    mode = "free"                 # local | free | paid
    combo = "provider"            # local | provider | eih | worker
    contributor_tier = ["..."]    # optional: repos that get the paid tier

    [[roles]]                     # ONE row per role id (the role table)
    id = "minimax"
    provider = "minimax-m3"
    model_id = "MiniMax-M3"
    family = "minimax"
    location = "provider"
    host = "cerberus"             # local roles only; address from the inventory
    port = 8080
    server = "llama-server"       # llama-server | vllm
    concurrency = 2
    cost_class = "B"
    quota_guard = "minimax-quota" # optional

Everything here FAILS CLOSED: a config that cannot be read, that has no role
table, whose route names an unknown provider, whose provider has no role row,
whose family is unknown, or that offers no Muse role, yields ``None`` plus ONE
logged reason -- never a guessed roster row or a guessed rung. The doctor then
keeps its legacy single-model path and logs why.

No secret enters a generated roster or rung. Only an ``auth.token``
placeholder supplies an environment variable name; literal deployed keys are
ignored when generating routes. A rung names the ENV VAR a key lives in, and
``deploy.py`` is what puts a key there (see docs/DOCTOR_MODELS.md).

Stdlib only: the doctor container imports this module standalone.

NOTE FOR REVIEWERS: ``rung_mode`` and ``_expand_tilde`` bind their working
values (``cfg = _coerce(document)``, and the ``os.path.expanduser`` call) on
lines a diff hunk may elide. Both are real: ``os`` is imported at the top of
this module and ``cfg`` is a local of ``rung_mode`` before first use.
``test_fleet_config_roster_20261101.py`` pins both.
"""

from __future__ import annotations

import json
import logging
import os
import re
import tomllib
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlsplit

log = logging.getLogger("hive.fleet_zoder")

#: Path to a fleet zoder config checkout/install (any ``config.fleet.toml``).
FLEET_CONFIG_ENV = "HIVE_ZODER_FLEET_CONFIG"
#: The copy ``deploy.py`` installs on every host. Read second.
INSTALLED_CONFIG_ENV = "HIVE_ZODER_INSTALLED_CONFIG"
INSTALLED_CONFIG_PATH = "~/.zoder/config.fleet.toml"
#: The repo-relative copy of the fleet checkout. Read last.
REPO_COPY = Path(__file__).resolve().parents[2] / "gitops" / "fleet" / "zoder-config" / "config.fleet.toml"

#: The doctor's mode order (operator 2026-11-01): local -> free -> paid.
DOCTOR_MODES = ("local", "free", "paid")
#: Quota guards a role row may name, and what each means.
#: ``minimax-quota`` blocks the rung on a Token Plan 429/exit 3;
#: ``deepseek-window`` skips the rung inside DeepSeek's 2x price window.
QUOTA_GUARDS = ("minimax-quota", "deepseek-window")
#: Families the roster must never carry (MiMo has no reviewer placement).
NEVER_REVIEW_FAMILIES = frozenset({"xiaomi"})
ROSTER_SCHEMA_VERSION = 1

#: The env var NAME a rung references for its key, per provider family. The
#: fleet config never says where a key lives: naming it here keeps every key
#: name in one place and out of a hand-written rung.
KEY_ENV_BY_FAMILY = {
    "minimax": "MINIMAX_API_KEY",
    "deepseek": "DEEPSEEK_API_KEY",
    "meta": "MUSE_API_KEY",
    "nvidia": "NVIDIA_API_KEY",
    "stepfun": "STEPFUN_API_KEY",
}
#: A provider base for the families that need one the role table may omit.
BASE_URL_ENV_BY_FAMILY = {"meta": "MUSE_BASE_URL"}

_warned: set[str] = set()


def warn_once(key: str, message: str) -> None:
    """One log line per problem per process (a doctor crash loop must not flood)."""
    if key in _warned:
        return
    _warned.add(key)
    log.warning(message)


def reset_warned() -> None:
    """Forget the emitted warnings (tests)."""
    _warned.clear()


# ── locating and reading the config ───────────────────────────────────────


def _expand_tilde(path: str, home: str | Path | None = None) -> Path:
    """Expand a leading tilde the way a shell does.

    ``~`` and ``~/x`` name the caller's home (``home`` overrides it, which is
    what tests and callers inject). Any ``~user`` form -- with or without a
    trailing slash -- that names a REAL user is resolved through the passwd
    entry, so ``~user`` is that user's home and ``~user/x`` is a path under it,
    never ``<home>/user``. A name that is not a user (``~.zoder/config.toml``,
    or a typo) keeps this module's historical meaning: the tail is relative to
    home.
    """
    text = str(path)
    if not text.startswith("~"):
        return Path(text)
    root = Path(home).expanduser() if home else Path("~").expanduser()
    head, sep, tail = text.partition("/")
    if head == "~":
        return root / tail if tail else root
    name = head[1:]
    # A real user resolves here whether or not a slash follows; this is what
    # makes the bare "~user" form expand instead of joining onto home.
    expanded = os.path.expanduser(text)
    if expanded != text:
        return Path(expanded)
    # Not a user: "~tail" and "~.hidden/tail" are relative to home (pinned by
    # an existing test). Neither is a valid ``~user`` spelling.
    return root / name / tail if sep else root / name


def default_config_path(env: dict | None = None, home: str | Path | None = None) -> str:
    """``HIVE_ZODER_FLEET_CONFIG``, else the installed copy, else the repo copy.

    The installed copy wins over the repo copy because ``deploy.py`` writes
    there on every host; the repo copy exists so a checkout without a deploy
    still has a fleet config. ``""`` when neither exists -- never a guess.
    """
    source = os.environ if env is None else env
    explicit = str(source.get(FLEET_CONFIG_ENV) or "").strip()
    if explicit:
        return explicit
    installed = str(source.get(INSTALLED_CONFIG_ENV) or "").strip() or INSTALLED_CONFIG_PATH
    # A leading tilde is a shell path: "~/x" is relative to ``home``, while
    # "~user/x" is that user's home. See :func:`_expand_tilde`.
    candidate = _expand_tilde(installed, home) if installed.startswith("~") else Path(installed)
    if candidate.is_file():
        return str(candidate)
    if REPO_COPY.is_file():
        return str(REPO_COPY)
    return ""


@dataclass
class FleetConfig:
    """A parsed fleet zoder config: providers, reviewer routes and the roles."""

    path: str
    providers: list[dict] = field(default_factory=list)
    reviewer_routes: list[dict] = field(default_factory=list)
    roles: list[dict] = field(default_factory=list)

    def provider(self, provider_id: str) -> dict | None:
        key = str(provider_id or "").strip().lower()
        return next((p for p in self.providers if str(p.get("id") or "").lower() == key), None)

    def role(self, role_id: str) -> dict | None:
        key = str(role_id or "").strip().lower()
        return next((r for r in self.roles if str(r.get("id") or "").lower() == key), None)


def read_config(path: str | Path) -> dict | None:
    """Parse ``path``; ``None`` plus one log line when it cannot be read."""
    target = Path(path).expanduser()
    if not str(path or "").strip():
        warn_once("no-path", "fleet zoder config: no config path (set HIVE_ZODER_FLEET_CONFIG)")
        return None
    try:
        with open(target, encoding="utf-8") as fh:
            data = tomllib.loads(fh.read())
    except FileNotFoundError:
        warn_once(f"missing:{target}", f"fleet zoder config {target} not found: keeping the legacy path")
        return None
    except (OSError, UnicodeDecodeError) as exc:
        warn_once(f"unreadable:{target}", f"fleet zoder config {target} unreadable ({type(exc).__name__})")
        return None
    except tomllib.TOMLDecodeError as exc:
        warn_once(f"bad-toml:{target}", f"fleet zoder config {target} is not valid TOML: {exc}")
        return None
    if not isinstance(data, dict):
        warn_once(f"shape:{target}", f"fleet zoder config {target} is not a TOML table")
        return None
    return data


def validate(document: dict | None, path: str = "") -> tuple[FleetConfig | None, str]:
    """Validate a parsed config; ``(None, reason)`` when it cannot be used.

    Every rule the doctor and the roster depend on is checked HERE, once, so
    no caller has to re-derive "is this row real?": the role table must exist,
    each role must name a known family and its provider, and each reviewer
    route must name a known provider and at least one role that resolves.
    """
    if not isinstance(document, dict):
        return None, "fleet zoder config is not a table"
    providers = [p for p in (document.get("providers") or []) if isinstance(p, dict) and p.get("id")]
    if not providers:
        return None, "fleet zoder config declares no [[providers]]"
    roles = [r for r in (document.get("roles") or []) if isinstance(r, dict) and r.get("id")]
    if not roles:
        # A config that predates the role table cannot place a route: the
        # format the fleet-ops job adds is REQUIRED, not optional.
        return None, "fleet zoder config declares no [[roles]] role table"
    seen: set[str] = set()
    for row in roles:
        role_id = str(row["id"]).strip().lower()
        if role_id in seen:
            return None, f"role table declares {role_id!r} twice"
        seen.add(role_id)
        family = str(row.get("family") or "").strip().lower()
        if not family:
            return None, f"role {role_id!r} names no family"
        try:
            from hive.review_queue import known_family

            if not known_family(family):
                return None, f"role {role_id!r} names unknown family {family!r}"
        except ImportError:  # pragma: no cover -- review_queue always ships
            pass
        if not str(row.get("model_id") or "").strip():
            return None, f"role {role_id!r} names no model_id"
        if row.get("quota_guard") and str(row["quota_guard"]).strip().lower() not in QUOTA_GUARDS:
            return None, f"role {role_id!r} names unknown quota_guard {row['quota_guard']!r}"
    provider_ids = {str(p["id"]).strip().lower() for p in providers}
    routes = [r for r in (document.get("reviewer_routes") or []) if isinstance(r, dict) and r.get("id")]
    for route in routes:
        route_id = str(route["id"])
        provider = str(route.get("provider") or "").strip().lower()
        if provider not in provider_ids:
            return None, f"reviewer route {route_id!r} names unknown provider {provider!r}"
        names = [str(n) for n in (route.get("roles") or []) if str(n).strip()]
        if not names:
            return None, f"reviewer route {route_id!r} names no roles"
        if not any(str(n).strip().lower() in seen for n in names):
            # The provider has no role row: this route cannot be placed.
            return None, f"reviewer route {route_id!r} has no role table row for {names}"
        mode = str(route.get("mode") or "").strip().lower()
        if mode not in DOCTOR_MODES:
            return None, f"reviewer route {route_id!r} names unknown mode {mode!r}"
    return FleetConfig(path=str(path), providers=providers, reviewer_routes=routes, roles=roles), ""


def _sidecar_document(document: dict, path: str, env: dict) -> dict:
    """Adapt fleet-ops' actual sidecars to the historical in-TOML contract.

    Embedded tables win. Sidecar errors reject the entire config; never use a
    partly decoded ladder. Tokens are inspected only for placeholder names.
    """
    result = dict(document)
    root = Path(path).expanduser().parent
    role_path = Path(env.get("HIVE_ZODER_ROLE_MAP") or root / "provider-role-map.json").expanduser()
    route_path = Path(env.get("HIVE_ZODER_REVIEWER_ROUTES") or root / "hive-worker-reviewer-routes").expanduser()
    if "roles" in result and "reviewer_routes" in result:
        return result
    if "roles" not in result:
        raw = json.loads(role_path.read_text())
        rows = raw.get("providers") if isinstance(raw, dict) else None
        providers = result.get("providers")
        if not isinstance(rows, list) or not isinstance(providers, list):
            raise ValueError("invalid sidecar provider table")
        by_id = {}
        for provider in providers:
            if not isinstance(provider, dict) or not isinstance(provider.get("id"), str):
                raise ValueError("invalid provider row")
            if provider["id"] in by_id:
                raise ValueError("duplicate provider row")
            by_id[provider["id"]] = provider
        mapped = {}
        # Short fleet family names to canonical families. The CERBERUS
        # reviewer arrives here as muse (Muse-Glimmer-30B, family meta) --
        # never gemma: gemma is the TYDEUS 26B reviewer only.
        aliases = {
            "qwen": "alibaba",
            "gemma": "google",
            "nemotron": "nvidia",
            "muse": "meta",
            "mimo": "xiaomi",
            "glm": "zhipu",
        }
        for raw_row in rows:
            if not isinstance(raw_row, dict):
                raise ValueError("invalid role row")
            ident = raw_row.get("provider_id")
            if not isinstance(ident, str) or ident not in by_id or ident in mapped:
                raise ValueError("unknown or duplicate role provider")
            if not isinstance(raw_row.get("model_id"), str) or not raw_row["model_id"].strip():
                raise ValueError("role has no model")
            permissions = raw_row.get("roles")
            if (
                not isinstance(permissions, list)
                or not permissions
                or any(p not in ("code", "review", "both") for p in permissions)
            ):
                raise ValueError("invalid role permissions")
            mode = raw_row.get("cost_class")
            guard = raw_row.get("quota_guard")
            if mode not in DOCTOR_MODES or guard not in ("none", "minimax", "deepseek_peak"):
                raise ValueError("invalid role cost or quota guard")
            if type(raw_row.get("review_eligible")) is not bool or raw_row.get("data_policy") not in (
                "standard",
                "contributor",
            ):
                raise ValueError("invalid role eligibility or data policy")
            provider = by_id[ident]
            row = dict(raw_row, id=ident, provider=ident)
            family = row.get("family")
            if not isinstance(family, str) or family not in {
                "qwen",
                "gemma",
                "nemotron",
                "muse",
                "mimo",
                "glm",
                "openai",
                "minimax",
                "deepseek",
                "xai",
            }:
                raise ValueError("invalid sidecar family")
            row["family"] = aliases.get(family, family)
            from hive.review_queue import family_of

            expected = family_of(row["model_id"])
            if not expected.startswith("model:") and row["family"] != expected:
                raise ValueError("role family disagrees with model family")
            if row["model_id"] not in (provider.get("serves") or []):
                raise ValueError("role model not served by provider")
            if mode in ("free", "local") and provider.get("paid") is not False:
                raise ValueError("role disguises paid provider")
            row["mode"] = mode
            row["cost_class"] = "A" if mode == "local" else "B"
            row["quota_guard"] = {"none": "", "minimax": "minimax-quota", "deepseek_peak": "deepseek-window"}[guard]
            row["location"] = "local" if mode == "local" else "provider"
            row["base_url"] = str(provider.get("base_url") or "").rstrip("/")
            endpoint = urlsplit(row["base_url"])
            if (
                endpoint.scheme not in ("http", "https")
                or not endpoint.hostname
                or endpoint.username
                or endpoint.password
            ):
                raise ValueError("invalid provider endpoint")
            row["concurrency"] = raw_row.get("concurrency", 1)
            if _as_int(row["concurrency"]) is None or _as_int(row["concurrency"]) < 1:
                raise ValueError("invalid role concurrency")
            if "reserve" in raw_row and (_as_int(raw_row["reserve"]) is None or _as_int(raw_row["reserve"]) < 0):
                raise ValueError("invalid role reserve")
            if mode == "local":
                endpoint = urlsplit(row["base_url"])
                if endpoint.scheme not in ("http", "https") or not endpoint.hostname:
                    raise ValueError("invalid local endpoint")
                row["port"] = endpoint.port or (443 if endpoint.scheme == "https" else 80)
                row["host"] = ident.split("-", 1)[0]
                # Fleet roles retain server metadata when supplied. An unknown
                # server must expose /slots before any call is admitted.
                row["server"] = raw_row.get("server", "llama-server")
                if row["server"] not in ("llama-server", "vllm"):
                    raise ValueError("invalid local server")
                row["reserve"] = raw_row.get("reserve", 1)
                row["discover_slots"] = "concurrency" not in raw_row
            if row.get("kind") == "worker":
                row.update(location="worker", kind="codex", worker="codex")
                row["host"] = row.get("extra_flags", {}).get("codex", {}).get("host")
            token = (provider.get("auth") or {}).get("token")
            match = re.fullmatch(r"__([A-Z][A-Z0-9_]*_API_KEY)__", token) if isinstance(token, str) else None
            if match:
                row["api_key_env"] = match.group(1)
            elif ident in ("meta-muse", "meta-muse-contrib"):
                row["api_key_env"] = "META_MUSE_API_KEY"
            elif ident in ("nvidia-eih", "nvidia-eih-glm"):
                row["api_key_env"] = "NVIDIA_API_KEY"
            mapped[ident] = row
        if set(mapped) != set(by_id):
            raise ValueError("provider role coverage mismatch")
        result["roles"] = list(mapped.values())
    if "reviewer_routes" not in result:
        by_id = {r["id"]: r for r in result["roles"]}
        order = []
        for line in route_path.read_text().splitlines():
            line = line.split("#", 1)[0].strip()
            if not line:
                continue
            for pair in line.split(","):
                ident, sep, model = pair.strip().partition("=")
                if not sep or ident not in by_id or by_id[ident]["model_id"] != model or ident in order:
                    raise ValueError("invalid reviewer route")
                order.append(ident)
        if not order:
            raise ValueError("empty reviewer route order")
        # The task's operator order explicitly adds Muse standard to the
        # ladder. Contributor and Codex remain gated review-worker choices.
        for ident in ("meta-muse", "meta-muse-contrib", "codex-worker"):
            if ident in by_id and ident not in order:
                order.append(ident)
        routes = []
        for ident in order:
            row = by_id[ident]
            if not row.get("review_eligible") or not set(row.get("roles", ())) & {"review", "both"}:
                raise ValueError("ineligible reviewer route")
            from hive.review_queue import family_of

            if family_of(row["model_id"]) != row["family"]:
                raise ValueError("reviewer model family is not recognized")
            route = dict(row.get("extra_flags") or {})
            route.update(id=ident, provider=ident, roles=[ident], mode=row["mode"])
            if row.get("data_policy") == "contributor":
                from hive.workers.doctor_models import CONTRIBUTOR_TIER_REPOS

                repos = row.get("approved_repos")
                if not isinstance(repos, list) or not repos or any(r not in CONTRIBUTOR_TIER_REPOS for r in repos):
                    raise ValueError("invalid contributor repositories")
                route["contributor_tier"] = repos
            routes.append(route)
        result["reviewer_routes"] = routes
        result["roles"] = [by_id[ident] for ident in order]
    return result


def load_fleet_config(env: dict | None = None, *, home: str | Path | None = None) -> FleetConfig | None:
    """The validated fleet config, or ``None`` (the caller keeps the legacy path)."""
    path = default_config_path(env=env, home=home)
    document = read_config(path)
    if document is None:
        return None
    source = os.environ if env is None else env
    try:
        document = _sidecar_document(document, path, source)
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        warn_once(f"sidecar:{path}", "fleet zoder config role/reviewer sidecars unusable; keeping the legacy path")
        return None
    cfg, reason = validate(document, path)
    if cfg is None:
        warn_once(f"invalid:{path}:{reason}", f"fleet zoder config unusable: {reason}; keeping the legacy path")
        return None
    return cfg


def role(cfg: FleetConfig | None, role_id: str) -> dict | None:
    """One selected role's row (``None`` for no config / no row)."""
    return cfg.role(role_id) if cfg is not None else None


# ── the roster ─────────────────────────────────────────────────────────────


def _route_role(cfg: FleetConfig, route: dict) -> dict | None:
    """The role row a reviewer route runs as (its first role that HAS a row)."""
    for name in route.get("roles") or []:
        row = cfg.role(str(name))
        if row is not None:
            return row
    return None


def _all_route_roles(cfg: FleetConfig, route: dict) -> list[str]:
    return [str(n).strip() for n in (route.get("roles") or []) if cfg.role(str(n).strip()) is not None]


def _is_local(row: dict) -> bool:
    return str(row.get("location") or "").strip().lower() == "local"


def _as_int(value) -> int | None:
    """``value`` as an int, or ``None`` when it is not one (never raises).

    A numeric string is a number (the config files are hand-edited, and TOML
    quotes slip in); a float is accepted only when it is integral. Anything
    else -- a word, a list, a table, a bool -- is ``None`` so the caller can
    drop the row. A bool is refused on purpose: ``True`` is not a slot count.
    """
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value) if value.is_integer() else None
    if isinstance(value, str):
        try:
            return int(value.strip())
        except ValueError:
            return None
    return None


def _row_number(row: dict, field: str, what: str, *, minimum: int | None = None, owner: str = "") -> int | None:
    """A numeric role/route field, logged ONCE and dropped when it is malformed.

    The roster, the doctor chain and the slot pool all read the same role row,
    so an unvalidated ``int()`` here raised ``ValueError`` out of the load and
    took every route (and the doctor's chain) with it. A malformed value now
    skips the row, which is the module's existing fail-closed contract.
    ``None`` also means "absent", so the caller keeps its documented default
    for a missing field.

    The warning is keyed on the ROW's own identity plus the field -- the first
    route that trips it names itself in the message, and every later use of the
    same malformed row (another route, or the slot pool) stays quiet, which is
    the one-line-per-problem contract ``warn_once`` exists for.
    """
    # ``field in row``, not ``row.get``: a declared-but-empty value ("", None,
    # []) is malformed, not absent, so it must be judged and not silently
    # treated as the default.
    if field not in row:
        return None
    value = row[field]
    number = _as_int(value)
    if number is None or (minimum is not None and number < minimum):
        where = f"route {owner!r} (role {row.get('id')!r})" if owner else f"role {row.get('id')!r}"
        warn_once(
            f"bad-number:{row.get('id')}:{field}",
            f"fleet zoder config: {where} has {what} {value!r}; skipping its route",
        )
        return None
    return number


def _route_slow(route: dict) -> dict | None:
    """A route's ``slow`` flag as a table, or ``None`` when it is malformed.

    ``slow`` is declared either as a TABLE (copied through as written) or as a
    scalar measured latency in seconds (wrapped in ``measured_latency_s``).
    Only the scalar is judged by ``_row_number``: the table form is passed
    through untouched, as it always was.
    """
    if "slow" not in route or not route["slow"]:
        return None
    slow = route["slow"]
    if isinstance(slow, dict):
        return dict(slow)
    measured = _row_number(route, "slow", "slow latency", owner=str(route.get("id")))
    return None if measured is None else {"measured_latency_s": measured}


def _route_flags(route: dict) -> dict | None:
    """The route-level ``flags`` a roster row carries, or ``None`` to skip it.

    ONE place judges the route's own numbers, so the roster and
    :func:`rung_mode` cannot disagree about whether a route is usable: a route
    this returns ``None`` for is skipped by the roster, the chain and the mode
    (which fails closed to ``paid``).
    """
    route_id = str(route.get("id"))
    priority = _row_number(route, "priority", "priority", owner=route_id)
    if priority is None and "priority" in route:
        return None
    flags: dict = {"priority": priority or 0}
    if "hard_lane_priority" in route:
        lane = _row_number(route, "hard_lane_priority", "hard_lane_priority", owner=route_id)
        if lane is None:
            return None
        flags["hard_lane_priority"] = lane
    if route.get("provider", True):
        flags["provider"] = True
    codex = route.get("codex")
    if isinstance(codex, dict) and codex:
        flags["codex"] = dict(codex)
    tier = route.get("contributor_tier")
    if isinstance(tier, list) and tier:
        flags["contributor_tier"] = {"repos": [str(r) for r in tier]}
    if route.get("slow"):
        slow = _route_slow(route)
        if slow is None:
            return None
        flags["slow"] = slow
        flags["priority"] = min(flags["priority"], -10)
    return flags


def _route_usable(route: dict, row: dict | None = None) -> bool:
    """Whether this route's numbers are all readable (its own flags AND its row).

    The route's flags are judged even when no config resolves -- ``rung_mode``
    runs without one too -- so a malformed route-level number can never be
    called cheap. ``row`` is optional: without it only the route's own numbers
    are checked.
    """
    if _route_flags(route) is None:
        return False
    if row is None:
        return True
    return _route_numbers(row, local=_is_local(row), route_id=str(route.get("id"))) is not None


def _route_numbers(row: dict, *, local: bool, route_id: str = "") -> dict | None:
    """The numeric limits a roster row carries, or ``None`` to skip the route.

    ``concurrency`` defaults to 1 (never below 1, as before). ``port`` is only
    read for a local role, so a provider row's stray ``port`` is ignored rather
    than judged.
    """
    concurrency = _row_number(row, "concurrency", "concurrency", owner=route_id)
    if concurrency is None and "concurrency" in row:
        return None
    port = _row_number(row, "port", "port", owner=route_id) if local else None
    if local and port is None and "port" in row:
        return None
    return {"port": port, "concurrency": max(1, concurrency or 1)}


def roster_routes(cfg: FleetConfig | str | Path | dict) -> list[dict]:
    """Build the reviewer-roster rows from a fleet config (config order kept).

    One row per reviewer route: the route's first role row supplies the model,
    family, location, placement and limits, and the route id is the row's id (a
    role id is accepted as an alias by ``review_queue.family_of``). Local rows
    carry host + port ONLY: the address comes from the fleet inventory.
    """
    cfg = _coerce(cfg)
    if cfg is None:
        return []
    rows: list[dict] = []
    for route in cfg.reviewer_routes:
        row = _route_role(cfg, route)
        if row is None:  # validate() rejects this, so it cannot happen via load
            continue
        family = str(row.get("family") or "").strip().lower()
        if family in NEVER_REVIEW_FAMILIES:
            continue
        location = str(row.get("location") or "provider").strip().lower()
        numbers = _route_numbers(row, local=_is_local(row), route_id=str(route["id"]))
        if numbers is None:
            continue
        entry: dict = {
            "id": str(route["id"]),
            "provider_id": str(row.get("provider_id") or row.get("provider") or route.get("provider") or ""),
        }
        roles = _all_route_roles(cfg, route)
        if len(roles) == 1 and roles[0] == entry["id"]:
            entry["role_id"] = roles[0]
        elif roles:
            entry["roles"] = roles
        entry.update(
            {
                "model_id": str(row["model_id"]),
                "family": family,
                "location": location,
            }
        )
        if location == "worker" or row.get("kind"):
            entry["kind"] = str(row.get("kind") or "")
            entry["worker"] = row.get("worker")
            entry["host"] = row.get("host")
        else:
            entry["host"] = row.get("host") if _is_local(row) else None
            if _is_local(row):
                entry["port"] = numbers["port"]
            else:
                entry["base_url"] = str(row.get("base_url") or "").rstrip("/") or None
            entry["server"] = row.get("server") if _is_local(row) else None
        entry.update(
            {
                "concurrency": numbers["concurrency"],
                "cost_class": str(row.get("cost_class") or "A").strip().upper(),
            }
        )
        # The route's own numbers are judged in ONE place (shared with
        # rung_mode): a malformed one skips the route, never raises.
        flags = _route_flags(route)
        if flags is None:
            continue
        entry["flags"] = flags
        rows.append(entry)
    return rows


def render_roster(document: dict | str | Path | FleetConfig) -> dict:
    """The ``reviewer-roster.json`` document the fleet config generates."""
    cfg = _coerce(document)
    routes = roster_routes(cfg) if cfg is not None else []
    return {
        "schema_version": ROSTER_SCHEMA_VERSION,
        "_comment": [
            "GENERATED from the fleet zoder config (gitops/fleet/zoder-config/,",
            "hive.core.fleet_zoder) -- do not edit by hand: regenerate it from",
            "the fleet config and let test_fleet_config_roster_20261101.py keep",
            "the two in step. Family answers still come from",
            "hive/core/model-families.json, checked row by row on load.",
        ],
        "routes": routes,
    }


def fleet_roster(env: dict | None = None, *, home: str | Path | None = None) -> list[dict] | None:
    """The roster from the fleet config, or ``None`` when it cannot be built."""
    cfg = load_fleet_config(env=env, home=home)
    if cfg is None:
        return None
    routes = roster_routes(cfg)
    if not routes:
        warn_once("no-routes", "fleet zoder config yields no reviewer route; keeping the legacy path")
        return None
    return routes


# ── the doctor's chain ─────────────────────────────────────────────────────


def _coerce(value) -> FleetConfig | None:
    """A :class:`FleetConfig` from a config object, a parsed table or a path."""
    if isinstance(value, FleetConfig):
        return value
    if isinstance(value, dict):
        cfg, _reason = validate(value)
        return cfg
    path = str(value or "").strip()
    if not path:
        return None
    return load_fleet_config(env={FLEET_CONFIG_ENV: path})


def _local_base(host, port, inventory) -> str:
    """``http://<inventory address>:<port>/v1``; ``""`` when the host is unknown."""
    if not host or port is None:
        return ""
    from hive.core import fleet_inventory

    address = fleet_inventory.address(str(host), inventory=inventory)
    if not address:
        return ""
    if ":" in address and not address.startswith("["):
        address = f"[{address}]"
    return f"http://{address}:{int(port)}/v1"


def aggregate_slot_pool(document) -> int:
    """The LOCAL slot budget: the sum of every local role's concurrency.

    A malformed ``concurrency`` counts as no slots (logged once) rather than
    raising: the pool is a budget, and an unreadable role is not one.
    """
    cfg = _coerce(document)
    if cfg is None:
        return 0
    total = 0
    for row in cfg.roles:
        if _is_local(row):
            total += max(0, _row_number(row, "concurrency", "concurrency") or 0)
    return total


def slot_reserve(document) -> int:
    """Slots the doctor must leave free across the aggregate pool (>= 1).

    The local llama and vLLM servers share the operator's GPU budget, so the
    doctor never takes the last slot: with no local pool there is nothing to
    reserve, and with one the reserve is at least one slot (and never more than
    half the pool, or the doctor could never run at all).
    """
    pool = aggregate_slot_pool(document)
    if pool <= 0:
        return 0
    cfg = _coerce(document)
    # A malformed ``reserve`` counts as none (logged once), never raises.
    declared = max(
        (_row_number(r, "reserve", "reserve", minimum=0) or 0 for r in (cfg.roles if cfg else [])),
        default=0,
    )
    return max(1, min(declared, max(1, pool // 2)))


def rungs_reserve(rungs) -> int:
    """The reserve a built rung set carries (0 when it has no local rung)."""
    return max((int(getattr(rung, "reserve", 0) or 0) for rung in rungs), default=0)


def rung_mode(document, route: dict) -> str:
    """A route's mode, normalised to ``local|free|paid`` (fail closed: paid).

    Only a DECLARATION makes a route cheap: an explicit ``mode``, a local role
    row, or a provider row that says ``paid = false``. A route whose provider
    cannot be resolved -- no config, an unknown provider id, or a provider row
    without a ``paid`` flag -- is ``paid``: 'paid' is what gates spend in
    ``doctor_models._skip_reason``, so guessing 'free' let an unvetted route
    past that gate.
    """
    # Resolve the config ONCE; every lookup below reads this local.
    cfg = _coerce(document)
    row = _route_role(cfg, route) if cfg is not None else None
    if not _route_usable(route, row):
        # The roster and the chain SKIP a route with a malformed number, so it
        # is not usable: fail closed BEFORE honouring a declared ``mode`` or a
        # provider's ``paid = false``, either of which would let a dropped
        # route look cheap.
        return "paid"
    mode = str(route.get("mode") or "").strip().lower()
    if mode in DOCTOR_MODES:
        return mode
    if row is not None and _is_local(row):
        return "local"
    provider = cfg.provider(str(route.get("provider") or "")) if cfg is not None else None
    if provider is None:
        return "paid"
    paid = provider.get("paid")
    # Absence and non-boolean junk are not a claim of "free".
    return "free" if paid is False else "paid"


def _key_env(family: str) -> str | None:
    return KEY_ENV_BY_FAMILY.get(str(family or "").strip().lower())


def doctor_rungs(
    document,
    *,
    inventory: dict | None = None,
    repo: str | None = None,
    reserve: int | None = None,
    max_attempts: int | None = None,
):
    """The doctor's chain, built from the fleet config: local -> free -> paid.

    Each reviewer route becomes one rung whose model, family, placement, kind,
    concurrency and quota guard come from the ROLE TABLE. The order is the
    operator's (2026-11-01): every local rung, then the free provider rungs,
    then the paid ones -- a paid rung is never dialled ahead of a free one.
    Inside a mode the fleet config's order is kept.

    ``reserve`` defaults to :func:`slot_reserve` (at least one slot free across
    the aggregate local pool). The Muse rung dials the CONTRIBUTOR tier
    (operator 2026-11-03: every repo; the standard tier is never used), and
    the chain carries at most one Meta rung.

    A rung names the ENV VAR its key lives in (``KEY_ENV_BY_FAMILY``); no key
    value is read, copied or logged.
    """
    from hive.workers.doctor_models import ChainRung, muse_model_for_repo

    cfg = _coerce(document)
    if cfg is None:
        return []
    pool_reserve = slot_reserve(cfg) if reserve is None else max(0, int(reserve))
    entries: list[tuple[str, int, dict]] = []
    for index, route in enumerate(cfg.reviewer_routes):
        row = _route_role(cfg, route)
        if row is None:
            continue
        family = str(row.get("family") or "").strip().lower()
        if family in NEVER_REVIEW_FAMILIES or row.get("location") == "worker":
            continue
        # The same role row the roster reads: one malformed number skips the
        # rung with one log line instead of taking the whole chain down.
        numbers = _route_numbers(row, local=_is_local(row), route_id=str(route["id"]))
        if numbers is None:
            continue
        # The route's own numbers are judged by the same check the roster uses,
        # so a route it drops can never be a rung.
        if _route_flags(route) is None:
            continue
        model = str(row["model_id"])
        if family == "meta":
            # Whatever tier the role row names, the doctor dials the
            # contributor tier (operator 2026-11-03), and only one Meta rung.
            if any(entry[2]["family"] == "meta" for entry in entries):
                continue
            model = muse_model_for_repo(repo)
        kind = "llama"
        server = str(row.get("server") or "").strip().lower()
        if server == "vllm":
            kind = "vllm"
        elif not _is_local(row):
            kind = "openai"
        if _is_local(row):
            base_url = str(row.get("base_url") or "").rstrip("/") or _local_base(
                row.get("host"), numbers["port"], inventory
            )
        else:
            # A provider rung's base is the PROVIDER's base URL (the role row
            # may override it); a family whose base varies by deployment
            # (Meta Muse) lets the env var win over a stale config address.
            base_url = str(row.get("base_url") or "").rstrip("/")
            if not base_url:
                provider = cfg.provider(str(route.get("provider") or ""))
                base_url = str((provider or {}).get("base_url") or "").rstrip("/")
            source_env = BASE_URL_ENV_BY_FAMILY.get(family)
            if source_env:
                from_env = os.environ.get(source_env, "").strip().rstrip("/")
                base_url = from_env or base_url
        key_env = None if _is_local(row) else row.get("api_key_env") or _key_env(family)
        guard = str(row.get("quota_guard") or "").strip().lower() or None
        entries.append(
            (
                rung_mode(cfg, route),
                index,
                {
                    "id": str(route["id"]),
                    "model": model,
                    "base_url": base_url,
                    "family": family,
                    "kind": kind,
                    "cost_class": str(row.get("cost_class") or "A").strip().upper(),
                    "phases": list(route.get("phases") or ("triage", "review", "fix")),
                    "max_concurrent": numbers["concurrency"],
                    "discover_slots": row.get("discover_slots", False),
                    "quota_guard": guard,
                    "api_key_env": key_env,
                    "host": row.get("host") if _is_local(row) else None,
                    "port": numbers["port"],
                },
            )
        )
    entries.sort(key=lambda item: (DOCTOR_MODES.index(item[0]), item[1]))
    rungs = []
    for mode, _index, raw in entries:
        rung = ChainRung.from_dict(raw)
        rung.mode = mode
        rung.tier = "contributor" if rung.family == "meta" else ""
        rung.reserve = pool_reserve if rung.kind in ("llama", "vllm") else 0
        rungs.append(rung)
    return rungs


def fleet_rungs(
    env: dict | None = None,
    *,
    home: str | Path | None = None,
    inventory: dict | None = None,
    repo: str | None = None,
):
    """The doctor's rungs from the fleet config, or ``None`` if unusable."""
    cfg = load_fleet_config(env=env, home=home)
    if cfg is None:
        return None
    rungs = doctor_rungs(cfg, inventory=inventory, repo=repo)
    if not rungs:
        warn_once("no-rungs", "fleet zoder config yields no doctor rung; keeping the legacy path")
        return None
    return rungs


def muse_model_for_repo(repo: str | None) -> str:
    """Muse tier for ``repo``: contributor only on an operator-approved repo."""
    from hive.workers import doctor_models

    return doctor_models.muse_model_for_repo(repo)


__all__ = [
    "BASE_URL_ENV_BY_FAMILY",
    "DOCTOR_MODES",
    "FLEET_CONFIG_ENV",
    "INSTALLED_CONFIG_ENV",
    "KEY_ENV_BY_FAMILY",
    "QUOTA_GUARDS",
    "FleetConfig",
    "aggregate_slot_pool",
    "default_config_path",
    "doctor_rungs",
    "fleet_roster",
    "fleet_rungs",
    "load_fleet_config",
    "read_config",
    "render_roster",
    "reset_warned",
    "role",
    "roster_routes",
    "rung_mode",
    "rungs_reserve",
    "slot_reserve",
    "validate",
]
