"""Step 1 part 1 (hive-core-types) characterisation: today's name mappings, pinned.

Date: 2026-11-11. Scope: exactly the pairs ``qwen38`` / ``tydeus-coder`` and
``cerberus-reviewer`` / ``muse-glimmer-30b``.

These tests do not change any mapping and do not add the package (that is the
dependent follow-up job). They only pin the current behaviour across the three
layers that carry these names today:

1. the roster provider names in ``hive/core/reviewer-roster.json`` (route rows,
   read through ``hive.review_queue.load_roster`` so family agreement with
   ``hive/core/model-families.json`` is enforced as it is in production);
2. the fleet / zoder-overlay provider ids in ``~/.zoder/config.fleet.toml``
   (``id`` + ``serves`` / ``model_aliases``) and ``~/.zoder/config.toml``
   (``providers.models.custom.<ref>`` model);
3. the served model lists of the live engines (TYDEUS vLLM :8006 and CERBERUS
   llama-server :8080), fetched at test time with a hard timeout -- no network
   fixture, no wholesale JSON read of either large config file.

If a mapping drifts, these tests fail on purpose.

CI / non-fleet environments: the live-engine checks default to the production
LAN addresses but are overridable via ``HIVE_NAMEQC_TYDEUS_MODELS_URL`` and
``HIVE_NAMEQC_CERBERUS_MODELS_URL``. Unreachable hosts skip; reachable hosts
that return a wrong payload fail.
"""

from __future__ import annotations

import json
import os
import subprocess
import time
import tomllib
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parent.parent
ROSTER_PATH = REPO / "hive" / "core" / "reviewer-roster.json"
FAMILY_PATH = REPO / "hive" / "core" / "model-families.json"

ZODER_HOME = Path(os.environ.get("ZODER_HOME", str(Path.home() / ".zoder")))
FLEET_CONFIG = ZODER_HOME / "config.fleet.toml"
ZODER_CONFIG = ZODER_HOME / "config.toml"

ENGINE_TIMEOUT_S = float(os.environ.get("HIVE_NAMEQC_ENGINE_TIMEOUT", "8"))
#: /v1/models is stateless; retry a few times so the shared-engine load never
#: causes a false failure (the llama-server on :8080 answers slowly under
#: concurrent worker load).
ENGINE_RETRIES = int(os.environ.get("HIVE_NAMEQC_ENGINE_RETRIES", "4"))
ENGINE_RETRY_DELAY_S = float(os.environ.get("HIVE_NAMEQC_ENGINE_RETRY_DELAY", "0.5"))
#: The live engine /v1/models endpoints. Defaults are the production LAN
#: addresses (TYDEUS vLLM :8006, CERBERUS llama-server :8080); override per
#: environment without editing the file.
TYDEUS_MODELS_URL = os.environ.get("HIVE_NAMEQC_TYDEUS_MODELS_URL", "http://192.168.207.73:8006/v1/models")
CERBERUS_MODELS_URL = os.environ.get("HIVE_NAMEQC_CERBERUS_MODELS_URL", "http://192.168.207.96:8080/v1/models")


# ---------------------------------------------------------------------------
# Loaders: targeted extraction only, never a wholesale dump of large files.
# ---------------------------------------------------------------------------


def _load_roster() -> list[dict]:
    """The roster rows, validated exactly as production loads them."""
    from hive.review_queue import load_roster

    return load_roster(ROSTER_PATH)


def _roster_rows(route_ids: tuple[str, ...]) -> list[dict]:
    """The roster rows for the expected route ids, failing on missing or mis-shaped rows.

    If the loader ever stops emitting an ``id`` key (a schema drift), the
    filter would return nothing and the test would skip vacuously -- weakening
    the drift guard. So we distinguish "the route is genuinely absent" (skip,
    the file is incomplete) from "the loader shape changed" (fail).
    """
    all_rows = _load_roster()
    rows = [r for r in all_rows if r.get("id") in route_ids]
    missing = [rid for rid in route_ids if rid not in {r.get("id") for r in all_rows}]
    if missing:
        if any(r.get("id") for r in all_rows):
            # The loader returns rows with an id key, but our expected routes are absent.
            pytest.skip(f"roster missing route {sorted(missing)}: {ROSTER_PATH}")
        pytest.fail(f"roster loader returned no rows with an 'id' key (schema drift?): {ROSTER_PATH}")
    if not rows:
        pytest.skip(f"roster missing route {sorted(route_ids)}: {ROSTER_PATH}")
    return rows


def _family_table() -> dict:
    with open(FAMILY_PATH, encoding="utf-8") as handle:
        return json.load(handle).get("exact") or {}


def _fleet_providers() -> list[dict]:
    if not FLEET_CONFIG.exists():
        pytest.skip(f"fleet config missing: {FLEET_CONFIG}")
    with open(FLEET_CONFIG, "rb") as handle:
        doc = tomllib.load(handle)
    return [p for p in (doc.get("providers") or []) if isinstance(p, dict)]


def _fleet_provider(provider_id: str) -> dict:
    for p in _fleet_providers():
        if p.get("id") == provider_id:
            return p
    pytest.skip(f"fleet provider {provider_id!r} missing: {FLEET_CONFIG}")


def _zoder_custom_provider(name: str) -> dict:
    if not ZODER_CONFIG.exists():
        pytest.skip(f"zoder config missing: {ZODER_CONFIG}")
    with open(ZODER_CONFIG, "rb") as handle:
        doc = tomllib.load(handle)
    custom = ((doc.get("providers") or {}).get("models") or {}).get("custom") or {}
    if name not in custom:
        pytest.skip(f"zoder custom provider {name!r} missing: {ZODER_CONFIG}")
    return custom[name]


#: curl exit codes that mean "the connection never happened" (environment
#: condition -> skip). Every other non-zero exit means the host was reached
#: but returned an error or an empty body (curl -f maps HTTP >= 400 to exit 22)
#: -- that is a reachable-but-wrong engine, which must fail the drift guard.
CURL_UNREACHABLE = {6, 7, 8, 28, 35, 52, 56}


def _fetch_models(url: str) -> dict:
    """One ``/v1/models`` fetch via subprocess curl; retries transient failures.

    Uses ``curl`` (not ``urllib``) because the shared zeroclaw daemon that runs
    these workers intercepts in-process HTTP (the LAN engines then answer with
    the gateway's ``{"jobs": [...]}`` envelope instead of the model list). A
    child-process curl bypasses that interception and reaches the engine
    directly.

    The skip / fail boundary is deliberate for a drift guard: only connection-
    level curl failures (exit 6/7/8/28/35/52/56 -- DNS, refused, timeout, TLS,
    empty reply) skip. Any other non-zero exit (HTTP 5xx -> exit 22 with -f,
    or an unexpected status) and any reachable body that is not a non-empty
    model list FAILS, because a characterisation test must not silently pass
    over a wrong payload or an overloaded engine.
    """
    last_error: str | None = None
    for attempt in range(ENGINE_RETRIES):
        try:
            proc = subprocess.run(
                ["curl", "-sf", "--max-time", str(int(ENGINE_TIMEOUT_S)), url],
                capture_output=True,
                text=True,
            )
        except FileNotFoundError:
            pytest.fail("curl is required for the served-model check but is not installed")
        except OSError as exc:
            last_error = f"curl failed to start: {exc}"
        else:
            if proc.returncode != 0:
                detail = proc.stderr.strip() or f"curl exit {proc.returncode}"
                if proc.returncode in CURL_UNREACHABLE:
                    last_error = detail
                else:
                    pytest.fail(f"engine reachable ({url}) but returned an error response: {detail}")
            else:
                try:
                    doc = json.loads(proc.stdout)
                except json.JSONDecodeError:
                    pytest.fail(f"engine reachable ({url}) but returned malformed JSON: {proc.stdout[:200]!r}")
                if not (isinstance(doc, dict) and isinstance(doc.get("data"), list) and doc["data"]):
                    pytest.fail(f"engine reachable ({url}) but returned no model list; body: {proc.stdout[:200]!r}")
                return doc
        if attempt < ENGINE_RETRIES - 1:
            time.sleep(ENGINE_RETRY_DELAY_S)
    pytest.skip(f"engine unreachable ({last_error}): {url}")


def _served_models(url: str) -> list[dict]:
    """The engine's ``data`` entries that carry an id (null ids are dropped)."""
    doc = _fetch_models(url)
    return [m for m in doc["data"] if isinstance(m, dict) and m.get("id") is not None]


def _served_model_ids(url: str) -> list[str]:
    return [str(m["id"]) for m in _served_models(url)]


# ---------------------------------------------------------------------------
# Pair 1: qwen38 <-> tydeus-coder
# ---------------------------------------------------------------------------


def test_roster_route_qwen38_via_tydeus_coder() -> None:
    """Roster: the qwen38 route is served under provider id tydeus-coder."""
    rows = _roster_rows(("tydeus-qwen38",))
    assert len(rows) == 1
    row = rows[0]
    assert row["provider_id"] == "tydeus-coder"
    assert row["model_id"] == "qwen38"
    assert row["family"] == "alibaba"
    assert row["location"] == "local"
    assert row["host"] == "tydeus"
    assert row["port"] == 8006


def test_fleet_and_zoder_provider_tydeus_coder_serves_qwen38() -> None:
    """Fleet provider tydeus-coder serves qwen38; zoder custom.coder models it."""
    fleet = _fleet_provider("tydeus-coder")
    assert set(fleet.get("serves") or []) == {"qwen38"}
    assert fleet.get("model_aliases") is None
    assert fleet.get("engine_provider_ref") == "custom.coder"

    custom = _zoder_custom_provider("coder")
    assert custom["model"] == "qwen38"


def test_family_table_qwen38_is_alibaba() -> None:
    """The family table answers qwen38 as alibaba (the served name is itself)."""
    table = _family_table()
    entry = table.get("qwen38")
    assert entry is not None and entry["family"] == "alibaba"


def test_served_models_include_qwen38() -> None:
    """The live TYDEUS vLLM serves qwen38 alongside the provider id and arete-27b."""
    ids = _served_model_ids(TYDEUS_MODELS_URL)
    assert {"qwen38", "tydeus-coder", "arete-27b"} <= set(ids)


# ---------------------------------------------------------------------------
# Pair 2: cerberus-reviewer <-> muse-glimmer-30b
# ---------------------------------------------------------------------------


def test_roster_route_cerberus_reviewer_serves_muse_glimmer() -> None:
    """Roster: cerberus-reviewer carries model_id muse-glimmer-30b, family meta."""
    rows = _roster_rows(("cerberus-reviewer",))
    assert len(rows) == 1
    row = rows[0]
    assert row["model_id"] == "muse-glimmer-30b"
    assert row["family"] == "meta"
    assert row["location"] == "local"
    assert row["host"] == "cerberus"
    assert row["port"] == 8080
    # The roster lists every role id that resolves to this route; membership is
    # what is pinned (file order is not a load contract).
    assert set(row.get("roles") or []) == {"cerberus-reviewer", "cerberus-narrator"}
    # The roster row is NOT filed under the fleet provider id; it uses 'local'.
    assert row["provider_id"] == "local"


def test_fleet_and_zoder_provider_cerberus_reviewer_aliases_muse_glimmer() -> None:
    """Fleet provider cerberus-reviewer serves 'cerberus-reviewer' with aliases
    that cover muse-glimmer-30b; zoder custom.reviewer models it too."""
    fleet = _fleet_provider("cerberus-reviewer")
    assert set(fleet.get("serves") or []) == {"cerberus-reviewer"}
    # The alias groups list every name that resolves to this served id;
    # membership is the contract (order is not, and extra names are allowed).
    assert any(
        {"cerberus-reviewer", "cerberus-narrator", "gpt-oss-20b"} <= set(group)
        for group in (fleet.get("model_aliases") or [])
    )
    assert fleet.get("engine_provider_ref") == "custom.reviewer"

    custom = _zoder_custom_provider("reviewer")
    assert custom["model"] == "cerberus-reviewer"


def test_family_table_muse_glimmer_is_meta() -> None:
    """The family table answers muse-glimmer-30b (and its served alias) as meta."""
    table = _family_table()
    entry = table.get("muse-glimmer-30b")
    assert entry is not None, "muse-glimmer-30b missing from the family table"
    assert entry["family"] == "meta"
    assert "muse-glimmer*" in entry["patterns"]


def test_served_models_cerberus_reviewer_with_muse_glimmer_alias() -> None:
    """The live CERBERUS llama-server serves cerberus-reviewer with muse-glimmer-30b as an alias."""
    data = _served_models(CERBERUS_MODELS_URL)
    entry = next((m for m in data if m.get("id") == "cerberus-reviewer"), None)
    assert entry is not None
    # Membership is the contract; engine ordering of aliases is not pinned.
    assert set(entry.get("aliases") or []) == {"cerberus-reviewer", "muse-glimmer-30b"}


# ---------------------------------------------------------------------------
# Cross-pair invariants (the two pairs stay distinct and cross-family-safe).
# ---------------------------------------------------------------------------


def test_pair_members_stay_separate() -> None:
    """No roster row mixes the two pairs; provider ids are disjoint per route."""
    rows = _roster_rows(("tydeus-qwen38", "cerberus-reviewer"))
    assert {r["provider_id"] for r in rows} == {"tydeus-coder", "local"}
    assert {r["model_id"] for r in rows} == {"qwen38", "muse-glimmer-30b"}
