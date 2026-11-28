"""Retired-model discipline (2026-11-20).

Operator 2026-11-20: the CERBERUS engine serves ``cerberus-reviewer`` (Muse
Glimmer) only; ``gemma4-31b`` is served nowhere. Nothing here talks to a host:
the registry, the family table, the strength bands and the doctor's fallback
default are read straight from the tree.

Three contracts are pinned:

1. the doctor's fallback default carries no retired model id, and the chain
   keeps its shape (one positional id per fallback rung);
2. retired ids stay RESOLVABLE -- historical job cost rows still price and the
   family still answers -- but are not selectable as a role and are not on the
   roster or in any host slot;
3. the live CERBERUS identity is carried by the registry and reached through
   ``cerberus-reviewer``; the retired row is marked, never deleted.
"""

from __future__ import annotations

import importlib
import json
import tomllib
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parent
CORE = REPO / "hive" / "core"

FAMILY_TABLE = json.loads((CORE / "model-families.json").read_text())
BANDS = json.loads((CORE / "model-bands.json").read_text())
REGISTRY = tomllib.loads((CORE / "model-registry.toml").read_text())
BAND_ROWS = {row["id"]: row for row in BANDS["models"]}

RETIRED = "gemma4-31b"
LIVE = "cerberus-reviewer"

#: Every spelling of the RETIRED LOCAL model the tree has used. The hosted
#: spelling ``gemma-4-31b-it`` is deliberately absent: the AMD TokenLab seat
#: still serves those weights, so it is live, not retired.
RETIRED_SPELLINGS = ("gemma4-31b", "local/gemma4-31b", "cerberus-gemma")

#: The hosted spelling of the same weights, still served by AMD TokenLab.
HOSTED = "gemma-4-31b-it"


# ─────────────────────────── the doctor fallback default ───────────────────────────
@pytest.fixture
def no_fallback_env(monkeypatch):
    """Read the in-source default, never a host override."""
    monkeypatch.delenv("DOCTOR_FALLBACK_MODELS", raising=False)
    yield


@pytest.fixture
def doctor_core(no_fallback_env):
    import hive.core.doctor_core as module

    module = importlib.reload(module)
    yield module
    # Leave the modules holding the repo default again for the next test file.
    importlib.reload(module)


def test_the_core_default_fallback_list_names_no_retired_model(doctor_core):
    default = list(doctor_core.DOCTOR_FALLBACK_MODELS)
    assert default, "the fallback default became empty"
    assert not [model for model in default if model.lower() in RETIRED_SPELLINGS]


def test_the_worker_default_fallback_list_names_no_retired_model(no_fallback_env):
    from hive.workers import doctor as doctor_worker

    doctor_worker = importlib.reload(doctor_worker)
    try:
        default = list(doctor_worker.DOCTOR_FALLBACK_MODELS)
        assert default, "the fallback default became empty"
        assert not [model for model in default if model.lower() in RETIRED_SPELLINGS]
    finally:
        importlib.reload(doctor_worker)


def test_the_default_fallback_chain_keeps_one_model_per_rung(doctor_core):
    """Dedupe must not shrink the chain: a rung without a model falls back to
    the phase model, which is the behaviour the default exists to avoid."""
    assert list(doctor_core.DOCTOR_FALLBACK_MODELS) == ["gemma4-e2b", "gemma4-e2b"]


def test_the_default_chain_still_resolves(doctor_core):
    bases = ["http://fallback-a.invalid:8080/v1", "http://fallback-b.invalid:8080/v1"]
    rungs = doctor_core._fallback_rungs(
        "http://phase.invalid:8080/v1",
        "phase-model",
        fallback_bases=bases,
        fallback_models=doctor_core.DOCTOR_FALLBACK_MODELS,
        openweight_model="openweight-model",
    )
    assert rungs == [(bases[0], "gemma4-e2b"), (bases[1], "gemma4-e2b")]


def test_the_env_example_matches_the_default(doctor_core):
    example = REPO / "deploy" / "doctor.container.env.example"
    line = next(row for row in example.read_text().splitlines() if row.startswith("DOCTOR_FALLBACK_MODELS="))
    models = [model.strip() for model in line.split("=", 1)[1].split(",") if model.strip()]
    assert not [model for model in models if model.lower() in RETIRED_SPELLINGS]
    assert models == list(doctor_core.DOCTOR_FALLBACK_MODELS)


# ─────────────────────────── the metadata retirement ───────────────────────────
def test_bands_mark_the_retired_row_instead_of_deleting_it():
    row = BAND_ROWS[RETIRED]  # historical cost/strength rows still resolve
    assert "retired" in row["flags"]
    assert "not-live" in row["flags"]
    assert row["roles_allowed"] == [], "a retired model must not carry a selectable role"
    assert row["unclassified_reason"], "the retirement must say why the row stays"
    # The score/band pair is kept so old rows keep resolving.
    assert row["score"] == 0.449 and row["band"] == "S4"


def test_bands_name_cerberus_reviewer_as_an_alias_of_the_live_model():
    row = BAND_ROWS["muse-glimmer-30b"]
    assert LIVE in row["aliases"]
    assert LIVE in row["providers"]
    assert "retired" not in row["flags"]


def test_family_table_retires_the_old_id_but_keeps_its_family():
    from hive.review_queue import family_of

    exact = FAMILY_TABLE["exact"]
    assert RETIRED in exact, "a historical job row still needs a family"
    assert exact[RETIRED]["family"] == "google"
    assert RETIRED in FAMILY_TABLE["retired"]
    assert "retired_ids" not in FAMILY_TABLE, "the retirement map is keyed 'retired', and its note must say so"
    # The retired id still answers with its family...
    assert family_of(RETIRED) == "google"
    # ...and the live route answers through its own model, meta (Muse), never google.
    assert family_of(LIVE) == "meta"


def test_family_table_leaves_the_hosted_spelling_live():
    """Only the LOCAL ids are retired: AMD TokenLab still serves Gemma-4-31B-IT,
    so the hosted spelling keeps its exact row and is not in the retired map."""
    from hive.review_queue import family_of

    exact = FAMILY_TABLE["exact"]
    assert "Gemma-4-31B-IT" in exact
    assert exact["Gemma-4-31B-IT"]["family"] == "google"
    assert HOSTED not in {name.lower() for name in FAMILY_TABLE["retired"]}
    assert family_of(HOSTED) == "google"


def test_family_table_does_not_give_the_live_route_a_second_row():
    """``cerberus-reviewer`` is a route id, not a model: it resolves through
    muse-glimmer-30b, so it must not be listed a second time."""
    assert LIVE not in FAMILY_TABLE["exact"]
    assert LIVE not in FAMILY_TABLE["retired"]


# ─────────────────────────── the registry ───────────────────────────
def test_registry_keeps_no_retired_engine_placement():
    keys = {row["key"]: row for row in REGISTRY["model"]}
    assert "local/gemma4-31b" not in keys
    for host, slots in REGISTRY["host"].items():
        for slot, key in slots.items():
            assert key != "local/gemma4-31b", f"{host}.{slot} still places the retired model"


def test_registry_names_the_live_cerberus_model():
    """Read through the registry loader, so the shape of the TOML (``[host.x]``
    tables) is the loader's contract, not a test assumption."""
    from hive.core.model_registry import load_registry

    registry = load_registry(CORE / "model-registry.toml")
    live = registry.by_key("local/cerberus-reviewer")
    assert live is not None, "the registry lost the CERBERUS reviewer entry"
    assert live.routes == ("zoder.reviewer",)
    assert "cerberus" in registry.hosts, "the registry lost the cerberus host block"
    assert registry.hosts["cerberus"].get("zoder_reviewer") == "local/cerberus-reviewer"


# ─────────────────────────── selection ───────────────────────────
def test_the_alias_rows_still_resolve_the_retired_id_for_pricing():
    """Historical job rows still price: the ``cerberus-gemma`` alias is kept.

    Retiring the id from ``RETIRED_MODELS`` must not drop the alias row: a past
    job row that names ``cerberus-gemma`` still prices through it, and the
    lookup still answers that the alias points at a retired model.
    """
    from hive.core import job_pricing

    assert job_pricing.LOCAL_MODEL_ALIASES.get("cerberus-gemma") == RETIRED
    # The retired id itself, and every spelling that still resolves onto it.
    assert job_pricing.is_retired(RETIRED)
    for spelling, target in job_pricing.LOCAL_MODEL_ALIASES.items():
        if target in job_pricing.RETIRED_MODELS:
            assert job_pricing.is_retired(spelling), spelling
    # The hosted spelling is not an alias of the retired local id any more.
    assert HOSTED not in job_pricing.LOCAL_MODEL_ALIASES


@pytest.mark.parametrize("spelling", RETIRED_SPELLINGS)
def test_retired_ids_are_reported_as_retired(spelling):
    from hive.core import job_pricing

    assert job_pricing.is_retired(spelling)


def test_the_band_alias_is_reported_as_retired():
    """``cerberus-gemma`` is the band table's alias of the retired row, so the
    lookup answers for it too even though it is not a separate registry key."""
    from hive.core import job_pricing

    assert "cerberus-gemma" in BAND_ROWS[RETIRED]["aliases"]
    assert "cerberus-gemma" not in job_pricing.RETIRED_MODELS
    assert job_pricing.is_retired("cerberus-gemma")


def test_is_retired_is_a_lookup_and_does_not_gate_selection():
    """``is_retired`` only answers the table lookup; it has no side effect on the
    cost path, so an unpriced retired id still resolves through the ordinary
    pricing rules rather than being refused here."""
    from hive.core import job_pricing

    cost = job_pricing.estimate_job_cost("local", RETIRED, 1_000, 100)
    assert cost.source == "local_marginal_zero"


@pytest.mark.parametrize("model", [LIVE, "muse-glimmer-30b", "qwen38", "cerberus-narrator", "", None])
def test_live_and_unknown_ids_are_not_retired(model):
    from hive.core import job_pricing

    assert not job_pricing.is_retired(model)


@pytest.mark.parametrize("spelling", [HOSTED, "Gemma-4-31B-IT", "amd-tokenlab/Gemma-4-31B-IT"])
def test_the_hosted_gemma_4_31b_is_not_retired(spelling):
    """AMD TokenLab still serves the hosted Gemma-4-31B-IT seat: retiring the
    LOCAL ids must not retire the hosted spelling that resolves to it."""
    from hive.core import job_pricing

    assert not job_pricing.is_retired(spelling)


def test_no_retired_id_is_a_roster_route():
    """The local route id and model id are gone; the METERED TokenLab seat that
    serves the same open weights stays (it is a different, live provider)."""
    roster = json.loads((CORE / "reviewer-roster.json").read_text())
    local_retired = ("gemma4-31b", "local/gemma4-31b", "cerberus-gemma")
    for route in roster["routes"]:
        for field in ("id", "model_id", "role_id"):
            value = str(route.get(field) or "").strip().lower()
            assert value not in local_retired, f"roster route {route.get('id')} still names {value}"
    # The metered AMD TokenLab seat for the hosted weights is NOT retired: its
    # route id and model id stay on the roster next to the local routes.
    hosted = {
        route["id"]: route
        for route in roster["routes"]
        if str(route.get("model_id") or "").strip().lower() == HOSTED
    }
    assert hosted, "the metered hosted Gemma-4-31B-IT seat left the roster"
    assert "tokenlab-gemma-4-31b" in hosted
    for route in hosted.values():
        assert route.get("provider_id") == "amd-tokenlab", route["id"]
        assert str(route.get("model_id") or "").strip().lower() == HOSTED


# ─────────────────────── fallback chain shape ───────────────────────
def test_a_shorter_model_list_than_rungs_reuses_the_phase_model():
    """Contract of ``_fallback_rungs``: the model list is positional with the
    base list (index 0 is the phase base), so when it is shorter than the base
    chain the trailing rungs reuse the phase model instead of indexing past the
    end. The phase and listed models differ here, so a rung built by index
    lookup cannot pass for a rung that reused the phase model."""
    from hive.core import doctor_core

    rungs = doctor_core._fallback_rungs(
        "http://phase.invalid",
        "phase-only-model",
        fallback_bases=["http://phase.invalid", "http://a.invalid", "http://b.invalid"],
        # Positional: index 0 belongs to the phase base; index 1 is the first rung.
        fallback_models=["phase-base-model", "listed-model"],
    )
    assert [base for base, _ in rungs] == ["http://a.invalid", "http://b.invalid"]
    # The first rung takes its positional model; the rung past the end of the
    # list reuses the phase model, which is distinct from any listed model.
    assert [model for _, model in rungs] == ["listed-model", "phase-only-model"]
    assert rungs[1][1] != rungs[0][1]


def test_the_default_fallback_default_is_neither_empty_nor_all_retired(doctor_core):
    # ``doctor_core`` reloads the module with DOCTOR_FALLBACK_MODELS unset, so a
    # host override set before the first import cannot leak into this reading.
    from hive.core import job_pricing

    models = list(doctor_core.DOCTOR_FALLBACK_MODELS)
    assert models, "the doctor fallback model default must not be empty"
    assert not [m for m in models if job_pricing.is_retired(m)]
