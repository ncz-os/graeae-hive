"""Marginal job cost from claimed execution provenance and worker usage.

The fleet has no configured third-party catch-all tariff. Unresolved routes
return NULL with a reason. Direct providers can use their registry wildcard
when the registry explicitly defines one.
"""

from __future__ import annotations

import json
import math
from dataclasses import dataclass
from functools import lru_cache

from hive.core.model_registry import ModelEntry, load_registry
from hive.core.models import PROVIDER_COST_TIER

MAX_JOB_TOKENS = 50_000_000

# Engine refs from the worker ladder and provider manifest. The model still
# selects the registry row within the mapped provider (or providers).
PROVIDER_REFS = {
    "coder": ("local",),
    "reviewer": ("local",),
    "reviewer.backup": ("nvidia",),
    "tydeus-coder": ("local",),
    "tydeus-reviewer": ("local",),
    "tydeus_reviewer": ("local",),
    "eih_reviewer": ("nvidia",),
    "eih": ("nvidia",),
    "nvidia-eih": ("nvidia",),
    "xai_build": ("xai",),
    "cerberus-reviewer": ("local",),
    "deepseek": ("deepseek-direct",),
    "muse": ("meta",),
    "muse_contrib": ("meta",),
    "muse_spark": ("meta",),
    "muse_wonder": ("meta",),
    "meta-muse-contrib": ("meta",),
    "muse-contributor": ("meta",),
    "meta-muse-wonder": ("meta",),
    "tokenlab_deepseek": ("amd-tokenlab",),
    "tokenlab_deepseek_v4": ("amd-tokenlab",),
    "tokenlab_gemma": ("amd-tokenlab",),
    "tokenlab_qwen": ("amd-tokenlab",),
    "arcee": ("arcee",),
    "openrouter_free": (),
    "google-gemini-argon": ("gemini",),
    "gemini_argon": ("gemini",),
    "claude": ("anthropic",),
}
#: Model ids that are no longer served anywhere. They stay resolvable (the
#: alias rows below and the ``local/gemma4-31b`` pricing record keep historical
#: job cost rows priced). This set is only the lookup table behind
#: ``is_retired``; it does not gate route selection by itself -- callers that
#: pick a route must consult ``is_retired`` (selection gating is not
#: implemented here). ``gemma4-31b`` was retired 2026-11-20 when the CERBERUS
#: engine moved to ``cerberus-reviewer`` (Muse Glimmer).
#:
#: Only the LOCAL spellings are retired. ``gemma-4-31b-it`` is deliberately
#: absent: the hosted ``amd-tokenlab/Gemma-4-31B-IT`` seat still serves the same
#: open weights, so the hosted spelling stays live and is not aliased to the
#: retired local id.
RETIRED_MODELS = frozenset({"gemma4-31b", "local/gemma4-31b"})

LOCAL_MODEL_ALIASES = {
    "arete-27b": "qwen38",
    "qwen3.8-27b": "qwen38",
    "tydeus-qwen38": "qwen38",
    "cerberus-gemma": "gemma4-31b",
    "cerberus-reviewer": "muse-glimmer-30b",
    "cerberus-narrator": "muse-glimmer-30b",
    "tydeus-gemma26": "tydeus-reviewer",
    "tydeus_reviewer": "tydeus-reviewer",
}


def is_retired(model: str | None) -> bool:
    """True when ``model`` names a retired model, under any recognised spelling."""
    name = str(model or "").strip().lower()
    if not name:
        return False
    return name in RETIRED_MODELS or LOCAL_MODEL_ALIASES.get(name) in RETIRED_MODELS


METERED_MODEL_ALIASES = {
    ("meta", "muse_contrib"): "muse-spark-1.3-contributor",
    ("meta", "muse_wonder"): "muse-wonder-1.0",
    ("deepseek-direct", "deepseek"): "deepseek-flash",
}
PLAN_REFS = {
    "minimax",
    "minimax_flash",
    "minimax-flash",
    "minimax-m3",
    "mimo",
    "mimo-plan",
    "xiaomi",
    "mimo_flash",
    "mimo_pro",
    "xiaomi-mimo",
    "xiaomi-mimo-pro",
    "alibaba-plan",
    "alibaba_plan",
    # Existing ChatGPT Pro fleet routes.
    "openai",
    "codex",
    "codex-oauth",
    "codex-cli",
    "gpt",
    "chatgpt",
}
LOCAL_REFS = {"local", "local-llamacpp", "local-vllm", "ollama", "ollama-cerberus"}
USAGE_FIELDS = {
    "tokens_in",
    "tokens_out",
    "tokens_total",
    "tokens_cached",
    "cache_hit_tokens",
    "prompt_cache_hit_tokens",
    "total_cost",
    "cost_usd",
}


@dataclass(frozen=True)
class JobCost:
    usd: float | None
    source: str
    suspect_tokens: bool = False
    registry_priced: bool | None = None

    def evidence(self) -> dict:
        evidence = {"source": self.source, "suspect_tokens": self.suspect_tokens}
        if self.registry_priced is not None:
            evidence["registry_priced"] = self.registry_priced
        return evidence


@lru_cache(maxsize=1)
def _registry_models() -> dict[str, ModelEntry]:
    return {row.key.lower(): row for row in load_registry().models}


def _lookup_model(provider: str, model: str, *, wildcard: bool) -> ModelEntry | None:
    models = _registry_models()
    if provider == "zoder":
        if model in models and models[model].model != "*":
            return models[model]
        matches = [row for row in models.values() if model and model == row.model.lower() and model != "*"]
        return matches[0] if len(matches) == 1 else None

    for name in PROVIDER_REFS.get(provider, (provider,)):
        leaf = model.removeprefix(name + "/")
        leaf = METERED_MODEL_ALIASES.get((name, leaf), leaf)
        if name == "local":
            leaf = LOCAL_MODEL_ALIASES.get(leaf, leaf)
        if name == "nvidia" and leaf == "nemotron35":
            leaf = "nemotron-35"
        for key in (f"{name}/{leaf}", f"{name}/{leaf.rsplit('/', 1)[-1]}"):
            if leaf and leaf != "*" and key in models:
                return models[key]
    # Direct provider labels retain their curated wildcard rates. Engine
    # refs must identify the claimed model before any metered price is used.
    return models.get(f"{provider}/*") if wildcard else None


def decode_result(result) -> dict:
    if isinstance(result, str):
        try:
            result = json.loads(result)
        except ValueError:
            return {}
    return result if isinstance(result, dict) else {}


def has_usage(result: dict) -> bool:
    # A boolean cache_hit is a job-result cache marker.
    return any(result.get(field) is not None for field in USAGE_FIELDS) or type(result.get("cache_hit")) is int


def _token_count(value) -> int:
    if value is None:
        return 0
    if type(value) not in (int, str):
        raise ValueError("invalid token count")
    count = int(value)
    if not 0 <= count <= MAX_JOB_TOKENS:
        raise ValueError("invalid token count")
    return count


def estimate_job_cost(
    provider: str | None,
    model: str | None,
    tokens_in=None,
    tokens_out=None,
    result: dict | None = None,
) -> JobCost:
    """Return marginal USD and its audit evidence. Unresolved charges have NULL USD."""
    result = result or {}
    provider = (provider or "").strip().lower()
    model = (model or "").strip().lower()
    ref = provider.removeprefix("custom.").removeprefix("zoder.")
    engine_ref = provider.startswith(("custom.", "zoder."))
    plan = ref in PLAN_REFS or ref.replace("-", "_").startswith(("minimax", "alibaba_plan_", "mimo"))

    cached = next(
        (
            result[k]
            for k in ("tokens_cached", "cache_hit_tokens", "prompt_cache_hit_tokens")
            if result.get(k) is not None
        ),
        None,
    )
    if cached is None and type(result.get("cache_hit")) is int:
        cached = result["cache_hit"]

    suspect = False
    try:
        in_count = _token_count(result.get("tokens_in") if tokens_in is None else tokens_in)
        out_count = _token_count(result.get("tokens_out") if tokens_out is None else tokens_out)
        if not in_count and not out_count:
            out_count = _token_count(result.get("tokens_total"))
        cached_count = _token_count(cached)
        suspect = cached_count > in_count
    except ValueError:
        suspect = True

    # Known zero-marginal routes can be priced even when their counters are bad.
    if plan:
        return JobCost(0.0, "plan_marginal_zero", suspect)
    if ref in LOCAL_REFS:
        return JobCost(0.0, "local_marginal_zero", suspect)
    entry = _lookup_model(ref, model, wildcard=not engine_ref)
    if entry and entry.provider in {"minimax", "alibaba-plan", "xiaomi"}:
        return JobCost(0.0, "plan_marginal_zero", suspect)
    if entry and entry.provider == "local":
        return JobCost(0.0, "local_marginal_zero", suspect)
    if entry is None:
        if engine_ref:
            for field in ("total_cost", "cost_usd"):
                value = result.get(field)
                if type(value) in (int, float, str):
                    try:
                        reported = float(value)
                    except (ValueError, OverflowError):
                        continue
                    if math.isfinite(reported) and reported >= 0:
                        return JobCost(reported, "reported_cost", suspect, registry_priced=False)
        configured = (
            ref in PROVIDER_REFS
            or ref in PROVIDER_COST_TIER
            or ref == "zoder"
            or any(row.provider == ref for row in _registry_models().values())
        )
        source = "unknown_model_rate" if configured and ref != "unknown" else "unknown_provider"
        return JobCost(None, source)
    for field in ("total_cost", "cost_usd"):
        value = result.get(field)
        if type(value) in (int, float, str):
            try:
                reported = float(value)
            except (ValueError, OverflowError):
                continue
            if math.isfinite(reported) and reported >= 0:
                return JobCost(reported, "reported_cost", suspect)

    if suspect:
        return JobCost(None, "suspect_tokens", True)
    if (
        tokens_in is None
        and tokens_out is None
        and all(result.get(field) is None for field in ("tokens_in", "tokens_out", "tokens_total"))
    ):
        return JobCost(None, "missing_token_usage")
    cache_rate = entry.price_cached_in if entry.price_cached_in is not None else entry.price_in
    usd = (in_count - cached_count) * entry.price_in + cached_count * cache_rate + out_count * entry.price_out
    return JobCost(round(usd / 1_000_000, 6), "registry")
