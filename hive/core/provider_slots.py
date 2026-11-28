"""Canonical slot providers and their operator-configured caps."""

import os
import tomllib
from contextlib import suppress
from pathlib import Path

ALIASES = {
    "alibaba": "alibaba-plan",
    "mimo": "mimo-plan",
    "xiaomi": "mimo-plan",
    "xiaomi-mimo": "mimo-plan",
    "xiaomi-mimo-pro": "mimo-plan",
    "minimax-plan": "minimax",
    "minimax-flash": "minimax",
    "minimax-m3": "minimax",
}

SLOT_CONFIG = Path(__file__).with_name("provider-slots.toml")


def read_caps(content: bytes):
    result = tomllib.loads(content.decode("utf-8"))["caps"]
    if not isinstance(result, dict) or any(type(cap) is not int or cap < 1 for cap in result.values()):
        raise ValueError("provider caps must be positive integers")
    return result


_CONFIG_BYTES = SLOT_CONFIG.read_bytes()
DEFAULT_CAPS = read_caps(_CONFIG_BYTES)
_CONFIG = tomllib.loads(_CONFIG_BYTES.decode("utf-8"))
SEEDS = _CONFIG.get("seeds", {})
CEILINGS = _CONFIG.get("ceilings", {})
FAMILIES = _CONFIG.get("families", {})


def ceilings():
    configured = caps()
    return {provider: min(configured[provider], CEILINGS.get(provider, configured[provider]))
            for provider in configured}


def seeds():
    configured = caps()
    return {provider: min(configured[provider], SEEDS.get(provider, configured[provider]))
            for provider in configured}

SLOT_ROUTES = {
    row["provider"]: frozenset(row["models"])
    for row in _CONFIG["slot"]
}
ALIASES.update(
    (alias, row["provider"])
    for row in _CONFIG["slot"]
    for alias in row.get("provider_aliases", ())
)

# Match exclusions by account and model so hosted accounts retain their caps.
UNCAPPED_LOCAL = frozenset(
    (account, model) for model, accounts in _CONFIG["uncapped"].items()
    for account in accounts
)


def canonical(provider):
    name = (provider or "").strip().lower()
    return "alibaba-plan" if name.startswith("alibaba-plan-") else ALIASES.get(name, name)


def caps():
    result = DEFAULT_CAPS.copy()
    for provider, default in result.items():
        env = "HIVE_SLOTS_" + provider.upper().replace("-", "_")
        value = os.getenv(env, str(default))
        if provider == "alibaba-plan":
            value = os.getenv("HIVE_PLAN_LANE_MAX", value)
        with suppress(ValueError):
            result[provider] = max(1, int(value))
    return result


def claim_provider(model, provider):
    """Map a claim's selected route to the account it consumes."""
    route = (model or "").strip().lower().removeprefix("route:")
    namespace, separator, leaf = route.partition("/")
    account = canonical(provider)
    model_name = route.rsplit("/", 1)[-1]
    # A hosted namespace can supply the account when no local engine is named.
    local_route = not separator or namespace == "local"
    if (local_route or account not in ("", "local")) and (account, model_name) in UNCAPPED_LOCAL:
        return None

    if route.startswith("mimo-") and not leaf:
        return "mimo-plan"
    namespace_account = canonical(namespace)
    if namespace_account in SLOT_ROUTES and leaf in SLOT_ROUTES[namespace_account]:
        return namespace_account
    if namespace_account in DEFAULT_CAPS:
        return namespace_account
    if account in DEFAULT_CAPS and account not in SLOT_ROUTES:
        return account

    if namespace == "local" and separator and account in ("", "local"):
        # The registry's fully qualified local route can supply the provider.
        return next((slot for slot, models in SLOT_ROUTES.items() if leaf in models), None)
    if provider and (provider or "").strip().lower() == "local" and not separator:
        # The shared `local` profile names no single engine: the model picks the slot.
        return next((slot for slot, models in SLOT_ROUTES.items() if model_name in models), None)
    if account in SLOT_ROUTES:
        candidate = leaf if namespace == "local" else route
        if candidate in SLOT_ROUTES[account]:
            return account
    return None
