"""Legacy-doctor retirement switches (HCP-02 phase 1, operator 2026-11-07).

The doctor still runs every sweep it ever had. The control-plane loops now
cover some of them; ``docs/control-plane/DOCTOR-RETIREMENT.md`` is the full
inventory (what each hook does, which loop covers it, what is still
doctor-only, and the order to switch things off).

This module holds ONLY the switches for doctor functions a live loop already
covers, so each can be turned off the day its replacement is trusted, without
a code change. Rules:

* every switch defaults ON: an unset variable changes nothing;
* only an explicit ``0``/``off``/``false``/``no`` turns a hook off;
* a doctor-only function has no switch here (switching it off would drop the
  work, not hand it over); its switch arrives with the loop that replaces it;
* the variables are read on every call, so a restart is not needed to see a
  new value in tests, and the doctor's status record shows the live state.

Stdlib only, like the other doctor siblings, so the container imports it
without the rest of the package.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

_OFF = ("0", "off", "false", "no")


@dataclass(frozen=True)
class Switch:
    """One kill switch: the variable, the loop that replaces the hook, and how."""

    env: str
    loop: str
    covered_by: str


#: hook name (as the doctor status names it) -> its switch.
SWITCHES: dict[str, Switch] = {
    "prefetch_review_mirrors": Switch(
        env="HIVE_DOCTOR_SWEEP_MIRROR_PREFETCH",
        loop="verifier / merge_train",
        covered_by=(
            "its only consumer is the remediation sweep (HIVE_DOCTOR_REMEDIATE=0 live); the verifier and "
            "merge-train loops keep their own mirrors"
        ),
    ),
    "settle_merged_sweep": Switch(
        env="HIVE_DOCTOR_SWEEP_MERGED_SETTLE",
        loop="disposition",
        covered_by="disposition rule superseded_by_merged -> close_with_evidence (live executor)",
    ),
}

#: Triage scenarios a live loop already resolves -> the loop and rule.
MIGRATED_SCENARIOS: dict[str, str] = {
    "S5": "reviewer loop head_match rule: a review is submitted for the exact delivered head (live)",
    "S10": "verifier loop: only introduced failures (merged minus base) block (live)",
    "S12": "disposition superseded_by_merged -> close_with_evidence (live)",
}

#: Comma-separated scenario ids the doctor stops ACTING on (it still labels the row).
SCENARIOS_OFF_ENV = "HIVE_DOCTOR_SCENARIOS_OFF"


def _source(env: Mapping[str, Any] | None) -> Mapping[str, Any]:
    return os.environ if env is None else env


def _is_off(value: Any) -> bool:
    return str(value if value is not None else "").strip().lower() in _OFF


def enabled(hook: str, env: Mapping[str, Any] | None = None) -> bool:
    """Whether ``hook`` runs. A hook with no switch here always runs."""
    spec = SWITCHES.get(str(hook or ""))
    if spec is None:
        return True
    return not _is_off(_source(env).get(spec.env))


def refusal(hook: str) -> str:
    """The ``refused`` text a switched-off hook reports: ``<ENV>=0``."""
    return f"{SWITCHES[hook].env}=0"


def disabled_hooks(env: Mapping[str, Any] | None = None) -> dict[str, str]:
    """``hook -> variable`` for every hook switched off right now."""
    return {hook: spec.env for hook, spec in SWITCHES.items() if not enabled(hook, env)}


def _listed(env: Mapping[str, Any] | None) -> list[str]:
    raw = str(_source(env).get(SCENARIOS_OFF_ENV) or "")
    return sorted({part.strip().upper() for part in raw.split(",") if part.strip()})


def disabled_scenarios(env: Mapping[str, Any] | None = None) -> list[str]:
    """The listed scenario ids the doctor hands over (migrated ones only), in list order."""
    raw = str(_source(env).get(SCENARIOS_OFF_ENV) or "")
    out: list[str] = []
    for part in raw.split(","):
        sid = part.strip().upper()
        if sid in MIGRATED_SCENARIOS and sid not in out:
            out.append(sid)
    return out


def ignored_scenarios(env: Mapping[str, Any] | None = None) -> list[str]:
    """Listed ids that are NOT switched off: doctor-only or unknown scenarios (sorted)."""
    return [sid for sid in _listed(env) if sid not in MIGRATED_SCENARIOS]


def scenario_enabled(scenario: str, env: Mapping[str, Any] | None = None) -> bool:
    """Whether the doctor still acts on ``scenario`` (always True for a doctor-only one)."""
    return str(scenario or "").strip().upper() not in disabled_scenarios(env)


def scenario_owner(scenario: str) -> str:
    """The loop that resolves a migrated scenario ('' when none)."""
    return MIGRATED_SCENARIOS.get(str(scenario or "").strip().upper(), "")
