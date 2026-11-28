"""Eligibility + routing-kind domain (Phase 1a extraction from agent_bus.py).

Worker authorization predicates: which agent may take which job, by kind
affinity, capability match, host scope, cost tier, and provider-as-capability
gate. Pure functions over dicts — no FastAPI, no DB.
"""

from __future__ import annotations

import os
from typing import Any

import queue_logic
from hive.bus.domain import elastic_slots
from hive.core.models import COST_TIERS

RUNTIME_KIND_MAP: dict[str, set[str]] = {
    "claude-code": {"claude", "claude-code"},
    "claude-cli": {"claude", "claude-code"},
    "opencode": {"opencode"},  # opencode CAN run any model — kind=opencode
    "opencode-cli": {"opencode"},
    "codex": {"codex"},
    "codex-cli": {"codex"},
    "hermes": {"hermes"},
    "freebuff": {"freebuff"},  # Freebuff agentic CLI (operator 2026-10-29) -- its own kind, no aliasing
    "freebuff-cli": {"freebuff"},
    "codebuff": {"freebuff"},  # the CLI Freebuff ships as; registers as kind=freebuff
    "zeroclaw": {"zeroclaw"},  # zeroclaw is its own kind; does not alias codex/opencode/claude
    "openclaw": {"openclaw"},
    "ic-engine": {"ic-engine"},
    "mnemos": {"mnemos"},
    "human": {"human"},
    "claude": {"claude"},
    "system": {"system"},  # fleet hosts (ARGOS/TYPHON/HYDRA/MEDUSA/CERBERUS/PROTEUS/cixmini)
    "doctor": {"doctor"},  # PYTHIA zeroclaw doctor — triage authority + DB access
    "dream-walker": {"dream-walker"},
    "unknown": {"unknown"},
}
# INVARIANT (locked 2026-10-17 by
# test_alias_table_does_not_bridge_doctor_to_executor_kinds and
# test_runtime_kind_map_invariant_fires_when_executor_aliases_doctor):
# "doctor" MUST NOT appear in any executor runtime's alias set. If a future
# edit adds it (e.g. for a "doctor-zc" runtime that runs codex dispatches),
# a normal worker job with eligible_kinds=["zeroclaw"] would alias through
# to a doctor-kind agent -- exactly the live claim/release churn this
# module fixes (reproduced 2026-10-17, fix:singularity-shell-about-graphic).
# Doctor scope is enforced at _doctor_scope_allowed / job_agent_eligible,
# NOT via the alias table; the alias table must keep doctor isolated so the
# alias-set match in job_agent_eligible's non-doctor path cannot re-introduce
# the leak. A violating source edit raises at import time so the bus cannot
# come up with a bridged alias table.
_DOCTOR_EXECUTOR_RUNTIMES = frozenset(
    {
        "zeroclaw",
        "codex",
        "codex-cli",
        "opencode",
        "opencode-cli",
        "claude",
        "claude-code",
        "claude-cli",
        "freebuff",
        "freebuff-cli",
        "codebuff",
    }
)
for _rt in _DOCTOR_EXECUTOR_RUNTIMES:
    if "doctor" in RUNTIME_KIND_MAP.get(_rt, set()):
        raise RuntimeError(
            f"RUNTIME_KIND_MAP invariant violated: executor runtime {_rt!r} "
            "aliases include 'doctor' -- this would re-leak normal worker "
            "jobs to a doctor agent (live incident 2026-10-17, "
            "fix:singularity-shell-about-graphic). Move 'doctor' out of "
            "executor alias sets; doctor scope is enforced in "
            "_doctor_scope_allowed, not via the alias table."
        )
del _rt


# cixmini left this set 2026-11-15 (operator: "cixmini is a powerful host, run builds and authoring and reviewing on it"):
# with it in the set every build:zeroclaw claim answered 204 and the host sat idle.
NARROW_HOSTS = {"bigpi", "clawpi", "zeropi"}

#: The hosts that make up the temporary worker pool: their worker registers as
#: ``pool-<label>`` (the fleet's stable identity across re-images).
POOL_HOST_PREFIX = "pool-"
#: The one capability a pool host may be given work for, today.
POOL_LIGHT_CAPABILITY = "hard:pool:light"
#: Advertised by the converted pool worker (the ordinary hive_worker family): such a host is no longer
#: light-only (operator 2026-11-06: pool hosts accept all jobs).
POOL_FULL_CAPABILITY = "pool:full"


#: Verify jobs (clone + suite on base and head + failure diff, no model) run on dedicated verify workers so they never
#: hold a coding/review worker slot (operator 2026-11-11: "workers on hosts should not be using up worker slots for
#: verify"). An agent advertising VERIFY_ONLY_CAPABILITY takes verify jobs only; with HIVE_VERIFY_DEDICATED=1 the
#: other agents stop taking them. Off by default, so verify keeps running until the verify workers are installed.
VERIFY_ONLY_CAPABILITY = "verify-only"
VERIFY_DEDICATED_ENV = "HIVE_VERIFY_DEDICATED"


def verify_dedicated(env: Any = None) -> bool:
    source = os.environ if env is None else env
    return str(source.get(VERIFY_DEDICATED_ENV, "")).strip().lower() in ("1", "true", "yes", "on")


def pool_light_only(agent_host: str, agent_caps: Any) -> bool:
    """A pool-* host that does not advertise ``pool:full`` still runs the old driver worker."""
    if not str(agent_host or "").startswith(POOL_HOST_PREFIX):
        return False
    caps = {str(c).strip().lower() for c in (agent_caps or [])}
    return POOL_FULL_CAPABILITY not in caps


NARROW_ALLOWLIST = ("cixmini-os:", "ncz-os-", "fleet-infra:")


_HOLD_HOSTS = {
    "codex-manual-rescue",
    "rescue-guard-hold",
    "completion-repair-hold",
    "zcgate-release-sink",
}


KIND_KIND_AFFINITY: dict[str, list[str]] = {
    # Dream-walker analytics jobs are handled by the zeropi dream-walker
    # runtime. They do not need a git workspace and must not be claimed by
    # generic code workers that fail preflight with no_workspace_for_kind.
    "dream-walker:": ["dream-walker"],
    "freebuff:": ["freebuff"],
}


KIND_WORKSPACE_CAPABILITY: dict[str, str] = {
    # Linux-compile jobs (rust cargo etc) -> only workers advertising linux-compile
    # (ULTRA in-VM compile worker). Keeps compile OFF the macOS native authoring
    # workers (which would fail to build linux targets). 2026-06-12.
    "build:zeroclaw": "hard:linux-compile",
    "zeroclaw:": "hard:linux-compile",
    "ncz-os-zeroclaw:": "hard:linux-compile",
    # zoder (ncz-os rust workspace, sibling to zeroclaw) -> linux-compile hosts only
    "zoder:": "hard:linux-compile",
    "ncz-os-zoder:": "hard:linux-compile",
    "compile:": "hard:linux-compile",
    # mnemos rust hot-path jobs -> rust+CI hosts only (cerberus/hydra/achilles).
    # Most mnemos work has NO such requirement and stays claimable by any host;
    # tag a job build:mnemos-rust / mnemos-rust: / compile:mnemos to gate it. 2026-06-21.
    "build:mnemos-rust": "hard:linux-compile",
    "mnemos-rust:": "hard:linux-compile",
    "compile:mnemos": "hard:linux-compile",
    # A LIGHT build (2026-11-05, operator path B): the ncz pool hosts run the
    # fleet worker with LAN-only routes and no build harness (no zc_oneshot.py,
    # no ZC_BUILD_ONESHOT_PATH), so every build:* job they claimed died before
    # the author ran. ``build:light`` routes to the pool capability those hosts
    # do advertise (HIVE_WORKER_CAPS=pool:light,ncz-test) as a HARD label -- the
    # same shape as hard:linux-compile, because a bare label would only be soft
    # affinity and any compile-only host would keep claiming light builds.
    "build:light": "hard:pool:light",
    "test:provider-bench-1-readme-fix-deepseek-pro": "workspace-riskybiz",
    "test:provider-bench-2-typo-deepseek-pro": "workspace-riskybiz",
    "test:provider-bench-": "workspace-riskybiz",
    "triage:test:provider-bench-": "workspace-riskybiz",
    "riskybiz:p2-per-page-last-updated-and-sitemap": "workspace-riskybiz",
    "riskybiz:": "workspace-riskybiz",
}


HEAVY_REPO_KIND_PREFIXES = ("zeroclaw:", "ncz-os-zeroclaw:")


# ── Doctor scope (2026-10-17) ──────────────────────────────────────────────
# The doctor registers with kind "doctor". The bus matcher is kind-filtered
# only by eligible_kinds, so a normal worker job (eligible_kinds
# ["zeroclaw"], or the wildcard "*") matched the doctor too -- reproduced live
# 2026-10-17: the doctor claimed fix:singularity-shell-about-graphic and had to
# release it back (claim/release churn). The doctor is a triage brain, not an
# executor, so scope it here at the source instead.
DOCTOR_KIND = "doctor"
DOCTOR_JOB_KIND_PREFIXES = ("triage:", "doctor:")
# The doctor's own codex dispatches are round-tripped by the zero-triage path
# (zeroclaw_doctor.py consumes them), not executed by the triage brain itself.
DOCTOR_JOB_KIND_EXCLUDE_PREFIXES = ("doctor:codex-fix:",)


THROTTLE_HEADROOM = 0.85  # at >=85% of plan cap, prefer non-subscription workers for tier-B/C jobs


LLM_CAP_GATE = os.environ.get("HIVE_LLM_CAP_GATE", "0").strip().lower() in (
    "1",
    "true",
    "yes",
    "on",
)


def _norm_str(value: Any) -> str:
    return value.lower() if isinstance(value, str) else ""


def _norm_str_set(values: Any) -> set[str]:
    return {_norm_str(v) for v in (values or []) if _norm_str(v)}


def agent_kind_aliases(kind: str, runtime: str | None) -> set[str]:
    kind = _norm_str(kind)
    runtime = _norm_str(runtime)
    aliases = {kind}
    if runtime:
        aliases.add(runtime)
        aliases.update(RUNTIME_KIND_MAP.get(runtime, set()))
    for rt, kinds in RUNTIME_KIND_MAP.items():
        if kind in kinds:
            aliases.add(rt)
            aliases.update(kinds)
    # ALL-EXECUTORS-ELIGIBLE union REMOVED 2026-09-15. It existed so a job
    # marked for one executor kind (claude/codex/zeroclaw/opencode) was
    # claimable by any of them, on the premise that "they differ only at
    # DISPATCH (zeroclaw routes per-model by complexity via KNEMON)" -- true
    # under the old zc-gateway/zeroclaw_wss_worker_v2.py architecture, where
    # KNEMON picked the real model server-side regardless of which agent
    # claimed the job. hive_worker.py (the fleet-wide replacement worker,
    # deployed to every host this session) does NOT call KNEMON at all --
    # WORKER_KIND directly selects the execution tool (`zoder loop` for
    # zeroclaw, `codex exec` for codex). With the union still active, a
    # codex-kind worker could claim a job with eligible_kinds=["zeroclaw"]
    # and literally run it via `codex exec` instead of zoder -- reproduced
    # live 2026-09-15 (TYDEUS's codex worker claimed + ran a zeroclaw smoke
    # test job). Kind is strict again; a job's eligible_kinds now means what
    # it says.
    # Doctor isolation (2026-10-17, source fix for live incident
    # fix:singularity-shell-about-graphic): a doctor agent must never carry
    # executor aliases. The kind/runtime/alias-set path above is purely
    # data-driven from RUNTIME_KIND_MAP -- if a future edit ever made
    # "doctor" an alias of an executor runtime, aliases would silently pick
    # it up. Drop executor aliases for doctor agents so the alias-set match
    # in job_agent_eligible cannot bridge the two worlds. The actual
    # doctor-scope matching lives in _doctor_scope_allowed /
    # job_agent_eligible's doctor branch; this strip is defence-in-depth so
    # the alias set alone cannot trigger an executor-eligible_kinds match.
    if kind == DOCTOR_KIND or runtime == DOCTOR_KIND:
        aliases -= _DOCTOR_EXECUTOR_ALIASES
    aliases.discard("")
    return aliases


# Aliases that, if present in agent_kind_aliases for a doctor agent, would
# let a normal worker job with that exact eligible_kinds entry match the
# doctor by alias-set intersection (job_agent_eligible's non-doctor path).
# We strip them for any doctor agent so the alias-set alone can never
# bridge doctor<->executor. Locked at import time by the RUNTIME_KIND_MAP
# invariant check above.
_DOCTOR_EXECUTOR_ALIASES = frozenset(
    {
        "zeroclaw",
        "codex",
        "codex-cli",
        "opencode",
        "opencode-cli",
        "claude",
        "claude-code",
        "claude-cli",
        "freebuff",
    }
)


def workspace_capability_for_kind(kind: str) -> str | None:
    kind = _norm_str(kind)
    for prefix, capability in KIND_WORKSPACE_CAPABILITY.items():
        if kind.startswith(prefix):
            return capability
    return None


def kind_affinity_for_kind(kind: str) -> list[str] | None:
    kind = _norm_str(kind)
    if kind == "freebuff":
        return ["freebuff"]
    for prefix, kinds in KIND_KIND_AFFINITY.items():
        if kind.startswith(prefix):
            return kinds
    return None


def heavy_repo_required_for_kind(kind: str) -> bool:
    kind = _norm_str(kind)
    return any(kind.startswith(prefix) for prefix in HEAVY_REPO_KIND_PREFIXES)


def agent_is_doctor(agent: dict[str, Any]) -> bool:
    """True when this agent is a triage doctor (kind or runtime == 'doctor')."""
    return any(_norm_str(agent.get(key)) == DOCTOR_KIND for key in ("kind", "runtime"))


def _doctor_scope_allowed(job: dict[str, Any], kinds: set[str]) -> tuple[bool, str]:
    """Doctor agents may only take triage:* / doctor:* work.

    Restriction (2026-10-17 source fix, live incident
    fix:singularity-shell-about-graphic, eligible_kinds=['zeroclaw']):
    doctor agents are triage brains, not executors. The bus matcher used to
    offer them any normal worker job because job_agent_eligible filtered on
    eligible_kinds alone. We now enforce the doctor scope explicitly here:

      1. Explicit opt-in: a job whose eligible_kinds lists 'doctor' is in
         scope regardless of its kind prefix -- UNLESS the kind is on
         DOCTOR_JOB_KIND_EXCLUDE_PREFIXES, which is always excluded even
         with an explicit opt-in (see rule 5 below).
      2. Otherwise the job kind must start with one of DOCTOR_JOB_KIND_PREFIXES
         ("triage:", "doctor:").
      3. The wildcard "*" in eligible_kinds is NEVER an opt-in for a doctor
         (that is exactly what leaked worker jobs to the doctor in the first
         place). It is treated as if it were not present.
      4. Executor aliases in eligible_kinds ("zeroclaw", "codex", ...) are
         NEVER an opt-in for a doctor -- they describe executor capabilities,
         not doctor ones. They are stripped from the kinds set before the
         opt-in check, so a job listing ['zeroclaw'] cannot claim to opt in
         just because the doctor happens to be one of many kinds.
      5. DOCTOR_JOB_KIND_EXCLUDE_PREFIXES ("doctor:codex-fix:") is ALWAYS
         excluded -- even with an explicit 'doctor' opt-in. Those dispatches
         are submitted by the doctor itself (action_dispatch_codex_fix,
         eligible_kinds=['zeroclaw']) and round-tripped by zero-triage
         (zeroclaw_doctor.py consumes them via /v1/jobs/next); the doctor
         dispatches them but never executes one. The exclude check therefore
         runs BEFORE the opt-in check, so a 'doctor:codex-fix:*' job with
         eligible_kinds=['doctor'] is rejected, not opted in.
    """
    j_kind = _norm_str(job.get("kind"))

    # The exclude check ALWAYS runs -- before the opt-in check -- so a job
    # whose kind is 'doctor:codex-fix:*' (a doctor-dispatched codex-fix job)
    # cannot be claimed by the doctor regardless of whether eligible_kinds
    # lists 'doctor'. Those jobs are submitted with eligible_kinds=['zeroclaw']
    # and consumed by the zeroclaw worker via the zero-triage round trip;
    # the doctor dispatching them is the only legitimate path and it goes
    # straight to the worker -- the doctor never executes one itself.
    if j_kind.startswith(DOCTOR_JOB_KIND_EXCLUDE_PREFIXES):
        return (
            False,
            f"doctor out of scope for excluded kind {j_kind!r} (codex-fix "
            "dispatch -- round-tripped by zero-triage, not executed by the "
            "doctor; the exclude applies even with an explicit 'doctor' "
            "opt-in in eligible_kinds)",
        )

    # Strip executor aliases and the wildcard from the kinds set: none of
    # those are opt-ins for a doctor agent. Only a literal "doctor" entry
    # in eligible_kinds is. This is the line that closes the
    # fix:singularity-shell-about-graphic leak: a job whose only eligible
    # kind is "zeroclaw" (or "*") cannot pass the opt-in check below.
    opt_in_kinds = kinds - DOCTOR_OPT_IN_EXCLUDE_ALIASES

    if DOCTOR_KIND in opt_in_kinds:
        return True, "eligible"
    if j_kind.startswith(DOCTOR_JOB_KIND_PREFIXES):
        return True, "eligible"
    return (
        False,
        f"doctor is out of scope for kind {j_kind!r} (eligible only for "
        f"{list(DOCTOR_JOB_KIND_PREFIXES)} kinds, or jobs explicitly listing "
        f"'doctor' in eligible_kinds; '*' and executor aliases are not opt-ins)",
    )


# Aliases in a job's eligible_kinds that are NEVER an opt-in for a doctor
# agent. The wildcard "*" is the most important (any-worker match); the
# executor aliases are defensive: even if a future job author wrote
# eligible_kinds=["zeroclaw", "doctor"] to mean "either the zeroclaw worker
# or the doctor", the doctor must look at the job kind to decide scope,
# not at the alias. With these stripped, the only path to opt in is a
# literal "doctor" entry alongside a job kind that the doctor owns.
DOCTOR_OPT_IN_EXCLUDE_ALIASES = frozenset(
    {
        "*",
        "zeroclaw",
        "codex",
        "codex-cli",
        "opencode",
        "opencode-cli",
        "claude",
        "claude-code",
        "claude-cli",
        "openclaw",
        "ic-engine",
        "hermes",
        "mnemos",
        "human",
        "system",
        "dream-walker",
        "freebuff",
        "unknown",
    }
)


# ── Codex opt-in gate (2026-11-06) ─────────────────────────────────────────
# Live incident: the Codex worker on CERBERUS claimed review:build:zeroclaw
# jobs e6c2115f-f258 (preferred_models ['tydeus-reviewer']) and abb4ce2c-b58f
# (['muse-spark-1.3']). Their eligible_kinds was unset, which the kind gate
# reads as "any kind", so Codex (GPT-6) ran reviews pinned to other models and
# recorded 'blocked' verdicts with no named reviewer. Operator policy: Codex
# runs only on explicit request and never takes work pinned to another model.
# A Codex agent is therefore eligible ONLY when the job asks for Codex: a
# literal 'codex'/'codex-cli' in eligible_kinds ('*' and an empty list are not
# requests), or a Codex model as the FIRST preferred_models entry.
CODEX_KINDS = frozenset({"codex", "codex-cli"})
CODEX_CAPABILITY = "codex"
#: Explicit Codex request IDs include the current ladder, authorization-only
#: models, and legacy IDs for in-flight jobs. The worker checks authorization.
CODEX_MODEL_IDS = frozenset({"gpt-6-luna", "gpt-6.1-terra", "gpt-6.2-sol", "gpt-6.2-astra", "gpt-6-sol", "gpt-6-astra"})


def agent_is_codex(agent: dict[str, Any]) -> bool:
    """True for a Codex worker: kind or runtime is codex, or it advertises the ``codex`` capability."""
    if _norm_str(agent.get("kind")) in CODEX_KINDS or _norm_str(agent.get("runtime")) in CODEX_KINDS:
        return True
    return CODEX_CAPABILITY in _norm_str_set(agent.get("capabilities"))


def _model_id(value: Any) -> str:
    name = _norm_str(value).strip()
    if name.startswith("openai/"):
        name = name.split("/", 1)[1]
    return name


def _agent_model_ids(agent: dict[str, Any]) -> set[str]:
    models = agent.get("models")
    if isinstance(models, str):
        models = [models]
    ids = {_model_id(m) for m in (models if isinstance(models, (list, tuple, set)) else [])}
    ids.add(_model_id(agent.get("model")))
    ids.discard("")
    return ids


def codex_job_requested(job: dict[str, Any], agent: dict[str, Any]) -> tuple[bool, str]:
    """Whether ``job`` explicitly asks for Codex (see the gate comment above)."""
    kinds = _norm_str_set(job.get("eligible_kinds"))
    if kinds & CODEX_KINDS:
        return True, "eligible"
    prefs = job.get("preferred_models") or []
    if isinstance(prefs, str):
        prefs = [prefs]
    first = _model_id(prefs[0]) if isinstance(prefs, (list, tuple)) and prefs else ""
    if first and (first in CODEX_MODEL_IDS or first in _agent_model_ids(agent)):
        return True, "eligible"
    return (
        False,
        f"codex agent may only claim a job that asks for codex (eligible_kinds lists 'codex', or "
        f"the first preferred_models entry is a codex model); eligible_kinds={sorted(kinds)!r} "
        f"preferred_models first={first or None!r}",
    )


def job_agent_eligible(job: dict[str, Any], agent: dict[str, Any]) -> tuple[bool, str]:
    """Decide whether `agent` may claim `job`.

    For non-doctor agents, the matching path is the legacy "filter on
    eligible_kinds + kind_affinity + capabilities + cost tier" flow.

    For doctor agents, the doctor scope (triage:* / doctor:* minus
    doctor:codex-fix:*, or jobs that explicitly opt in with 'doctor' in
    eligible_kinds) is the AUTHORITY. _doctor_scope_allowed runs the
    same logic against the job's kind and eligible_kinds, and rejects
    the doctor when '*' or any executor alias is the only opt-in. Once a
    job has cleared doctor scope, the rest of the function falls through
    normally so a triage job's required_capabilities, eligible_hosts, and
    cost_tier are still honoured.
    """
    agent_host = _norm_str(agent.get("host"))
    agent_caps = _norm_str_set(agent.get("capabilities"))
    eligible_aliases = _norm_str_set(agent.get("eligible_aliases"))
    j_kind = _norm_str(job.get("kind"))
    kinds = _norm_str_set(job.get("eligible_kinds"))

    # Historical generated children predate hard transport labels. Keep them away from older
    # workers whose standalone review CLI could substitute a metered provider.
    from hive import review_policy

    caps = _norm_str_set(job.get("required_capabilities"))
    automatic_review = review_policy.legacy_automatic_review(job)
    require_unmetered = review_policy.require_unmetered_review()
    if (
        automatic_review and require_unmetered
        and not any(c.startswith("hard:review-seat:") for c in caps)
        and not review_policy.paid_review.HARD_CAPS.intersection(caps)
        and review_policy.UNMETERED_REVIEW_CAP not in agent_caps
    ):
        return False, "automatic review requires an unmetered-review worker"

    # ── Doctor scope branch (2026-10-17 source fix) ─────────────────────────
    # The doctor is a triage brain, not an executor. We check its scope
    # before the kind_affinity / executor-alias gates below: a doctor
    # agent whose kind/runtime is 'doctor' must never pass the function
    # because it happens to alias-match ['zeroclaw'] or ['*'].
    if agent_is_doctor(agent):
        doctor_ok, doctor_reason = _doctor_scope_allowed(job, kinds)
        if not doctor_ok:
            # Clear, auditable reason -- the bus endpoint surfaces this
            # to the worker so the doctor can log + skip instead of
            # claim/release-churning.
            return False, doctor_reason
        # In scope for the doctor: continue with capability / host / cost
        # tier checks below; skip the executor-eligible_kinds match
        # (which would reject {'doctor'} on a triage:* job that does not
        # list zeroclaw/codex/etc in eligible_kinds).
    else:
        # Non-doctor path: legacy executor matching. '*' short-circuits
        # the eligible_kinds gate; otherwise the agent's alias set must
        # intersect the job's eligible_kinds.
        if kinds and "*" not in kinds and not kinds.intersection(eligible_aliases):
            return (
                False,
                f"agent kind aliases={sorted(eligible_aliases)!r} not in eligible_kinds={sorted(kinds)}",
            )
        # Codex opt-in gate (2026-11-06): runs after the kind match so a
        # job that already excludes codex keeps its existing reason.
        if agent_is_codex(agent):
            codex_ok, codex_reason = codex_job_requested(job, agent)
            if not codex_ok:
                return False, codex_reason

    if agent_host in NARROW_HOSTS and not j_kind.startswith(NARROW_ALLOWLIST):
        return False, f"narrow host {agent_host} not allowed for kind {j_kind}"

    kind_affinity = kind_affinity_for_kind(j_kind)
    affinity_aliases = eligible_aliases
    if kind_affinity == ["freebuff"]:
        affinity_aliases = eligible_aliases | (agent_caps & {"freebuff"})
    if kind_affinity and not _norm_str_set(kind_affinity).intersection(affinity_aliases):
        return (
            False,
            f"agent kind aliases={sorted(eligible_aliases)!r} do not satisfy kind affinity={kind_affinity!r}",
        )

    hosts = _norm_str_set(job.get("eligible_hosts"))
    hosts = {h for h in hosts if h not in _HOLD_HOSTS}
    if hosts and "*" not in hosts and agent_host not in hosts:
        return False, f"agent host={agent_host!r} not in eligible_hosts={sorted(hosts)}"

    labels = [_norm_str(c) for c in (job.get("required_capabilities") or []) if _norm_str(c)]
    if automatic_review and not require_unmetered:
        # A rollback also releases automatic children queued while the flag was on.
        labels = [c for c in labels if c != "hard:" + review_policy.UNMETERED_REVIEW_CAP]
    if heavy_repo_required_for_kind(j_kind) and "heavy-repo" not in labels:
        labels.append("heavy-repo")
    _wcap = workspace_capability_for_kind(j_kind)  # kind->capability (compile jobs -> linux-compile)
    if _wcap and _wcap not in labels:
        labels.append(_wcap)

    # POOL WORKERS (2026-11-05, operator item 11). Until pool onboarding lands
    # they run the OLD driver worker, which has no `hive_worker.py` and no zoder:
    # job 01a1aa7a-7351 was claimed by pool-pegasus and died
    # `exit 127 zeroclaw binary not found`. A pool host is therefore eligible
    # ONLY for work that asks for `hard:pool:light` -- the capability the
    # `build:light` kind routes to (`KIND_WORKSPACE_CAPABILITY`) -- and never for
    # an authoring job it cannot start.
    is_verify = elastic_slots.is_verify_kind(j_kind)
    if VERIFY_ONLY_CAPABILITY in agent_caps and not is_verify:
        return False, f"agent advertises {VERIFY_ONLY_CAPABILITY}: it takes verify jobs only"
    # ELASTIC SLOTS (2026-11-24, docs/design/ELASTIC-SLOTS.md): a worker
    # advertising spare verify headroom may take verify without holding a
    # model slot. Flag OFF (default) keeps the dedicated-only rule.
    if (
        is_verify
        and VERIFY_ONLY_CAPABILITY not in agent_caps
        and verify_dedicated()
        and not (elastic_slots.elastic_enabled() and elastic_slots.agent_may_verify(agent))
    ):
        return False, f"verify jobs run on {VERIFY_ONLY_CAPABILITY} workers ({VERIFY_DEDICATED_ENV}=1)"
    if pool_light_only(agent_host, agent_caps) and POOL_LIGHT_CAPABILITY not in labels:
        return (
            False,
            f"pool host {agent_host!r} may only take a job requiring {POOL_LIGHT_CAPABILITY}",
        )
    if labels:
        cap_match = queue_logic.match(labels, agent_caps)
        if not cap_match.eligible:
            return (
                False,
                f"agent does not satisfy required_capabilities: {cap_match.reason}",
            )

    # Provider-as-capability gate (flag-gated; Phase 2). Executor jobs need a
    # live LLM; a host advertising no llm-* provider is excluded here -- this
    # is what replaces the manual HIVE_HOST_DENYLIST for dead-provider hosts.
    if LLM_CAP_GATE:
        _needs_llm = j_kind.startswith("build:") or workspace_capability_for_kind(j_kind) is not None
        if _needs_llm and not any(c.startswith("llm-") for c in agent_caps):
            return (
                False,
                f"agent has no live llm-* provider capability (kind {j_kind} needs an LLM)",
            )

    job_max_tier = (job.get("max_cost_tier") or "B").upper()
    agent_tier = (agent.get("cost_tier") or "C").upper()
    # Legacy seat registrations without a provider were assigned tier C.
    if (j_kind == "freebuff" or j_kind.startswith("freebuff:")) and (
        "freebuff" in eligible_aliases or "freebuff" in agent_caps
    ) and _norm_str(agent.get("provider")) in ("", "unknown", "freebuff"):
        agent_tier = "A"
    if job_max_tier not in COST_TIERS:
        return False, f"job max_cost_tier is invalid: {job_max_tier!r}"
    if agent_tier not in COST_TIERS:
        agent_tier = "C"
    if COST_TIERS.index(agent_tier) > COST_TIERS.index(job_max_tier):
        return (
            False,
            f"agent cost_tier={agent_tier!r} exceeds job max_cost_tier={job_max_tier!r}",
        )

    if agent.get("subscription_throttled") and job_max_tier != "A":
        return (
            False,
            f"subscription agent throttled (>= {THROTTLE_HEADROOM * 100:.0f}% MTD); cannot claim tier-{job_max_tier} jobs",  # noqa: UP031
        )

    return True, "eligible"


def host_pin_warnings(kind: str, eligible_hosts: object, pin_reason: object = None) -> list[str]:
    """Submitter-facing warning for an ``eligible_hosts`` pin (2026-10-28).

    Hosts are interchangeable for ordinary authoring, review and fix jobs, so a
    pin is the exception. Measured on 141 jobs: unpinned zeroclaw claims spread
    across 7 hosts, while hand-picked pin lists put 71 of 141 claims on three
    hosts and left hydra, proteus and typhon-worker nearly idle. A pin also
    strands the job when it fails: the bus never re-offers a job to the host
    that failed it, so a one-host pin that fails once stays queued forever.

    Warn-only. A ``pin_reason`` or a hardware-bound kind (the narrow-host
    allowlist) silences it, so deliberate pins stay quiet.
    """
    hosts = sorted(h for h in _norm_str_set(eligible_hosts) if h != "*")
    if not hosts or (isinstance(pin_reason, str) and pin_reason.strip()):
        return []
    if _norm_str(kind).startswith(NARROW_ALLOWLIST) or set(hosts) <= NARROW_HOSTS:
        return []
    out = [
        f"eligible_hosts={hosts} pins this job to specific hosts with no pin_reason; hosts are "
        "interchangeable for ordinary work, so leave eligible_hosts unset unless the job needs "
        "that hardware, and say why in pin_reason"
    ]
    if len(hosts) == 1:
        out.append(
            f"a single-host pin ({hosts[0]}) strands the job if that host fails it: the bus does "
            "not re-offer a failed job to the host that failed it"
        )
    return out
