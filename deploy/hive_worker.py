#!/usr/bin/env python3
"""
GRAEAE Hive Mind -- thin claim/execute worker.

Replaces the legacy zc-gateway/zc-worker@ (zeroclaw-stack container) +
zc_oneshot.py/zc_native_build.py build-harness path. Per GRAEAE architecture
consult 2026-09-14 (7-muse consensus, winner MiniMax-M3 0.95): the hive's
job-claim path should be a THIN wrapper that shells out to `zoder`/`codex`
and lets THEM own model selection via their own per-host config -- not a
second independent routing layer (KNEMON, or an in-process build harness).

This script claims exactly ONE kind of job (--kind zeroclaw|codex), resolves
the job's repo to a fresh per-job clone (never a shared mutable workspace --
that was zc_oneshot's bug, fixed here the same way zc_native_build.py fixed
it), runs the driving tool inside it, and reports the result. Normal zeroclaw
jobs use the host's ~/.zoder/config.toml escalation ladder. Strict rescue
jobs pin an exact local/EIH route allowlist; codex jobs get
`codex exec -m <model>` with <model> resolved PER JOB from the job's
preferred_models (the allowed gpt-6 ladder rungs), falling back to the
host's CODEX_MODEL only when the job names no gpt-* model.

Env:
  HIVE_URL            required: bus base URL. No default; unset refuses to poll
                      (see docs/ENVIRONMENT.md)
  AGENT_HOST          default hostname -s
  HIVE_WORKER_SLOT    stable per-host worker slot (default 1)
  WORKER_KIND         "zeroclaw" or "codex" (required)
  POLL_INTERVAL       seconds between /v1/jobs/next polls (default 5)
  HEARTBEAT_INTERVAL  seconds (default 20)
  JOB_TIMEOUT         seconds, minimum agent budget (default 7200); outer adds loop allowance and grace
  WORKSPACE_ROOT       default ~/hive-workspaces
  HIVE_WORKER_REFERENCE_DIR
                      optional per-host read-only reference-clone cache dir.
                      When set and a healthy git cache lives under
                      ``<dir>/<repo basename>`` (bare, or with a ``.git``
                      suffix), the job clone uses
                      ``--reference-if-able`` (without ``--dissociate``)
                      against that cache: object storage is shared with the
                      host cache, so the per-job workspace ``.git`` stays
                      small and jobs only fetch the head/base refs they
                      need. The cache is never written by jobs and is
                      never modified in place. When unset, or when the
                      cache is missing/corrupt, the worker falls back to
                      the normal clone (current behaviour).
  KEEP_WORKSPACE      if "1", never clean the per-job clone up (debug)
  HIVE_WORKER_CLEAN   "1" (default) cleans finished workspaces: ignored build
                      output at once, the clone after a grace, and ONLY when it
                      is clean and every commit is on ARGONAS ("0" disables)
  HIVE_WORKER_CLEAN_GRACE_MIN         grace before a done/needs-review
                      workspace is removed (default 120)
  HIVE_WORKER_CLEAN_FAILED_GRACE_MIN  same for failed/cancelled (default 1440)
  HIVE_WORKER_CLEAN_STUB_HOURS        how long the .hive-clean/<id>.json stub
                      outlives the workspace (default 24)
  HIVE_WORKER_CLEAN_HEAVY_MB          ignored dirs above this go at once even
                      when not a known build/cache name (default 100)
  HIVE_WORKER_DISK_MAX_PCT  claim nothing above this Use% (default 92)
  HIVE_WORKER_MIN_FREE_GB   ... or below this many GB free (default 15)
  HIVE_WORKER_REPO_SIZE_GB  clone size assumed for an unmeasured repo (default 2)
  HIVE_WORKER_REAPER        scratch reaper run on a disk-gate trip
                      (default ncz-scratch-reaper, else ~/.local/bin/...)
  HIVE_WORKER_DISK_REAP_SEC at most one reaper run per host per this (3600)
  CODEX_MODEL         default gpt-6-luna: the model a codex job runs when it
                      names no gpt-* model (see the per-job resolver below)
  CODEX_SANDBOX       codex sandbox mode, default workspace-write.
                        danger-full-access is REFUSED unless
                        HIVE_ALLOW_UNSANDBOXED_CODEX=1 is set on the host.
  HIVE_ALLOW_UNSANDBOXED_CODEX  opt-in that permits the unsandboxed mode
  HIVE_GIT_AUTHOR_NAME   repo-local identity, default Jason Perlow
  HIVE_GIT_AUTHOR_EMAIL  repo-local identity, default jperlow@gmail.com

CODEX_MODEL note (2026-09-15): the escalation ladder's documented default
rung is gpt-5.3-codex-spark, but this account's live codex model catalog
(queried via chatgpt-api.com/backend-api/codex/models earlier this session)
does NOT serve a spark variant -- confirmed on codex-cli 0.144.1 AND after
upgrading to 0.153.3, same 400 both times: "The 'gpt-5.3-codex-spark' model
is not supported when using Codex with a ChatGPT account." Every codex-kind
hive job was failing on this, fleet-wide, regardless of host or codex
version. gpt-5.6-luna is the cheapest VALIDATED model actually served to
this account (~/.claude/rules/00-AGENT-DIRECTIVES.md escalation ladder) --
used as the default here until spark (or an equivalent low-cost rung)
actually appears in the live catalog.

2026-10-26: the gpt-5.6 family is deprecated; the default is now gpt-6-luna,
the cheapest gpt-6 rung. Until 2026-11-01 a codex job whose preferred_models
named a different gpt-* model failed with codex_model_mismatch instead of
silently running on this host's model.

2026-11-01 (operator): "Codex should be able to run 6.1 Luna, Terra, sol as
dispatched." ONE codex worker now runs whichever gpt-* model the JOB names
(the per-job resolver, see resolve_codex_model + docs/codex-per-job-model-
20261101.md): the job's first gpt-* preferred_models entry is launched when
it is one of CODEX_ALLOWED_MODELS. Both gpt-6.2-astra and legacy gpt-6-astra
require codex_model_authorization naming the requested model. Any other
gpt-* name fails loudly with unknown_codex_model (never a silent
substitution); a job naming NO gpt-* model still uses CODEX_MODEL.

2026-11-18: the automatic ladder is gpt-6-luna, gpt-6.1-terra, then
gpt-6.2-sol. Both Astra versions require explicit authorization and are
excluded from worker defaults and reviewer pins.

Provenance + escalation policy (2026-10-16): the worker now records the model
that ACTUALLY ran, never a guess. AGENT_MODELS maps a zoder agent alias to the
exact (model, provider, cost_tier) that alias is configured to dispatch to;
escalation_model reports what a ladder rung will really launch; and the
completion result carries ``models: {author, reviewers}`` parsed from the
zoder loop's JSON stdout. The policy itself follows
~/.claude/rules/orchestration-routing-20261014.md and the FleetOps source of
truth, gitops/fleet/zoder-config/config.toml: MiniMax-M3.1-Flash (then funded
DeepSeek) before MiniMax-M3; the TYDEUS/CERBERUS locals (coder/qwen38,
reviewer/cerberus-reviewer) for suitable fixes and cross-family reviews; EIH
nvidia/nemotron-3-ultra-550b-a55b health-checked as a backup reviewer only;
never Claude/Anthropic-backed, never a paid frontier reseller, never the
retired :4100 gateway.
"""

from __future__ import annotations

import calendar
import concurrent.futures
import contextlib
import errno
import fcntl
import glob
import hashlib
import importlib.util
import json
import os
import re
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections.abc import Sequence
from pathlib import Path

# The zoder engine's spend cap (2026-10-25). The exact-string matcher lives in
# its own stdlib-only module because the doctor classifies the same text and
# must not import this file (it runs where hive_worker may not be deployed,
# and the runtime import failed silently -- losing the fallback classification).
import hive_budget

# Runtime model provenance resolution (2026-10-17). The worker used to keep a
# hardcoded AGENT_MODELS table that labeled coder=nemotron35 / reviewer=qwen38;
# after the fleet rollout the bus recorded a claimed_model the fleet never
# dispatched. ``provenance`` owns the live-config resolution:
#   [agents.X].model_provider -> [providers.models.<provider>].model / uri
# with the static table as a fallback, a process-level cache, and a
# provenance_source of 'live_config' / 'static_fallback'. ``hive_worker`` is
# a thin wrapper that delegates to it.
import provenance

try:  # sibling module in deploy/; loaded by path when the directory is not on sys.path
    import route_reload
except ImportError:  # pragma: no cover -- exercised by tests that load this file by path
    import importlib.util as _importlib_util  # also imported at module top; explicit here so the fallback stands alone

    _rr_spec = _importlib_util.spec_from_file_location(
        "route_reload", os.path.join(os.path.dirname(os.path.abspath(__file__)), "route_reload.py")
    )
    route_reload = _importlib_util.module_from_spec(_rr_spec)
    sys.modules["route_reload"] = route_reload
    _rr_spec.loader.exec_module(route_reload)
from hive.core.job_bounds import BOUNDS_PROTOCOL, PROGRESS_WINDOW, wall_seconds
from hive.codex_delivery import fleet_git_env

# Worker-owned delivery for the codex driver (fault 2026-10-17): codex's
# workspace-write sandbox keeps .git read-only by design, so the WORKER
# commits, reviews and pushes the driver's edits from outside the sandbox.
# ``fleet_git_env`` is the one ARGONAS credential helper shared by the clone,
# the zeroclaw push and the codex push.
from hive import (
    codex_delivery,
    llm_roles,
    push_policy,
    review_evidence,
    review_queue,
    review_record,
)
from hive.bus.domain import elastic_slots
from hive.core import alibaba_plan, fleet_inventory
from hive.core.provider_slots import claim_provider
from hive.placement_backoff import ALL_RUNGS_FULL, CAPACITY_RESULTS, CAP_SECONDS, PlacementBackoff, host_release


def _find_driver(name: str) -> str:
    """Resolve a driver binary's absolute path at import time. A bare PATH
    lookup is not enough: systemd services and non-interactive SSH sessions
    don't source the interactive shell's PATH, so `zoder`/`codex` installed
    under ~/.local/bin (the common fleet install location) silently
    FileNotFoundError otherwise -- caught deploying to PROTEUS, 2026-09-14,
    where `which zoder` in a plain ssh command found nothing despite the
    binary being present and working interactively."""
    found = shutil.which(name)
    if found:
        return found
    for candidate in (
        os.path.expanduser(f"~/.local/bin/{name}"),
        f"/usr/local/bin/{name}",
        f"/opt/homebrew/bin/{name}",
        os.path.expanduser(f"~/.npm-global/bin/{name}"),
    ):
        if os.path.isfile(candidate) and os.access(candidate, os.X_OK):
            return candidate
    return name  # let it fail loudly with FileNotFoundError at exec time


def _driver_supports_verified_delivery(driver: str) -> bool:
    """Require the CLI contract used by the delivery/completion gate.

    A binary that can start but lacks these flags would either fail every
    queued job or bypass the check, so it must not register as a verified
    delivery worker during a rolling fleet update.
    """
    if WORKER_KIND == "zeroclaw":
        command = [driver, "loop", "--help"]
        required = ("--require-approval", "--approve", "--check")
    else:
        command = [driver, "exec", "--help"]
        required = ("--sandbox", "--cd")
    try:
        result = _job_subprocess_run(
            command,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=10,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return False
    output = result.stdout or ""
    if result.returncode != 0 or not all(flag in output for flag in required):
        return False
    if WORKER_KIND == "zeroclaw":
        return True
    # The sandbox must also be able to reach the network: every job delivers
    # by pushing to its origin. The worker passes
    # `-c sandbox_workspace_write.network_access=true`, so what the driver
    # must support is the `-c/--config` override. Config KEYS never appear in
    # `codex exec --help` (codex-cli 0.163), so probing for the key string
    # refused every codex worker fleet-wide (2026-10-17 crash loop).
    return "--config" in output


def _coder_base_url_ok(url: str) -> bool:
    """Whether the manifest's coder base is acceptable.

    The base address is configuration: the check this replaces compared against a
    literal fleet address, which meant every clone of the repo carried one and a
    re-addressed host failed the gate for being correct. ``HIVE_TYDEUS_BASE_URL``
    pins the exact base when the operator sets it; unset, a well-formed http(s)
    base is accepted and the weaker check is reported once.
    """
    base = str(url or "").strip()
    if not base.startswith(("http://", "https://")):
        return False
    expected = os.environ.get("HIVE_TYDEUS_BASE_URL", "").strip().rstrip("/")
    if not expected:
        fleet_inventory.warn_once(
            "worker.coder_base",
            "HIVE_TYDEUS_BASE_URL is not set: the strict-route coder base is checked "
            "for shape only, not identity (set it to pin the route)",
        )
        return True
    return base.rstrip("/") == expected


def load_strict_routes():
    """Consume the pinned FleetOps validator; never guess an unready role."""

    def require(cond, msg="strict role readiness unavailable"):
        if not cond:
            raise ValueError(msg)

    try:
        manifest = Path(os.environ.get("HIVE_STRICT_ROLE_CONFIG", "~/.zoder/role-readiness.json")).expanduser()
        vpath = Path(os.environ.get("HIVE_STRICT_ROLE_VALIDATOR", "~/.zoder/role_readiness.py")).expanduser()
        require(vpath.is_file(), "validator missing")
        with vpath.open("rb") as stream:
            raw = stream.read(65537)
        require(len(raw) <= 65536, "validator size")
        sha = os.environ.get("HIVE_STRICT_ROLE_VALIDATOR_SHA256", "")
        require(
            re.fullmatch(r"[0-9a-f]{64}", sha) and hashlib.sha256(raw).hexdigest() == sha,
            "sha mismatch",
        )
        proc = _job_subprocess_run(
            [sys.executable, "-", "--manifest", str(manifest), "--json"],
            input=raw,
            capture_output=True,
            timeout=10,
            check=False,
        )
        require(proc.returncode == 0, "nonzero exit")
        out = proc.stdout
        require(len(out) <= 16384, "stdout too large")
        data = json.loads(out)
        require(isinstance(data, dict), "bad json")
        require(
            set(data.keys()) == {"schema_version", "coder", "reviewer", "secondary", "eih_reviewers"},
            "keys mismatch",
        )
        require(
            type(data["schema_version"]) is int and data["schema_version"] == 1,
            "schema version",
        )
        coder = data["coder"]
        require(isinstance(coder, dict), "coder dict")
        require(coder.get("provider_id") == "tydeus-coder", "coder provider")
        require(coder.get("model_id") == "qwen38", "coder model")
        # WHICH base the coder is served on is operator config, never source
        # (operator rule 2026-10-29): with HIVE_TYDEUS_BASE_URL set the exact base
        # is pinned, and unset checks only that a real http(s) base was declared.
        require(_coder_base_url_ok(coder.get("base_url", "")), "coder base")
        reviewer = data["reviewer"]
        require(isinstance(reviewer, dict), "reviewer dict")
        require(reviewer.get("provider_id") == "cerberus-reviewer", "reviewer provider")
        model = reviewer.get("model_id", "")
        require(re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._/-]*", model), "reviewer model")
        secondary = data["secondary"]
        eih = data["eih_reviewers"]
        require(isinstance(eih, list) and 1 <= len(eih) <= 16, "eih count")
        seen = set()
        for r in eih:
            require(isinstance(r, dict), "eih dict")
            require(r.get("provider_id") == "nvidia-eih", "eih provider")
            require(r.get("base_url") == "https://integrate.api.nvidia.com/v1", "eih base")
            m = r.get("model_id", "")
            require(re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._/-]*", m), "eih model")
            key = (r["provider_id"], m)
            require(key not in seen, "eih dup")
            seen.add(key)
        require(secondary in eih, "secondary not in pool")
        author = "qwen38"
        rev_model = model
        author_pair = f"tydeus-coder={author}"
        gemma_pair = f"cerberus-reviewer={rev_model}"
        eih_pairs = [f"nvidia-eih={r['model_id']}" for r in eih]
        allowed = ",".join([author_pair, gemma_pair] + eih_pairs)
        rev_allowed = ",".join([gemma_pair] + eih_pairs)
        rev_pool = ",".join(eih_pairs)
        return {
            "author": author,
            "reviewer": rev_model,
            "allowed_routes": allowed,
            "reviewer_allowed_routes": rev_allowed,
            "reviewer_pool_routes": rev_pool,
        }
    except (OSError, ValueError, TypeError, KeyError, subprocess.SubprocessError):
        raise ValueError("strict role readiness unavailable") from None


def _driver_supports_strict_routes(driver: str) -> bool:
    try:
        result = _job_subprocess_run(
            [driver, "loop", "--help"],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=10,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return False
    out = result.stdout or ""
    flags = set(re.findall(r"--[a-z][a-z0-9-]*", out))
    return result.returncode == 0 and all(
        f in flags
        for f in [
            "--allowed-routes",
            "--reviewer-allowed-routes",
            "--reviewer-pool-routes",
        ]
    )


# ---------------------------------------------------------------------------
# Model provenance + escalation policy.
#
# The runtime resolution (tomllib -> live config -> static fallback, with a
# process-level cache and a provenance_source of 'live_config' /
# 'static_fallback') lives in ``provenance.py`` so the worker stays a thin
# caller. ``AGENT_MODELS`` here is the STATIC FALLBACK table -- the exact
# route each zoder agent alias dispatches to per the FleetOps source of truth
# (gitops/fleet/zoder-config/config.toml), used when the host's live
# ``~/.zoder/config.toml`` cannot be read or does not define the agent:
#   [agents.coder]        -> custom.coder        -> qwen38
#   [agents.reviewer]     -> custom.reviewer     -> cerberus-reviewer
#   [agents.minimax]      -> custom.minimax      -> api.minimax.io MiniMax-M3
#   [agents.minimax_flash]-> custom.minimax_flash-> api.minimax.io MiniMax-M3.1-Flash
# The 2026-10-17 rollout moved coder from nemotron35 to qwen38 and moved the
# reviewer off qwen38; the older labels were the bug.
# When the live config is readable, ``provenance.agents()`` overlays it on
# this table, so a host whose provider points somewhere else reports that
# host's real model rather than this fallback.
AGENT_MODELS: dict[str, dict] = {k: dict(v) for k, v in provenance.STATIC_AGENT_MODELS.items()}

# Families this fleet may NEVER author or review with, regardless of a host
# override or a stale env file: the routing rule forbids Anthropic-backed
# models and paid frontier resellers, and the :4100 gateway is retired.
_FORBIDDEN_MODEL_RE = re.compile(
    r"(^|[/_.-])(claude|anthropic|opus|sonnet|haiku)([/_.-]|$)|"
    r"(^|[/_.-])(azure|aws|gcp|oci)/",
    re.IGNORECASE,
)


# ---------------------------------------------------------------------------
# Live provenance resolution (2026-10-17) -- see ``provenance.py``.
#
# Resolution rules (now owned by ``provenance.ProvenanceResolver``):
#   [agents.X].model_provider  (e.g. 'custom.coder')
#     -> [providers.models.custom.coder].model  (and .uri for the tier)
# The provider label recorded is the provider key itself. Cost tier comes
# from KNOWN_COST_TIERS when the model is already classified, else 'A' for a
# LAN/loopback uri and 'B' for anything remote. Cached per process; falls
# back to AGENT_MODELS with provenance_source='static_fallback' when the
# config is unreadable. ``hive_worker`` is a thin caller.
# ---------------------------------------------------------------------------

# Re-export the resolution primitives for tests / external callers that
# already reference them on this module.
KNOWN_COST_TIERS = provenance.KNOWN_COST_TIERS
ZODER_CONFIG_PATH = os.environ.get("HIVE_ZODER_CONFIG", os.path.expanduser("~/.zoder/config.toml"))
try:  # Python 3.11+
    import tomllib as tomllib  # type: ignore
except ModuleNotFoundError:  # pragma: no cover - fleet runs 3.11+
    tomllib = None  # type: ignore


def _cost_tier_for(model: str, uri: str | None) -> str:
    """'A' for LAN/loopback endpoints, 'B' for remote; known models win."""
    return provenance._cost_tier_for(model, uri)


def _provider_table(config: dict, provider: str) -> dict | None:
    """Look up a `providers.models.<provider>` entry ('custom.coder')."""
    return provenance._provider_table(config, provider)


def _resolve_from_config(config: dict) -> dict[str, dict]:
    """Agent alias -> routed record, per this host's live config.toml."""
    return provenance.resolve_agents_from_config(config)


def agent_models() -> tuple[dict[str, dict], str]:
    """(alias -> record, provenance_source) resolved per process.

    provenance_source is 'live_config' when the host's ~/.zoder/config.toml
    was read, else 'static_fallback' when it was missing/unreadable and the
    corrected static table is in use. Reads the live config lazily once per
    process and caches the result.

    Honours ``ZODER_CONFIG_PATH`` (this module's override slot, monkeypatched
    by tests) when it differs from the env / home default.
    """
    default_path = os.environ.get("HIVE_ZODER_CONFIG", os.path.expanduser("~/.zoder/config.toml"))
    override_path = ZODER_CONFIG_PATH if default_path != ZODER_CONFIG_PATH else None
    resolver = provenance.default_resolver()
    if override_path is not None and resolver._config_path != override_path:
        # Tests (and ops scripts) want a different config; build a one-off
        # resolver that reads from that path. The static fallback stays the
        # same; only the live overlay changes.
        resolver = provenance.ProvenanceResolver(config_path=override_path)
        return resolver.resolve()
    table = resolver.models()
    return table, resolver.source()


def reset_agent_models_cache() -> None:
    """Drop the cached routing table (tests / after a config redeploy)."""
    provenance.reset_default_resolver()
    resolver = provenance.default_resolver()
    resolver.reset()


def forbidden_model(reference: str) -> bool:
    """True when a model/alias names a family the routing policy forbids."""
    ref = (reference or "").strip()
    if not ref:
        return False
    if ":4100" in ref:
        return True
    return bool(_FORBIDDEN_MODEL_RE.search(ref))


def agent_model(agent: str) -> dict | None:
    """The routed model record for a zoder agent alias, or None if unknown.

    Never invent a model: an alias absent from AGENT_MODELS returns None and
    the caller reports no claimed model rather than a guessed one.
    """
    if not agent or forbidden_model(agent):
        return None
    entry = agent_models()[0].get(agent)
    return dict(entry) if entry else None


def provenance_source() -> str:
    """'live_config' or 'static_fallback' for the current routing table."""
    return agent_models()[1]


def escalation_model(agent: str) -> dict | None:
    """What the ladder rung `agent` actually launches.

    The `flash` rung is deliberately absent: it balances MiniMax-M3.1-Flash
    against the funded DeepSeek account per job, so the exact model is not
    known until the job picks a side. Report it honestly as unknown.
    """
    if agent == "deepseek":
        return None
    return agent_model(agent)


def provenance_patch(agent: str) -> dict:
    """Bus PATCH fields (claimed_*) for the model this attempt launched.

    Only fields with a known value are returned: an unknown route records
    nothing rather than a placeholder claim.
    """
    record = launch_record(agent)
    if not record:
        return {}
    return {
        "claimed_model": record["model"],
        "claimed_provider": record["provider"],
        "claimed_cost_tier": record["cost_tier"],
        "provenance_source": provenance_source(),
    }


def _bare_model(model: str) -> str:
    """Drop a `provider:` / `provider=` / `host:` prefix from a model string."""
    text = (model or "").strip()
    m = re.search(r"(?:^|[:\s])([A-Za-z0-9][A-Za-z0-9._/-]*)$", text)
    return m.group(1) if m else text


# A loop JSON object is printed as a single line by `zoder --json loop`. Bound
# what we are willing to consider so a pathological run cannot make parsing
# quadratic or hold megabytes of output.
_MAX_JSON_LINE = 4 * 1024 * 1024
_MODEL_FIELDS = ("model", "model_id", "modelId", "agent_model")
_REVIEWER_CONTAINERS = ("reviewers", "reviewer_results", "review_results", "reviews")


def _first_model(payload: dict) -> str | None:
    """First non-empty model string in a record, preferring exact fields."""
    for key in _MODEL_FIELDS:
        value = payload.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
    return None


def _canonical_model(reference: str | None) -> str | None:
    """Normalize a model reference: an alias becomes its routed model, any
    other string is the exact model the loop reported. Forbidden families and
    empty values are dropped -- provenance never records a forbidden model."""
    if not reference:
        return None
    if forbidden_model(reference):
        return None
    record = agent_model(reference)
    if record:
        return record["model"]
    bare = _bare_model(reference)
    return bare or None


def parse_loop_reviewers(stdout: str) -> list[str]:
    """Reviewer entries the loop's own JSON named, canonicalized in order.

    This is the loop's CLAIM about its review phase, kept separate from
    :func:`parse_loop_models` (which also derives an author for the
    completion record) because the ledger -- not this list -- is the ground
    truth for which reviewer model actually ran.
    """
    if not stdout:
        return []
    record = None
    for line in stdout.splitlines():
        line = line.strip()
        if not line.startswith("{") or len(line) > _MAX_JSON_LINE:
            continue
        try:
            candidate = json.loads(line)
        except (ValueError, RecursionError):
            continue
        if isinstance(candidate, dict) and any(key in candidate for key in _REVIEWER_CONTAINERS):
            record = candidate
    if record is None:
        return []
    reviewer_entries = None
    for key in _REVIEWER_CONTAINERS:
        if key in record:
            reviewer_entries = record.get(key)
            break
    if isinstance(reviewer_entries, (dict, str)):
        reviewer_entries = [reviewer_entries]
    if not isinstance(reviewer_entries, list):
        return []
    out: list[str] = []
    for entry in reviewer_entries:
        model = None
        if isinstance(entry, str):
            model = entry
        elif isinstance(entry, dict):
            model = _first_model(entry)
            if model is None:
                for nested in entry.values():
                    if isinstance(nested, dict) and _first_model(nested):
                        model = _first_model(nested)
                        break
        model = _canonical_model(model)
        if model and model not in out:
            out.append(model)
    return out


def parse_loop_models(stdout: str) -> dict | None:
    """Extract ``{author, reviewers}`` from `zoder --json loop` stdout.

    The loop's machine-readable record is the last single-line JSON object on
    stdout (log lines may precede it). Absent a parseable record -- ``author``
    and a reviewer list cannot be established -- return None so the caller
    reports no models rather than an invented attribution.

    Reviewer entries may be strings, objects with a ``model`` field, or
    ``{round: {"model": ...}}`` nesting; every reported model is de-duplicated
    while preserving order (the order the loop actually used them).
    """
    if not stdout:
        return None
    record = None
    for line in stdout.splitlines():
        line = line.strip()
        if not line.startswith("{") or len(line) > _MAX_JSON_LINE:
            continue
        try:
            candidate = json.loads(line)
        except (ValueError, RecursionError):
            continue
        if isinstance(candidate, dict) and (
            _first_model(candidate) or any(k in candidate for k in _REVIEWER_CONTAINERS)
        ):
            record = candidate  # keep the LAST record: the final verdict wins
    if record is None:
        return None
    author = _canonical_model(_first_model(record))
    reviewers: list[str] = []
    for key in _REVIEWER_CONTAINERS:
        entries = record.get(key)
        if isinstance(entries, (dict, str)):
            entries = [entries]
        if not isinstance(entries, list):
            continue
        for entry in entries:
            model = None
            if isinstance(entry, str):
                model = entry
            elif isinstance(entry, dict):
                model = _first_model(entry)
                if model is None:
                    for nested in entry.values():
                        if isinstance(nested, dict) and _first_model(nested):
                            model = _first_model(nested)
                            break
            model = _canonical_model(model)
            if model and model != author and model not in reviewers:
                reviewers.append(model)
    if not author and not reviewers:
        return None
    return {"author": author, "reviewers": reviewers}


HIVE_ALLOW_UNSANDBOXED_CODEX_ENV = "HIVE_ALLOW_UNSANDBOXED_CODEX"
UNSANDBOXED_CODEX_MODE = "danger-full-access"
DEFAULT_CODEX_SANDBOX = "workspace-write"

HIVE_URL = os.environ.get("HIVE_URL", "")
# No baked-in bus address (operator rule 2026-10-29). Unset is refused where the
# worker would otherwise spin on relative URLs; one log line, no crash loop.
if not HIVE_URL:
    fleet_inventory.warn_once(
        "worker.HIVE_URL",
        "HIVE_URL is not set: this worker cannot poll the bus and will refuse to run "
        "(set HIVE_URL in its unit environment)",
    )
AGENT_HOST = os.environ.get("AGENT_HOST", socket.gethostname().split(".")[0])
WORKER_KIND = os.environ.get("WORKER_KIND", "").strip().lower()
POLL_INTERVAL = float(os.environ.get("POLL_INTERVAL", "5"))
HEARTBEAT_INTERVAL = float(os.environ.get("HEARTBEAT_INTERVAL", "20"))
JOB_TIMEOUT = int(os.environ.get("JOB_TIMEOUT", "7200"))
WORKSPACE_ROOT = os.path.expanduser(os.environ.get("WORKSPACE_ROOT", "~/hive-workspaces"))
KEEP_WORKSPACE = os.environ.get("KEEP_WORKSPACE", "0") == "1"


def _codex_model_name(raw: object) -> str:
    """Normalize a Codex model ID by stripping whitespace and the OpenAI prefix."""
    if not isinstance(raw, str):
        return ""
    name = raw.strip().lower()
    if name.startswith("openai/"):
        name = name.split("/", 1)[1].strip()
    return name


CODEX_MODEL = os.environ.get("CODEX_MODEL", "gpt-6-luna")
# Explicit dispatch also accepts the legacy Sol ID for in-flight jobs.
CODEX_ALLOWED_MODELS = ("gpt-6-luna", "gpt-6.1-terra", "gpt-6.2-sol", "gpt-6-sol")
CODEX_AUTHORIZATION_MODEL = "gpt-6.2-astra"
CODEX_AUTHORIZATION_MODELS = (CODEX_AUTHORIZATION_MODEL, "gpt-6-astra")
if _codex_model_name(CODEX_MODEL) in CODEX_AUTHORIZATION_MODELS:
    CODEX_MODEL = "gpt-6-luna"
CODEX_SANDBOX = os.environ.get("CODEX_SANDBOX", DEFAULT_CODEX_SANDBOX)
AUTO_RESTART = os.environ.get("HIVE_WORKER_AUTO_RESTART", "0") == "1"
SOURCE_MTIME_NS = os.stat(__file__).st_mtime_ns
# Optional per-host override for zeroclaw jobs. Unset by default -- bare
# `zoder loop` (no --agent) is meant to defer entirely to that host's own
# ~/.zoder/config.toml escalation ladder, per this worker's original design.
# In practice, several hosts' zoder installs have real bugs/config drift in
# their AUTOMATIC (no-pin) routing path -- confirmed 2026-09-15 on both
# TYDEUS and CERBERUS, where bare invocation kept resolving to a stale/
# removed model (a provider-identity bug fixed in zoder itself, plus a
# separate automatic-routing-ignores-primary_model issue not yet fixed
# upstream) while the SAME model, invoked explicitly via --agent, dispatched
# correctly. Setting ZODER_AGENT sidesteps the broken automatic path
# entirely by pinning a known-good agent alias, the same way CODEX_MODEL
# already sidesteps codex's model-catalog drift above.
# HIVE_* overrides are set by host GitOps. EnvironmentFile values are applied
# after systemd Environment= lines, so a stale /etc/hive-worker-env ZODER_AGENT
# would otherwise override the host route drop-in.
_raw_zoder_agent = os.environ.get("HIVE_ZODER_AGENT") or os.environ.get("ZODER_AGENT", "")
# Policy guard: a stale env file or host drop-in that pins a forbidden family
# (Claude/Anthropic, a paid reseller alias, the retired :4100 route) is ignored
# -- the worker falls back to the policy ladder rather than launching it.
if forbidden_model(_raw_zoder_agent):
    print(
        f"[hive-worker:{WORKER_KIND}] ignoring forbidden author route {_raw_zoder_agent!r}",
        flush=True,
    )
    _raw_zoder_agent = ""
ZODER_AGENT = _raw_zoder_agent
# `zoder loop`'s adversarial-review phase picks its own reviewer model
# independently of --agent -- confirmed 2026-09-16 on ARGOS: --agent minimax
# fixed authoring, but the review phase still auto-routed to "MiniMax-M2.7",
# a real but locally-unconfigured catalog entry (sambanova-hosted, no
# provider for it in this host's config.toml) pulled from zoder's global
# model_corpus.json, which is unfiltered by what a given host can actually
# reach. `--reviewer <MODEL>` pins it the same way ZODER_AGENT pins the
# author.
_raw_zoder_reviewer = os.environ.get("HIVE_ZODER_REVIEWER") or os.environ.get("ZODER_REVIEWER", "")
if forbidden_model(_raw_zoder_reviewer) or _codex_model_name(_raw_zoder_reviewer) in CODEX_AUTHORIZATION_MODELS:
    print(
        f"[hive-worker:{WORKER_KIND}] ignoring forbidden reviewer route {_raw_zoder_reviewer!r}",
        flush=True,
    )
    _raw_zoder_reviewer = ""
# Default follows the canonical host route (gitops/fleet/zoder-config/
# hive-worker-route.conf, deployed as 20-host-route.conf): qwen38 on TYDEUS is
# the cross-family local reviewer for the TYDEUS qwen38 author. CERBERUS
# cerberus-reviewer and EIH Nemotron remain available as explicit overrides.
ZODER_REVIEWER = _raw_zoder_reviewer or "qwen38"

# Reviewer quiet windows (2026-10-03, retargeted 2026-10-16): the window
# switch trades the local reviewer model for the EIH backup reviewer during the
# RiskyEats publish bursts. The original incident was a gemma4-31b reviewer on CERBERUS
# (that model is retired; CERBERUS now serves cerberus-reviewer):
# 4 slots shared with the RiskyEats narrator, and every zeroclaw slot reviewing
# on it during the publish aggregate bursts starved the narrator ("all healthy
# endpoints failed" rose from ~30/day to 387). The canonical reviewer is now
# qwen38 on TYDEUS (:8006), which shares a host with the TYDEUS generator, so
# the same headroom argument applies. Inside these local-time windows the
# review goes to HIVE_ZODER_REVIEWER_ALT (EIH Nemotron) instead -- that model
# is the policy's BACKUP reviewer and is otherwise health-checked, not used as
# the standing default.
#
# The windows open ONE HOUR BEFORE each RiskyEats publish (07:30 and 18:00
# local) so a loop that started earlier -- and is therefore still holding a
# gemma slot when the publish fires -- has already been routed to the EIH
# reviewer. Evaluated when the job is claimed, so the lead has to cover loops
# claimed before the burst. HIVE_ZODER_REVIEWER_QUIET_WINDOWS still overrides.
ZODER_REVIEWER_ALT = os.environ.get("HIVE_ZODER_REVIEWER_ALT", "nvidia/nemotron-3-ultra-550b-a55b")
if _codex_model_name(ZODER_REVIEWER_ALT) in CODEX_AUTHORIZATION_MODELS:
    ZODER_REVIEWER_ALT = ""
REVIEWER_QUIET_WINDOWS = os.environ.get("HIVE_ZODER_REVIEWER_QUIET_WINDOWS", "06:30-09:00,17:00-19:30")
REVIEWER_QUIET_TZ = os.environ.get("HIVE_ZODER_REVIEWER_QUIET_TZ", "America/New_York")

# Commit-message trailers that attribute authorship to a model/tool. Only the
# configured git identity may author a hive commit, so any such trailer means
# the delivery is not attributable and must not be pushed.
_TRAILER_START_RE = re.compile(r"^\s*-{2,}\s*$")
# Author/committer headers as emitted by `git log --format=raw` (%an <%ae>).
_COMMIT_HEADER_RE = re.compile(r"^(?:Author|Committer):\s*(?P<name>[^<]*?)\s*<(?P<email>[^>]*)>", re.MULTILINE)
# SINGLE SOURCE OF TRUTH for what counts as an AI-attribution line.
#
# This pattern is the ONLY definition of the offending shape. It is compiled
# here for the gate (commit_attribution_violations / _is_ai_attribution) and
# the identical string literal is embedded into the generated strip scripts
# (the filter-branch --msg-filter and the commit-msg hook), so the gate and
# the stripper cannot drift apart.
#
# Every alternative is anchored to a TRAILER shape -- a leading key, a colon,
# and a value -- or to one of the two exact Claude Code badge line forms.
# A substring search over "generated by" / "assisted by" / "ai attribution"
# anywhere in a line silently deleted legitimate body prose ("units
# generated by gen.py from models.toml", "regenerated with ruff", a commit
# that describes this very AI-attribution feature), which is exactly what an
# attribution gate must never do.
_AI_ATTRIBUTION_TRAILER_PATTERN = (
    r"^\s*(?:co[-\s]?authored-by|authored-by|generated[-\s]by|generated[-\s]with|"
    r"assisted[-\s]by|written[-\s]with|ai[-\s]attribution)\s*:"
)
# Exact badge forms emitted by Claude Code, optionally robot-emoji prefixed,
# optionally carrying the markdown link target, plus the bare session URL
# line some versions append on its own.
_AI_ATTRIBUTION_BADGE_PATTERN = (
    r"^\s*(?:\U0001F916\s*)?Generated with \[Claude Code\]"
    r"(?:\s*\([^)]*\))?\s*$"
    r"|^\s*https://claude\.ai/code/session[/_]\S*\s*$"
)
_AI_ATTRIBUTION_LINE_RE = re.compile(
    _AI_ATTRIBUTION_TRAILER_PATTERN + "|" + _AI_ATTRIBUTION_BADGE_PATTERN,
    re.IGNORECASE,
)
# The exact source text embedded into generated strip scripts. Kept next to
# the compiled pattern above so a change to one is impossible to make without
# changing the other: _strip_script_source() interpolates THIS string.
_AI_ATTRIBUTION_LINE_SOURCE = _AI_ATTRIBUTION_TRAILER_PATTERN + "|" + _AI_ATTRIBUTION_BADGE_PATTERN


# Attribution by destination (operator rule): singularityos-lab repos REQUIRE
# `Assisted-by: <tool>:<model>` and `AI-Scope: <sentence>` trailers (their CI
# check-ai-disclosure.cjs fails without them). In those repos, and only there,
# these two trailers are kept; Co-Authored-By and Claude links are still
# stripped everywhere. The decision travels in the job env so the gate, the
# filter-branch fallback and the commit-msg hook agree.
_DISCLOSURE_TRAILER_SOURCE = r"^\s*(?:assisted[-\s]by|ai[-\s]scope)\s*:"
_DISCLOSURE_TRAILER_RE = re.compile(_DISCLOSURE_TRAILER_SOURCE, re.IGNORECASE)
DISCLOSURE_ENV = "HIVE_KEEP_AI_DISCLOSURE"
_DISCLOSURE_ORGS = ("singularityos-lab",)
_DISCLOSURE_CHECK_FILE = os.path.join(".github", "scripts", "check-ai-disclosure.cjs")


def repo_requires_ai_disclosure(workdir: str, env: dict | None = None) -> bool:
    """True for repos whose policy REQUIRES Assisted-by/AI-Scope trailers:
    any remote URL under singularityos-lab, or the disclosure CI check file."""
    if os.path.isfile(os.path.join(workdir, _DISCLOSURE_CHECK_FILE)):
        return True
    try:
        proc = _job_subprocess_run(
            ["git", "-C", workdir, "remote", "-v"],
            env=env,
            timeout=30,
            capture_output=True,
            text=True,
            check=False,
        )
        out = getattr(proc, "stdout", "") or ""
    except Exception:  # noqa: BLE001 - detection must never fail a job
        return False
    return isinstance(out, str) and any(org in out for org in _DISCLOSURE_ORGS)


def _keep_disclosure(env: dict | None) -> bool:
    return bool(env) and env.get(DISCLOSURE_ENV) == "1"


def _is_ai_attribution(line: str, keep_disclosure: bool = False) -> bool:
    """True when `line` is an attribution TRAILER or an exact badge line.

    Shared by the gate and the strippers -- see
    _AI_ATTRIBUTION_LINE_SOURCE for why the match is anchored rather than a
    free substring search. With `keep_disclosure`, the required
    Assisted-by/AI-Scope disclosure trailers are not attribution.
    """
    if keep_disclosure and _DISCLOSURE_TRAILER_RE.match(line):
        return False
    return _AI_ATTRIBUTION_LINE_RE.match(line) is not None


def commit_attribution_violations(
    workdir: str, env: dict, revisions: list[str] | str, name: str = "", email: str = ""
) -> list[dict]:
    """Commits on `revisions` carrying an AI/Co-Authored-By trailer or an author
    that is not the configured git identity. Returns one bounded record per
    offending commit (empty list = clean)."""
    revs = [revisions] if isinstance(revisions, str) else list(revisions or [])
    if not revs:
        return []
    try:
        raw = _job_check_output(
            # %an <%ae> precedes the message so an author that is not the
            # configured identity is caught even when the body is clean.
            # --no-walk: a list of job commit SHAs must name exactly those
            # commits. Without it git log walks every ancestor, so trailers
            # already on the base branch failed every delivery. Ranges
            # (base..HEAD) still expand normally. Merge commits are checked
            # too: a merge the job made (a refresh's only commit) must carry
            # the configured identity like any other commit it made.
            [
                "git",
                "-C",
                workdir,
                "log",
                "--no-walk=unsorted",
                "--format=%H%x00%ae%x00%B%x1e",
                "--end-of-options",
                *revs,
            ],
            env=env,
            stderr=subprocess.DEVNULL,
        )
    except (subprocess.SubprocessError, OSError) as exc:
        raise RuntimeError(f"attribution git check failed: {type(exc).__name__}: {exc}") from exc
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8", "replace")
    try:
        name = (
            name
            or _job_check_output(
                ["git", "-C", workdir, "config", "--get", "user.name"],
                env=env,
                text=True,
                stderr=subprocess.DEVNULL,
            ).strip()
        )
        email = (
            email
            or _job_check_output(
                ["git", "-C", workdir, "config", "--get", "user.email"],
                env=env,
                text=True,
                stderr=subprocess.DEVNULL,
            ).strip()
        )
    except (subprocess.SubprocessError, OSError) as exc:
        raise RuntimeError(f"attribution identity check failed: {type(exc).__name__}: {exc}") from exc
    violations: list[dict] = []
    # %x1e (record separator) ends each record: git terminates a format with a
    # newline, so splitting on an empty line between two NULs would depend on
    # that newline's exact position.
    for chunk in raw.split("\x1e"):
        chunk = chunk.strip("\x00\n")
        if not chunk:
            continue
        sha, _, rest = chunk.partition("\x00")
        raw_author, _, body = rest.partition("\x00")
        author_ok = True
        if email and raw_author.strip() and raw_author.strip() != email:
            author_ok = False
        trailer_present = False
        in_trailers = False
        for line in body.splitlines():
            if _COMMIT_HEADER_RE.match(line):  # body-level Author: forgery
                author_ok = author_ok and (not email or _COMMIT_HEADER_RE.match(line).group("email").strip() == email)
                continue
            if _TRAILER_START_RE.match(line):
                in_trailers = True
                continue
            if _is_ai_attribution(line, _keep_disclosure(env)):
                trailer_present = True
                in_trailers = True
                continue
            if in_trailers and line.strip() and not re.match(r"^[\w-]+:\s", line):
                in_trailers = False
        if trailer_present or not author_ok:
            violations.append(
                {
                    "commit": sha[:12],
                    "trailer": trailer_present,
                    "author_mismatch": not author_ok,
                }
            )
    return violations


_PATCH_TRAILER_LINE_RE = re.compile(r"^\s*co-authored-by:", re.IGNORECASE)


def _clean_message(message: str, keep_disclosure: bool = False) -> str:
    """Commit message with AI-attribution / Co-Authored-By lines removed."""
    kept = [
        line
        for line in message.splitlines()
        if not (_PATCH_TRAILER_LINE_RE.match(line) or _is_ai_attribution(line, keep_disclosure))
    ]
    return "\n".join(kept).strip()


# Hook + filter-branch --msg-filter script lives NEXT TO the worker module
# in a fixed, worker-owned location, NEVER inside the workdir: the workdir
# path is allowed to contain shell metacharacters (an orchestrator can name
# a workspace after anything; tests deliberately exercise paths with a
# single-quote and space -- tempfile.TemporaryDirectory(prefix="hive
# workspace '")). Routing --msg-filter through `sh -c "python3 <path>"` is
# only safe when `<path>` is a single, sanitised shell token, so the
# canonical strip script is written under a name we control absolutely
# (no embedded spaces, no quote characters, no globs). The commit-msg
# hook does not share the path: it embeds the strip logic directly so
# its own argv processing stays self-contained.
_FILTER_BRANCH_SQUELCH = "1"


# Worker-installed strip script sidecar: lives next to hive_worker.py and
# is referenced by absolute path. The directory is fixed (we control it),
# and the file is sanitised on write: a missing or unsafe path causes the
# fallback to refuse rather than pass a tainted string to `sh -c`.
_STRIP_SCRIPT_NAME = "hive_strip_msg.py"
# The interpreter filter-branch runs the strip script with. Resolved once
# at import time: `sh -c` inherits whatever PATH git's child shell picks
# up, and we want the same Python we are currently running so module
# imports (if any) and behaviour are identical. The path is then
# validated against the same shell-metacharacter set so even a symlinked
# or relocated interpreter cannot smuggle shell syntax into the cmd.
_PYTHON_BIN = sys.executable
# Shell metacharacters that would let a workdir contaminate the shell
# command we hand to git filter-branch. The canonical path is owned by us
# and MUST be free of these; we validate at write time AND at call time.
_SHELL_META_CHARS = frozenset(" \t\n\"'`$\\;|&<>*?()[]{}#~!=")


def _worker_dir() -> Path:
    """Directory containing hive_worker.py -- the strip script lives here
    so its absolute path is reproducible, fixed, and never user-controlled.

    Validated at module-load time: a worker dir that contains shell
    metacharacters would let the rest of the worker hand git filter-branch
    a poisoned `sh -c` command. Such an installation is unsafe by
    construction (the same problem would afflict EVERY shell-tool
    invocation in the worker, not just the strip script), so fail
    loudly here rather than silently degrading later.
    """
    d = Path(os.path.abspath(__file__)).parent
    _assert_safe_path(d)
    return d


def _strip_script_path() -> Path:
    """Absolute path of the worker-owned filter-branch --msg-filter script.

    Next to hive_worker.py when the worker user can write there (root-run
    hosts); otherwise under WORKSPACE_ROOT/.hive-bin. The deploy installs
    /opt/graeae as root while non-root workers run as their own user, and a
    PermissionError there silently disabled the filter-branch fallback
    (2026-10-17, typhon-worker). The script is rewritten on every job's hook
    install, so its content is always the worker's own.
    """
    worker_dir = _worker_dir()
    if os.access(worker_dir, os.W_OK):
        return worker_dir / _STRIP_SCRIPT_NAME
    fallback = Path(os.path.abspath(WORKSPACE_ROOT)) / ".hive-bin"
    _assert_safe_path(fallback)
    return fallback / _STRIP_SCRIPT_NAME


def _assert_safe_path(path: Path, *, allow_parent_traversal: bool = False) -> None:
    """Reject a path component that would let `sh -c` misparse a subcommand.

    The filter-branch fallback invokes this script via a single shell token;
    any of the metacharacters in `_SHELL_META_CHARS` would change the parsing
    shape. The hook install also enforces this so the commit-msg hook never
    receives a path that contains a newline or other script-tricks.
    """
    text = str(path)
    for ch in _SHELL_META_CHARS:
        if ch in text:
            raise ValueError(f"path {text!r} contains shell metacharacter {ch!r}; refusing")
    if not allow_parent_traversal and ".." in Path(text).parts:
        raise ValueError(f"path {text!r} contains '..' component; refusing")


_HOOK_MARKER = "HIVE_ATTRIBUTION_HOOK_V1"
_PREV_HOOK_SUFFIX = "commit-msg.hive-prev"
# Standard hook names a repository may already rely on. We install ONLY
# commit-msg, into the directory git will actually resolve, so every other
# hook keeps running untouched (see install_attribution_hook).
_STANDARD_HOOK_NAMES = (
    "pre-commit",
    "prepare-commit-msg",
    "post-commit",
    "pre-push",
    "commit-msg",
)


def _effective_hooks_dir(workdir: str, env: dict) -> Path | None:
    """The hooks directory git will actually resolve for `workdir`.

    Honours a pre-existing ``core.hooksPath`` (local, then inherited) and
    falls back to the git dir's own ``hooks/``. Returns None when git cannot
    answer, so the caller can skip the install rather than guess.
    """
    try:
        out = _job_subprocess_run(
            ["git", "-C", workdir, "rev-parse", "--git-path", "hooks"],
            env=env,
            timeout=30,
            capture_output=True,
            text=True,
            check=False,
        )
    except (subprocess.SubprocessError, OSError):
        return None
    # A test harness (or a patched shim) may hand back no result object at
    # all; treat that exactly like git being unable to answer.
    if out is None or out.returncode != 0 or not (out.stdout or "").strip():
        return None
    candidate = Path(out.stdout.strip())
    if not candidate.is_absolute():
        # rev-parse returns a path relative to the CWD it was given; the
        # caller passed -C workdir, but never assume -- anchor to workdir.
        candidate = Path(workdir) / candidate
    return candidate


def _strip_script_source() -> str:
    """Python source for a stdin->stdout trailer-strip filter.

    Used both by the worker-owned filter-branch --msg-filter script and
    the per-workdir commit-msg hook (the hook reads the message file as
    argv[1] then forwards it through this same logic, fully embedded so
    the hook never imports from the worker module). Mirrors
    commit_attribution_violations so a commit the gate would flag is
    caught before it is written.
    """
    return f"""
import re, sys

# Anchored to trailer shape / exact badge lines -- NOT a substring search.
# Interpolated from the worker's own single shared pattern so the hook and
# the gate can never disagree about what is stripped.
_LINE = re.compile(
    {_AI_ATTRIBUTION_LINE_SOURCE!r},
    re.IGNORECASE,
)
# Required disclosure trailers (Assisted-by / AI-Scope) are kept in repos
# whose policy demands them; the worker sets {DISCLOSURE_ENV}=1 for those.
_KEEP = re.compile({_DISCLOSURE_TRAILER_SOURCE!r}, re.IGNORECASE)
import os as _os
_KEEP_ON = _os.environ.get({DISCLOSURE_ENV!r}) == "1"


def _drop(line):
    if _KEEP_ON and _KEEP.match(line):
        return False
    return _LINE.match(line) is not None
""".lstrip()


def _write_executable(path: Path, body: str) -> None:
    """Write `body` to `path` and make it executable.

    Used for hooks. The path lives inside the orchestrator-controlled
    workdir, so it is deliberately NOT run through _assert_safe_path: git
    invokes a hook by exec'ing the resolved path directly, never through a
    shell, so a space or an apostrophe in the directory name is harmless
    (and refusing it would disable attribution stripping entirely in a
    legitimately-named workspace).
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body, encoding="utf-8")
    path.chmod(path.stat().st_mode | 0o111)  # ensure executable


def _write_worker_strip_script(path: Path) -> None:
    """Write the filter-branch --msg-filter script at a worker-controlled
    absolute path. Called once per worker process; subsequent invocations
    reuse the existing file. The path is validated against shell-meta so
    a malicious caller cannot slip an injection past the sanitiser.
    """
    body = (
        "#!/usr/bin/env python3\n"
        + _strip_script_source()
        + (
            "_src = sys.stdin.read()\n"
            "_kept = []\n"
            "for _line in _src.splitlines(keepends=True):\n"
            "    if _drop(_line):\n"
            "        continue\n"
            "    _kept.append(_line)\n"
            'sys.stdout.write("".join(_kept))\n'
        )
    )
    # The strip script IS handed to `sh -c` (via --msg-filter), so its path
    # must be a single clean shell token.
    _assert_safe_path(path)
    _write_executable(path, body)


def _write_commit_msg_hook(path: Path, prev_hook: Path | None = None, keep_disclosure: bool = False) -> None:
    """commit-msg hook: rewrite the message file (argv[1]) in place when
    it contains a disallowed trailer line. Always exits 0 -- a commit we
    cannot clean is still a commit the gate will catch and fail the
    delivery on.

    Defence in depth on argv handling:
      * Require sys.argv >= 2 (git always passes one arg, the message
        file path, but a hostile or buggy invocation cannot force us
        into "sys.argv[1] missing" behaviour).
      * Refuse any path that is not a plain regular file -- a symlink
        could point at a file the workdir or its owner controls; a
        directory / FIFO / device file is never what commit-msg is
        meant to see. This check uses ``stat.S_ISREG`` (no follow) so a
        redirected symlink is caught.
      * Open with ``errors="replace"`` so an oddly-encoded message
        never raises UnicodeDecodeError; every read/write uses explicit
        OSError handling so a missing or unreadable file exits 0
        quietly. An attacker cannot use the hook to scribble on the
        workdir -- we only ever touch the file git gave us.

    NOTE: commit-msg always invokes the hook with CWD set to the workdir
    root and argv[1] being the path to ``.git/COMMIT_EDITMSG`` (or
    ``MERGE_MSG``/``SQUASH_MSG`` etc.). We treat the relative path as
    workdir-local via ``os.path.abspath``; relying on this is safe
    because git controls the invocation environment.

    CHAINING: after cleaning, the hook exec's the repository's previous
    commit-msg hook (moved aside to ``commit-msg.hive-prev`` at install
    time) if one existed and is still executable. Overwriting the repo's
    own commit-msg hook without running it would silently disable whatever
    policy that hook enforced.
    """
    prev_literal = repr(str(prev_hook)) if prev_hook is not None else "None"
    body = (
        "#!/usr/bin/env python3\n"
        f"# {_HOOK_MARKER}\n"
        + _strip_script_source()
        # Baked in at install: git may run this hook from an agent process
        # that does not inherit the worker's job environment.
        + ("_KEEP_ON = True\n" if keep_disclosure else "")
        + (
            "import os, stat, sys\n"
            f"_PREV = {prev_literal}\n"
            "def _chain():\n"
            "    # Run the repository's original commit-msg hook, if any.\n"
            "    try:\n"
            "        if _PREV is not None and os.path.isfile(_PREV) \\\n"
            "                and os.access(_PREV, os.X_OK):\n"
            "            os.execv(_PREV, [_PREV] + sys.argv[1:])\n"
            "    except OSError:\n"
            "        pass\n"
            '_path = sys.argv[1] if len(sys.argv) >= 2 else ""\n'
            "if not _path:\n"
            "    _chain()\n"
            "    sys.exit(0)\n"
            "# Resolve against CWD (which git sets to the workdir root);\n"
            "# git may give us either a relative or absolute path here.\n"
            "_resolved = os.path.abspath(_path)\n"
            "try:\n"
            "    _st = os.lstat(_resolved)\n"
            "except OSError:\n"
            "    _chain()\n"
            "    sys.exit(0)\n"
            "# Refuse anything but a plain regular file: a symlink the\n"
            "# workdir controls could redirect us to attacker-chosen\n"
            "# bytes; a directory / FIFO / device is never what\n"
            "# commit-msg is meant to read.\n"
            "if not stat.S_ISREG(_st.st_mode):\n"
            "    _chain()\n"
            "    sys.exit(0)\n"
            "try:\n"
            '    with open(_resolved, "r", encoding="utf-8", errors="replace") as _f:\n'
            "        _body = _f.read()\n"
            "except OSError:\n"
            "    _chain()\n"
            "    sys.exit(0)\n"
            "_kept = []\n"
            "for _line in _body.splitlines(keepends=True):\n"
            "    if _drop(_line):\n"
            "        continue\n"
            "    _kept.append(_line)\n"
            '_cleaned = "".join(_kept)\n'
            "if _cleaned != _body:\n"
            "    try:\n"
            '        with open(_resolved, "w", encoding="utf-8") as _f:\n'
            "            _f.write(_cleaned)\n"
            "    except OSError:\n"
            "        pass\n"
            "_chain()\n"
            "sys.exit(0)\n"
        )
    )
    _write_executable(path, body)


def install_attribution_hook(workdir: str, env: dict) -> Path:
    """Install a per-job commit-msg hook so offending trailers are never
    written into a hive commit, plus the worker-owned filter-branch
    --msg-filter script that the FALLBACK rewrites unpushed commits with.

    The hook is installed by writing ONLY ``commit-msg`` into the hooks
    directory git will actually resolve (``core.hooksPath`` when already
    set, otherwise ``<gitdir>/hooks``). We deliberately do NOT redirect
    ``core.hooksPath`` at a private directory: that would disable every
    hook the repository already had (pre-commit formatters, pre-push
    policy, an existing commit-msg check). Any pre-existing
    ``commit-msg`` is preserved by moving it aside to
    ``commit-msg.hive-prev`` and chaining to it from our hook, which
    exec's it after cleaning the message.

    The strip script for filter-branch lives next to ``hive_worker.py`` --
    a path the orchestrator cannot influence -- and is wired up by
    absolute path so git-filter-branch's ``sh -c`` receives a single,
    sanitised token.

    The install never raises: a hook or strip-script install that fails is
    logged but does not block the job (the gate still catches a surviving
    trailer). Returns the effective hooks directory.
    """
    strip_script = _strip_script_path()
    hooks_dir = _effective_hooks_dir(workdir, env) or (Path(workdir) / ".git" / "hooks")
    commit_msg = hooks_dir / "commit-msg"
    try:
        prev_hook: Path | None = None
        existing_prev = hooks_dir / _PREV_HOOK_SUFFIX
        if commit_msg.is_file() and os.access(commit_msg, os.X_OK):
            try:
                current = commit_msg.read_text(encoding="utf-8", errors="replace")
            except OSError:
                current = ""
            if _HOOK_MARKER not in current:
                # A real pre-existing hook: preserve it for chaining.
                # Re-installing over our own hook must NOT clobber the
                # hook we moved aside on the first install.
                _write_executable(existing_prev, current)
                prev_hook = existing_prev
            elif existing_prev.is_file():
                prev_hook = existing_prev
        elif existing_prev.is_file():
            # Our hook was removed but the preserved original remains:
            # keep chaining to it.
            prev_hook = existing_prev
        keep = repo_requires_ai_disclosure(workdir, env)
        if keep:
            env[DISCLOSURE_ENV] = "1"
        _write_commit_msg_hook(commit_msg, prev_hook, keep_disclosure=keep)
        _write_worker_strip_script(strip_script)
    except (subprocess.SubprocessError, OSError, ValueError) as exc:
        print(
            f"[hive-worker:{WORKER_KIND}] hook install at {hooks_dir} failed: {type(exc).__name__}: {exc}",
            flush=True,
        )
    return hooks_dir


def _hooks_path() -> str:
    """Absolute path of the worker-owned strip script (filter-branch)."""
    return str(_strip_script_path())


def _rev_on_remote(workdir: str, sha: str, env: dict) -> bool:
    """True when `sha` is reachable from any refs/remotes/* in `workdir`."""
    try:
        out = _job_subprocess_run(
            [
                "git",
                "-C",
                workdir,
                "for-each-ref",
                "--count=1",
                "--contains",
                sha,
                "refs/remotes",
            ],
            env=env,
            timeout=30,
            capture_output=True,
            text=True,
            check=False,
        )
    except (subprocess.SubprocessError, OSError):
        return False
    return out.returncode == 0 and bool(out.stdout.strip())


def strip_ai_attribution(
    workdir: str,
    env: dict,
    revisions: list[str] | str,
    baseline: str = "",
    name: str = "",
    email: str = "",
    exclude: str | None = None,
) -> dict:
    """Fallback cleanup: rewrite unpushed commits to drop AI/Co-Authored-By
    trailers when the commit-msg hook did not exist for that worktree.

    PRIMARY prevention: a per-job commit-msg hook installed by
    ``install_attribution_hook`` already strips these trailers before any
    commit object is created, so a hive commit with a trailer is the
    abnormal case. THIS function is the FALLBACK that scrubs a pre-existing
    chain: it runs a single ``git filter-branch -f --msg-filter <worker
    strip script> <range>`` over the unpushed history, leaving a delivered
    history strictly untouched -- if any commit in the supplied revisions is
    reachable from a remote, the whole rewrite is skipped and the offending
    SHAs are reported as ``unfixable``. The configure-git's-identity check
    still fires, and ``enforce_attribution`` is still the final gate.

    ``baseline`` is the SHA the job started on (parent of the unpushed set).
    When omitted, ``strip_ai_attribution`` rewrites only the explicit
    ``revisions``; passing ``baseline`` lets one filter-branch call cover the
    whole chain via the ``<baseline>..HEAD`` rev-list form, which is how
    ``enforce_attribution`` invokes it. ``exclude`` (the job's target ref) is
    appended as ``--not <exclude>`` so a branch that merged its target in never
    has the target's commits rewritten: they are not the job's, and a rewrite
    would re-sign history the remote already has.
    """
    revs = [revisions] if isinstance(revisions, str) else [r for r in (revisions or []) if r]
    report: dict = {"stripped": [], "failed": [], "remaining": [], "unfixable": []}
    if not revs:
        return report
    try:
        if not _current_branch(workdir, env):
            report["error"] = "not_on_a_branch"
            return report
        # Only commits that actually carry an attribution trailer matter. A
        # range can legitimately include clean commits that another job
        # already pushed to the same branch (concurrent jobs, 2026-10-17:
        # job 01a14813 was failed for two clean, already-pushed commits).
        offenders = {v["commit"] for v in commit_attribution_violations(workdir, env, revs) if v.get("trailer")}
        if not offenders:
            return report
        # If any OFFENDING commit is already reachable from a remote, the
        # chain is unsafe to rewrite -- the rewrite would silently re-sign
        # commits the remote already has. Mark them and bail.
        unfixable: list[str] = []
        for sha in revs:
            if sha[:12] in offenders and _rev_on_remote(workdir, sha, env):
                unfixable.append(sha[:12])
        if unfixable:
            report["unfixable"] = unfixable
            return report
        # Build the filter-branch rev-list. ``baseline..HEAD`` covers the
        # entire unpushed chain in one shot when the caller hands us a
        # baseline. When the caller does NOT (defence-in-depth for any
        # future direct caller, no test path exercises this), derive the
        # boundary TOPOLOGICALLY -- never by %ct, which is misleading in
        # a DAG (a chronologically older commit can sit on an unrelated
        # branch while the chain's actual root is younger). We walk the
        # chains in $revs with `git rev-list --parents`, pick the parents
        # that are NOT in $revs as the boundary SHAs, and ask git for
        # their merge-base so filter-branch's single rev expression
        # `<boundary>..HEAD` covers exactly the rev set regardless of
        # branching or rebasing.
        if not baseline:
            try:
                rev_list_parents = _job_check_output(
                    ["git", "-C", workdir, "rev-list", "--parents"] + revs,
                    env=env,
                    text=True,
                    stderr=subprocess.DEVNULL,
                )
            except (subprocess.SubprocessError, OSError) as exc:
                report["error"] = (f"baseline_revlist_failed: {type(exc).__name__}")[:200]
                report["failed"] = [r[:12] for r in revs]
                return report
            rev_set = set(revs)
            boundary_parents: list[str] = []
            for line in rev_list_parents.splitlines():
                parts = line.split()
                if len(parts) < 2:
                    continue
                # First entry is the SHA itself, then its parents.
                for parent in parts[1:]:
                    if parent not in rev_set:
                        boundary_parents.append(parent)
                        break
            if not boundary_parents:
                report["error"] = "no_topological_boundary"
                report["failed"] = [r[:12] for r in revs]
                return report
            try:
                if len(boundary_parents) == 1:
                    baseline = boundary_parents[0]
                else:
                    # Multiple roots in $revs -- the LCA across all their
                    # parents is the single SHA filter-branch needs to
                    # cover the whole rev set without rewriting any
                    # pre-rev ancestor.
                    baseline = _job_check_output(
                        [
                            "git",
                            "-C",
                            workdir,
                            "merge-base",
                            "--octopus",
                            *boundary_parents,
                        ],
                        env=env,
                        text=True,
                        stderr=subprocess.DEVNULL,
                    ).strip()
                    if not baseline:
                        raise subprocess.SubprocessError("empty merge-base")
            except (subprocess.SubprocessError, OSError) as exc:
                report["error"] = (f"merge_base_failed: {type(exc).__name__}")[:200]
                report["failed"] = [r[:12] for r in revs]
                return report
        range_expr = [f"{baseline}..HEAD", *(["--not", exclude] if exclude else [])]
        filter_env = os.environ.copy()
        filter_env["FILTER_BRANCH_SQUELCH_WARNING"] = _FILTER_BRANCH_SQUELCH
        for var, val in env.items():
            filter_env.setdefault(var, val)
        # Make sure the strip script exists before we hand its path to
        # `sh -c`. The worker owns the file -- sitting next to
        # hive_worker.py -- so the absolute path contains no
        # orchestrator-controlled characters.
        strip_script = _hooks_path()
        if not os.path.isfile(strip_script):
            install_attribution_hook(workdir, env)
            strip_script = _hooks_path()
        # Defence-in-depth revalidation: even though _hooks_path() returns
        # a string we composed from Path operands, a corrupted worker dir
        # could surface a tampered path. Treating the path as a single
        # shell token we trust only after we have re-checked it here.
        _assert_safe_path(Path(strip_script))
        # The msg-filter is invoked by `sh -c <cmd>`. A safe path becomes
        # a single shell token; an unsafe one would corrupt the command.
        # We invoke the python interpreter by absolute PATH so the cmd
        # does not depend on whatever PATH git's child shell inherits.
        msg_filter_cmd = f"{_PYTHON_BIN} {strip_script}"
        cmd = [
            "git",
            "-C",
            workdir,
            "filter-branch",
            "-f",
            "--msg-filter",
            msg_filter_cmd,
            "--",
            *range_expr,
        ]
        try:
            proc = _job_subprocess_run(
                cmd,
                env=filter_env,
                timeout=300,
                capture_output=True,
                text=True,
                check=False,
            )
        except (subprocess.SubprocessError, OSError) as exc:
            report["error"] = f"filter_branch: {type(exc).__name__}: {exc}"[:200]
            report["failed"] = [r[:12] for r in revs]
            return report
        if proc.returncode != 0:
            report["error"] = f"filter_branch_failed: {proc.stderr.strip()[:200]}"
            report["failed"] = [r[:12] for r in revs]
            return report
        # The chain was rewritten, so the pre-rewrite SHAs no longer name
        # commits. Re-discover the unpushed set and report each surviving
        # tail as ``stripped`` (count of unpushed commits); ``remaining`` is
        # populated only when something the gate cares about still lingers
        # (a surviving trailer or a foreign author).
        unpushed = _job_check_output(
            ["git", "-C", workdir, "rev-list", "HEAD", "--not", "--remotes"],
            env=env,
            text=True,
            stderr=subprocess.DEVNULL,
        ).split()
        report["stripped"] = [r[:12] for r in revs]
        if unpushed:
            remaining = commit_attribution_violations(workdir, env, unpushed, name, email)
            if remaining:
                report["remaining"] = remaining
                # A trailer that survives filter-branch is also a `failed`
                # the way the gate sees it -- it is still in the history
                # that would be pushed.
                report["failed"] = [r["commit"] for r in remaining]
        return report
    except (subprocess.SubprocessError, OSError) as exc:
        report["error"] = f"{type(exc).__name__}: {exc}"[:200]
        return report


def _quiet_windows(spec: str) -> list[tuple[int, int]]:
    out = []
    for part in spec.split(","):
        try:
            a, b = part.strip().split("-")
            ah, am = (int(x) for x in a.split(":"))
            bh, bm = (int(x) for x in b.split(":"))
        except ValueError:
            continue
        # Reject out-of-range times: a typo like 99:00-100:00 would otherwise
        # create a window that never matches and silently disable the switch.
        if not (0 <= ah < 24 and 0 <= bh <= 24 and 0 <= am < 60 and 0 <= bm < 60):
            continue
        if bh == 24 and bm != 0:  # only 24:00 is a valid end-of-day boundary
            continue
        # Overnight windows are not supported: a reversed or empty interval would
        # never match, so drop it instead of silently disabling the switch.
        if bh * 60 + bm <= ah * 60 + am:
            continue
        out.append((ah * 60 + am, bh * 60 + bm))
    return out


#: Model-name prefixes of the OpenAI family. Codex-authored work must not be
#: reviewed by the same family (2026-10-26: gpt-oss-20b became the fleet
#: reviewer, and the codex worker reused it for its own delivery review).
_OPENAI_FAMILY_PREFIXES = ("gpt-", "gpt_", "o1", "o3", "o4", "codex", "openai/")


def is_openai_family(model: str) -> bool:
    """True when `model` is, or may be, an OpenAI-family model.

    Role ids (``cerberus-reviewer``) take their family from the fleet role map;
    a role id whose family the map does not give is treated as OpenAI, so an
    unknown role can never review Codex-authored work. Literal model names are
    matched by prefix (gpt-oss included).
    """
    name = (model or "").strip()
    if not name:
        return False
    if llm_roles.is_role_id(name):
        fam = llm_roles.family(name)
        return fam is None or fam == "openai"
    return name.lower().startswith(_OPENAI_FAMILY_PREFIXES)


def codex_review_model(now_local=None) -> str:
    """Reviewer for a Codex-authored delivery: never the author's own family.

    Uses the normal reviewer unless it is OpenAI-family, in which case
    HIVE_CODEX_REVIEWER (default: the cross-family alternate reviewer) takes
    over. An OpenAI-family override is refused too, so a misconfiguration
    cannot reintroduce same-family review.
    """
    chosen = review_model(now_local)
    if not is_openai_family(chosen) and not is_mimo_model(chosen):
        return chosen
    override = os.environ.get("HIVE_CODEX_REVIEWER", "").strip()
    if override and not is_openai_family(override) and not is_mimo_model(override):
        return override
    if ZODER_REVIEWER_ALT and not is_openai_family(ZODER_REVIEWER_ALT) and not is_mimo_model(ZODER_REVIEWER_ALT):
        return ZODER_REVIEWER_ALT
    return "nvidia/nemotron-3-ultra-550b-a55b"


def review_model(now_local=None) -> str:
    """Reviewer for this run: the pinned one, or the alternate inside a quiet
    window. Returns "" when no reviewer is pinned (zoder decides)."""
    if not ZODER_REVIEWER:
        return ""
    if is_mimo_model(ZODER_REVIEWER):
        # MiMo has no reviewer placement (operator 2026-10-26); a stale pin
        # falls back to the alternate reviewer, never to MiMo.
        return "" if is_mimo_model(ZODER_REVIEWER_ALT) else ZODER_REVIEWER_ALT
    if now_local is None:
        try:
            from datetime import datetime
            from zoneinfo import ZoneInfo

            now_local = datetime.now(ZoneInfo(REVIEWER_QUIET_TZ))
        except Exception:  # noqa: BLE001 -- no tzdata: keep the pinned reviewer
            return ZODER_REVIEWER
    minute = now_local.hour * 60 + now_local.minute
    for start, end in _quiet_windows(REVIEWER_QUIET_WINDOWS):
        if start <= minute < end and ZODER_REVIEWER_ALT and not is_mimo_model(ZODER_REVIEWER_ALT):
            return ZODER_REVIEWER_ALT
    return ZODER_REVIEWER


# ---------------------------------------------------------------------------
# Provider cooldown (incident 2026-10-17): the MiniMax Token Plan answered
# HTTP 429 "Token Plan usage limit reached ... (2056)" for every request, but
# the ladder kept sending the flash/minimax rungs there, so jobs burned their
# whole retry budget on zero-diff attempts (01a14892-d979, -d8c0,
# 01a1483e-912c, 01a14838-36ae all ended on author_model MiniMax-M3). A worker
# that observes such a limit writes a host-local marker under its state dir and
# the ladder skips the MiniMax rungs until it lapses. Detection, the marker
# format and the substitution live here (not in provenance.py): kept local to
# this feature so the concurrent failure-reporting change stays mergeable.
COOLDOWN_SECS = 60 * 60.0
MINIMAX_COOLDOWN_PROVIDER = "minimax"
# Matched against zoder's JSON author_error / reviewer error / raw stderr.
_RATE_LIMIT_RE = re.compile(
    r"\b429\b|usage limit|rate[-_ ]?limit|quota|too many requests",
    re.IGNORECASE,
)
_MINIMAX_MODEL_RE = re.compile(r"^minimax", re.IGNORECASE)
# Muse (live 2026-11-15 19:13Z): 28 fix-round authors started in one second on the Muse contributor route (150 RPM
# per team); 14 died in ~30 s with "The selected model provider rate-limited the request", were classed
# no_commits_author (a spent round) and the retry went to the same rung, because only MiniMax had a cooldown. Muse's
# limit is per minute, not a quota window, so its hold is short.
MUSE_COOLDOWN_PROVIDER = "muse"
MUSE_COOLDOWN_SECS = float(os.environ.get("HIVE_WORKER_MUSE_COOLDOWN_SECS", str(5 * 60)))
_MUSE_MODEL_RE = re.compile(r"^muse", re.IGNORECASE)
_MUSE_PIN_RE = re.compile(r"^muse", re.IGNORECASE)
MUSE_RUNGS = frozenset({"muse", "muse_contrib"})
_LIMIT_FIELDS = (
    "author_error",
    "reviewer_error",
    "error",
    "stderr",
    "message",
    "detail",
)


def _epoch(now=None) -> float:
    """Accept a UTC epoch, a ``struct_time`` (what deepseek_peak takes), or None."""
    if now is None:
        return time.time()
    if isinstance(now, (int, float)):
        return float(now)
    return float(calendar.timegm(time.struct_time(now)))


def worker_state_dir() -> str:
    """Where host-local worker state lives (``$HIVE_WORKER_STATE_DIR`` or XDG)."""
    env = os.environ.get("HIVE_WORKER_STATE_DIR", "").strip()
    if env:
        return os.path.expanduser(env)
    base = os.environ.get("XDG_STATE_HOME", "").strip() or os.path.expanduser("~/.local/state")
    return os.path.join(os.path.expanduser(base), "hive-worker")


def cooldown_path(provider: str = MINIMAX_COOLDOWN_PROVIDER, state_dir: str | None = None) -> str:
    root = state_dir if state_dir is not None else worker_state_dir()
    return os.path.join(root, "cooldowns", f"{provider.lower()}.json")


def read_cooldown(
    provider: str = MINIMAX_COOLDOWN_PROVIDER,
    *,
    now=None,
    state_dir: str | None = None,
) -> dict | None:
    """The LIVE cooldown marker for ``provider``, else None.

    Expired or malformed markers are inert and removed best-effort: a corrupt
    state file must never block a rung (fail open on a busy host).
    """
    path = cooldown_path(provider, state_dir)
    marker = _load_cooldown(path)
    if marker is None:
        return None
    if _epoch(now) >= marker["expires_at"]:
        # Re-check under the lock: a writer may have replaced the expired
        # marker since we read it, and that fresh marker must survive.
        current = None
        with contextlib.suppress(OSError), _cooldown_lock(path):
            current = _load_cooldown(path)
            if current is not None and _epoch(now) >= current["expires_at"]:
                os.remove(path)
                current = None
        return current
    return marker


def _load_cooldown(path: str) -> dict | None:
    """The marker at ``path`` (live or expired), or None if absent/corrupt."""
    try:
        with open(path, encoding="utf-8") as fh:
            marker = json.load(fh)
        marker["expires_at"] = float(marker["expires_at"])
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return None
    return marker


@contextlib.contextmanager
def _cooldown_lock(path: str):
    """Exclusive flock serializing one marker's read-modify-write.

    Every zeroclaw slot on a host is its own process, so two slots hitting a
    429 together could both read the old marker and the shorter expiry could
    land last. flock is per open file description, so it also serializes
    threads that open the lock file separately.
    """
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(f"{path}.lock", "a", encoding="utf-8") as fh:
        fcntl.flock(fh, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(fh, fcntl.LOCK_UN)


def write_cooldown(
    model: str,
    *,
    reason: str = "",
    provider: str = MINIMAX_COOLDOWN_PROVIDER,
    ttl_secs: float = COOLDOWN_SECS,
    now=None,
    state_dir: str | None = None,
    cause: str = "rate_limit",
) -> dict:
    """Write (or extend) the marker atomically and return it.

    A still-live marker is only ever extended, never shortened: a second 429
    from another slot on the same host must not cut the hold-off short.
    """
    path = cooldown_path(provider, state_dir)
    now_epoch = _epoch(now)
    marker = {
        "provider": provider,
        "model": model or "",
        "created_at": now_epoch,
        "expires_at": now_epoch + ttl_secs,
        "reason": (reason or "")[:500],
        "cause": cause or "rate_limit",
    }
    with _cooldown_lock(path):
        # A marker written moments ago (from another slot's 429) still counts:
        # the attempt failed now, so the hold-off is measured from its own
        # expiry. Read and replace under one lock so no writer can shorten it.
        current = _load_cooldown(path)
        if current is not None and now_epoch < current["expires_at"]:
            marker["created_at"] = min(float(current.get("created_at", now_epoch)), now_epoch)
            marker["expires_at"] = max(current["expires_at"], marker["expires_at"])
            marker["model"] = current.get("model") or marker["model"]
        fd, tmp = tempfile.mkstemp(dir=os.path.dirname(path), prefix=".cooldown-", suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(marker, fh)
            os.replace(tmp, path)
        except BaseException:
            with contextlib.suppress(OSError):
                os.unlink(tmp)
            raise
    return marker


def rate_limited(text: str | None) -> bool:
    return bool(text) and bool(_RATE_LIMIT_RE.search(text))


# ---------------------------------------------------------------------------
# Cause-keyed provider health (2026-11-15, operator: "drastically reduce token waste").
# usage ledger 11-09..11-15: arcee glm-5.3 443/443 calls failed (HTTP 402), deepseek-v4-pro 19/19, mimo_flash 267/296,
# muse_contrib 770/964. Retrying a route that cannot answer buys a zero-diff attempt and burns a retry, so what a failed
# attempt WAS decides what happens next:
#   rate_limit  a short per-minute limit (Muse 150 RPM): wait it out on the SAME provider when the hold is short
#               (COOLDOWN_WAIT_MAX_SECS), else substitute as before (MiniMax's 60 min quota window is never waited);
#   window      the request exceeded the model's context window: the same payload fails again, so waiting cannot help;
#   server / transport / auth   the route is broken: after DEAD_CALLS straight failures with no success it is skipped
#               until DEAD_TTL_SECS has passed, then ONE attempt probes it (half-open); a success closes it.
# "other" (the job's own fault: no diff, review rejected) never marks a route dead.
CAUSE_RATE_LIMIT = "rate_limit"
CAUSE_WINDOW = "window"
CAUSE_SERVER = "server"
CAUSE_TRANSPORT = "transport"
CAUSE_AUTH = "auth"
CAUSE_OTHER = "other"
DEAD_CAUSES = frozenset({CAUSE_SERVER, CAUSE_TRANSPORT, CAUSE_AUTH})
_CAUSE_PATTERNS = (
    (
        CAUSE_AUTH,
        re.compile(
            r"\b40[123]\b|insufficient[_ ]credits|payment required|invalid api key|unauthori[sz]ed|forbidden",
            re.IGNORECASE,
        ),
    ),
    (
        CAUSE_WINDOW,
        re.compile(
            r"context (window|length)|exceeds the selected model|maximum context|prompt is too long|too many tokens",
            re.IGNORECASE,
        ),
    ),
    (CAUSE_RATE_LIMIT, _RATE_LIMIT_RE),
    (
        CAUSE_SERVER,
        re.compile(
            r"\b50[0234]\b|overloaded|service unavailable|bad gateway|internal server error|upstream",
            re.IGNORECASE,
        ),
    ),
    (
        CAUSE_TRANSPORT,
        re.compile(
            r"timed? ?out|connection (reset|refused|closed|aborted)|broken pipe|name resolution|unreachable|no response",
            re.IGNORECASE,
        ),
    ),
)
COOLDOWN_WAIT_MAX_SECS = float(os.environ.get("HIVE_WORKER_COOLDOWN_WAIT_MAX_SECS", "90"))
DEAD_CALLS = int(os.environ.get("HIVE_WORKER_ROUTE_DEAD_CALLS", "6"))
DEAD_TTL_SECS = float(os.environ.get("HIVE_WORKER_ROUTE_DEAD_TTL_SECS", str(15 * 60)))
_ROUTE_RING = 10
_cooldown_sleep = time.sleep
_ROUTE_PROVIDERS = (
    ("minimax", re.compile(r"^(minimax|flash$)", re.IGNORECASE)),
    ("muse", re.compile(r"^muse", re.IGNORECASE)),
    ("mimo", re.compile(r"^(mimo|xiaomi)", re.IGNORECASE)),
    ("deepseek", re.compile(r"^deepseek", re.IGNORECASE)),
    ("arcee", re.compile(r"^(arcee|zai-org)", re.IGNORECASE)),
)


def classify_error_cause(text: str | None) -> str:
    """What kind of failure ``text`` (zoder's error / stderr tail) describes; ``other`` is the job's own fault."""
    if not text:
        return CAUSE_OTHER
    sample = text[-20000:]
    for cause, pattern in _CAUSE_PATTERNS:
        if pattern.search(sample):
            return cause
    return CAUSE_OTHER


def route_provider(agent: str | None) -> str | None:
    """Provider family of a zoder agent alias or model id (None for the local coder and unknown names)."""
    name = (agent or "").strip()
    for provider, pattern in _ROUTE_PROVIDERS:
        if pattern.match(name):
            return provider
    return None


def await_cooldown(marker: dict | None, *, now=None) -> bool:
    """Sleep out a SHORT rate-limit cooldown so the attempt stays on its provider; True when it waited.

    Only the ``rate_limit`` cause waits (a marker without a cause is a rate limit, the only thing that wrote one before),
    and only when the remaining hold is within COOLDOWN_WAIT_MAX_SECS: MiniMax's 60 minute quota window is substituted
    exactly as before. Bounded, so a slot never stalls longer than that.
    """
    if not marker:
        return False
    if (marker.get("cause") or CAUSE_RATE_LIMIT) != CAUSE_RATE_LIMIT:
        return False
    try:
        remaining = float(marker["expires_at"]) - _epoch(now)
    except (KeyError, TypeError, ValueError):
        return False  # a malformed marker is no hold at all
    if remaining <= 0 or remaining > COOLDOWN_WAIT_MAX_SECS:
        return False
    if getattr(_execution_local, "execution", None) is None:
        _cooldown_sleep(remaining)
    else:
        end = time.monotonic() + remaining
        while remaining > 0:
            _check_claim()
            _cooldown_sleep(min(1, remaining))
            remaining = end - time.monotonic()
        _check_claim()
    return True


def _route_path(provider: str, state_dir: str | None = None) -> str:
    root = state_dir if state_dir is not None else worker_state_dir()
    return os.path.join(root, "routes", f"{provider.lower()}.json")


def _load_route(path: str) -> list:
    try:
        with open(path, encoding="utf-8") as fh:
            ring = json.load(fh)
        return [e for e in ring if isinstance(e, dict) and "ts" in e and "ok" in e] if isinstance(ring, list) else []
    except (OSError, ValueError):
        return []


def record_route_outcome(provider: str, ok: bool, cause: str = "", *, now=None, state_dir: str | None = None) -> None:
    """Append one attempt to the provider's ring of recent outcomes (host-local; best effort, never raises)."""
    path = _route_path(provider, state_dir)
    try:
        with _cooldown_lock(path):
            ring = _load_route(path)
            ring.append({"ts": _epoch(now), "ok": bool(ok), "cause": "" if ok else (cause or CAUSE_OTHER)})
            ring = ring[-_ROUTE_RING:]
            fd, tmp = tempfile.mkstemp(dir=os.path.dirname(path), prefix=".route-", suffix=".tmp")
            try:
                with os.fdopen(fd, "w", encoding="utf-8") as fh:
                    json.dump(ring, fh)
                os.replace(tmp, path)
            except BaseException:
                with contextlib.suppress(OSError):
                    os.unlink(tmp)
                raise
    except OSError:
        pass


def route_dead(provider: str, *, now=None, state_dir: str | None = None) -> dict | None:
    """Evidence that ``provider`` cannot answer right now, else None.

    Dead = the last DEAD_CALLS recorded attempts all failed with a server / transport / auth cause and the newest one
    is younger than DEAD_TTL_SECS. After the TTL the route is half-open: it is offered again, and that attempt's
    outcome either clears the streak (success) or renews it (another failure). An unreadable ring means alive.
    """
    ring = _load_route(_route_path(provider, state_dir))
    if len(ring) < DEAD_CALLS:
        return None
    last = ring[-DEAD_CALLS:]
    if any(e["ok"] or e.get("cause") not in DEAD_CAUSES for e in last):
        return None
    newest = max(float(e["ts"]) for e in last)
    if _epoch(now) - newest >= DEAD_TTL_SECS:
        return None
    return {
        "provider": provider,
        "failures": len(last),
        "causes": sorted({e["cause"] for e in last}),
        "retry_after": newest + DEAD_TTL_SECS,
    }


def loop_limit_models(stdout: str | None, model_re=_MINIMAX_MODEL_RE, *, nested: bool = False) -> list[str]:
    """Models matching ``model_re`` (MiniMax by default) whose zoder JSON record shows a rate-limit/quota error.

    Reads only the loop's last JSON verdict (the same record
    ``parse_loop_models`` uses) and looks for a rate-limit line in its error
    fields; an ``author_model`` / reviewer ``model`` starting with ``MiniMax``
    names the model to hold off. Empty when the run was not MiniMax-walled.
    """
    if not stdout:
        return []
    record = None
    loop_shaped = None
    for line in stdout.splitlines():
        line = line.strip()
        if not line.startswith("{") or len(line) > _MAX_JSON_LINE:
            continue
        try:
            candidate = json.loads(line)
        except (ValueError, RecursionError):
            continue
        if isinstance(candidate, dict) and _first_model(candidate):
            record = candidate  # keep the LAST record: the final verdict wins
        if isinstance(candidate, dict) and _loop_iterations(candidate):
            loop_shaped = candidate
    models = []
    if nested and loop_shaped is not None:
        # The loop's final record carries the author per ITERATION (author_model / author_error), with no top-level
        # model: the 2026-11-15 Muse failures were only visible there.
        for entry in _loop_iterations(loop_shaped):
            if not isinstance(entry, dict):
                continue
            author = entry.get("author_model")
            if isinstance(author, str) and model_re.match(author.strip()) and _record_limited(entry):
                models.append(author.strip())
    if record is None:
        return list(dict.fromkeys(models))
    author = _first_model(record)
    if author and model_re.match(author) and _record_limited(record):
        models.append(author)
    for key in _REVIEWER_CONTAINERS:
        entries = record.get(key)
        if isinstance(entries, (dict, str)):
            entries = [entries]
        if not isinstance(entries, list):
            continue
        for entry in entries:
            model = _first_model(entry) if isinstance(entry, dict) else entry
            if (
                isinstance(model, str)
                and model_re.match(model.strip())
                and _record_limited(entry if isinstance(entry, dict) else {})
            ):
                models.append(model.strip())
    return list(dict.fromkeys(models))


def _record_limited(record: dict) -> bool:
    """The record (or one reviewer entry) carries a rate-limit/quota message."""
    return any(rate_limited(record[field]) for field in _LIMIT_FIELDS if isinstance(record.get(field), str))


def detect_minimax_limit(
    stdout: str | None,
    launched_agent: str | None = None,
    raw_output: str | None = None,
) -> str | None:
    """Model to cool down when this run hit a MiniMax rate-limit/quota, else None.

    Two signals: the loop JSON names a MiniMax model with a rate-limit error;
    or a MiniMax route was launched and the output carries a rate-limit line.
    """
    models = loop_limit_models(stdout)
    if models:
        return models[0]
    # Any MiniMax route: the minimax/minimax_flash aliases and explicit pins
    # such as minimax.M3 or MiniMax-M3 all reach the walled Token Plan.
    if (
        launched_agent
        and _MINIMAX_PIN_RE.match(launched_agent)
        and rate_limited(raw_output if raw_output is not None else stdout)
    ):
        return "MiniMax"
    return None


def detect_muse_limit(
    stdout: str | None,
    launched_agent: str | None = None,
    raw_output: str | None = None,
) -> str | None:
    """Model to cool down when this run hit a Muse rate limit, else None (same two signals as MiniMax)."""
    models = loop_limit_models(stdout, _MUSE_MODEL_RE, nested=True)
    if models:
        return models[0]
    if (
        launched_agent
        and _MUSE_PIN_RE.match(launched_agent)
        and rate_limited(raw_output if raw_output is not None else stdout)
    ):
        return "Muse"
    return None


def provider_limit(
    stdout: str | None,
    launched_agent: str | None = None,
    raw_output: str | None = None,
) -> tuple[str, str] | None:
    """``(provider, model)`` whose rate limit this run hit, else None. MiniMax is checked first."""
    model = detect_minimax_limit(stdout, launched_agent, raw_output)
    if model:
        return MINIMAX_COOLDOWN_PROVIDER, model
    model = detect_muse_limit(stdout, launched_agent, raw_output)
    if model:
        return MUSE_COOLDOWN_PROVIDER, model
    return None


def muse_cooldown_active(now=None) -> dict | None:
    """The live Muse cooldown marker, if any."""
    return read_cooldown(MUSE_COOLDOWN_PROVIDER, now=now)


def cooldown_active(now=None) -> dict | None:
    """The live MiniMax cooldown marker, if any (see escalation_agent)."""
    return read_cooldown(MINIMAX_COOLDOWN_PROVIDER, now=now)


#: ENGINE GATE (live 2026-11-03, ACHILLES): the host's shared zeroclaw daemon
#: answered every ``session/new`` with "Session limit reached (code -32001)"
#: (abandoned sessions are never freed). Each claimed job then "ran" in under a
#: second with zero tool calls, delivered nothing, and was misreported as
#: reviewer_unavailable -- so the host drained the queue one failed job per
#: second. The engine fault is the HOST's, not the job's: the worker records it
#: and every slot on the host stops claiming for ``ENGINE_COOLDOWN_SECS``.
ENGINE_COOLDOWN_PROVIDER = "zeroclaw-engine"
ENGINE_COOLDOWN_SECS = float(os.environ.get("HIVE_WORKER_ENGINE_COOLDOWN_SECS", str(10 * 60)))
_ENGINE_UNAVAILABLE_RE = re.compile(r"session/new[^\n]{0,80}Session limit reached[^\n]{0,40}", re.IGNORECASE)


def detect_engine_unavailable(raw_output: str | None) -> str:
    """The engine-fault line when this run's engine refused to open a session, else ""."""
    match = _ENGINE_UNAVAILABLE_RE.search(raw_output or "")
    return match.group(0).strip()[:300] if match else ""


def engine_hold(now=None) -> str:
    """Why this host's engine is held (a live engine cooldown), or "" when it may claim."""
    marker = read_cooldown(ENGINE_COOLDOWN_PROVIDER, now=now)
    if not marker:
        return ""
    return f"{marker.get('reason') or 'engine unavailable'} (until {_iso_utc(marker['expires_at'])})"


def report_engine_unavailable(job_id: str, line: str, result: dict, *, now=None) -> dict:
    """Arm the host-wide engine hold and return the result fields that explain it."""
    marker = write_cooldown(
        "zeroclaw",
        reason=f"job {job_id}: {line}",
        provider=ENGINE_COOLDOWN_PROVIDER,
        ttl_secs=ENGINE_COOLDOWN_SECS,
        now=now,
    )
    # Called only for a run that delivered nothing: the author never ran, so
    # this is neither a reviewer outage nor the job's work.
    prior = str(result.get("error") or "").strip()
    return {
        "engine_unavailable": {**marker, "expires_at_iso": _iso_utc(marker["expires_at"])},
        "failure_reason": "engine_unavailable",
        "error": _cap_text(
            f"engine_unavailable: the host's zeroclaw daemon refused a session ({line}); "
            f"this host claims nothing until {_iso_utc(marker['expires_at'])}" + (f" | {prior}" if prior else "")
        ),
    }


# ZODER ROUTE COOLDOWN (2026-11-18): the shared zoder daemon being down is a
# HOST fault, not the job's. The preflight (below) detects it before a wasted
# agent loop; if one bounded reconnect attempt cannot bring the route back, the
# job is handed back to the queue -- not failed, not counted against its retry
# budget -- and this host's zoder route is cooled for a few minutes so the claim
# loop stops taking jobs it cannot run.
ZODER_DAEMON_COOLDOWN_PROVIDER = "zoder-daemon"
ZODER_DAEMON_COOLDOWN_SECS = float(os.environ.get("HIVE_WORKER_ZODER_DAEMON_COOLDOWN_SECS", "300"))
# The one reconnect pass: probe immediately, then every 2 s up to this total.
ZODER_DAEMON_RECONNECT_WAIT_SECS = float(os.environ.get("HIVE_WORKER_ZODER_DAEMON_RECONNECT_SECS", "10"))


def zoder_route_hold(now=None) -> dict | None:
    """The live host-wide zoder-route cooldown marker, or None when clear."""
    return read_cooldown(ZODER_DAEMON_COOLDOWN_PROVIDER, now=now)


def arm_zoder_route_cooldown(error: str, *, now=None) -> dict:
    """Write the host-wide marker that bars this host from claiming zoder jobs."""
    return write_cooldown(
        "zeroclaw",
        reason=str(error or "")[:400],
        provider=ZODER_DAEMON_COOLDOWN_PROVIDER,
        ttl_secs=ZODER_DAEMON_COOLDOWN_SECS,
        now=now,
    )


def release_zoder_job(job_id: str, error: str, *, now=None) -> bool:
    """Release a claimed job back to the queue without failing it or burning its
    retry budget (the daemon is a host fault, not job work).

    One ``claimed -> queued`` transition carries the reason plus the live
    cooldown expiry, so the bus row (and the doctor) sees this attempt was a
    host-engine artefact. The caller must not patch a terminal status after
    this.
    """
    marker = zoder_route_hold(now=now)
    expires_at = float(marker.get("expires_at") or 0.0) if isinstance(marker, dict) else 0.0
    return release_without_retry(
        job_id,
        {
            "failure_reason": "daemon_lost",
            "error": _cap_text(f"daemon_lost: {error}"),
            "review_iterations": 0,
            "zoder_route_unavailable_until": _iso_utc(expires_at) if expires_at else None,
        },
        f"daemon_unavailable:{AGENT_HOST}",
    )


# Escalation ladder (operator 2026-10-03, reordered 2026-10-16 per
# ~/.claude/rules/orchestration-routing-20261014.md): a retried job moves up a
# rung instead of re-running the same model. Before this, every slot was pinned
# to `coder`, so a job the local coder could not do failed on every attempt with
# "loop ended unresolved" and zero edits. Rung = the job's retry_count.
#   coder   -> local TYDEUS coder (qwen38) / the host's HIVE_ZODER_AGENT
#   flash   -> MiniMax-M3.1-Flash, balanced with the funded DeepSeek account
#              off-peak (DeepSeek before MiniMax-M3, never mid-peak)
#   minimax -> MiniMax-M3
# The local rung stays first: a suitable fix is cheapest on TYDEUS. Everything
# after it is the policy's cloud order -- Flash/DeepSeek ahead of M3, never
# Claude/Anthropic, no paid frontier reseller, no retired :4100 route.
# A job may start on a given rung with the capability `route:<alias>`.
ZODER_LADDER = [
    rung.strip() for rung in os.environ.get("HIVE_ZODER_LADDER", "coder,flash,minimax").split(",") if rung.strip()
]


def deepseek_peak(now_utc=None) -> bool:
    """DeepSeek bills 2x 01:00-04:00 and 06:00-10:00 UTC, Mon-Fri (UTC weekday)."""
    now_utc = now_utc or time.gmtime()
    if now_utc.tm_wday >= 5:
        return False
    return 1 <= now_utc.tm_hour < 4 or 6 <= now_utc.tm_hour < 10


# The ladder rungs whose MiniMax side the engine dispatches itself (the flash
# rung's is the separate minimax_flash alias), plus any explicit `route:` pin
# that names MiniMax at all (`route:minimax`, `route:minimax_flash`, or a model
# string such as `route:minimax.M3`).
_MINIMAX_PIN_RE = re.compile(r"^minimax", re.IGNORECASE)
MINIMAX_RUNGS = frozenset({"flash", "minimax", "minimax_flash"})
SUBSTITUTE_REMOTE = "deepseek"
SUBSTITUTE_LOCAL = "coder"


def minimax_substitute(now_utc=None) -> str:
    """Rung to use while MiniMax is cooled down.

    DeepSeek off-peak (the funded account is 1x there); during DeepSeek's
    2x peak window the Xiaomi MiMo flash alternate when this host has it
    (see mimo_alternate_available), else the local coder, so a cooled job
    never spends peak DeepSeek money on a rung that is not the top of the
    ladder.
    """
    if not deepseek_peak(now_utc):
        return SUBSTITUTE_REMOTE
    return MIMO_AGENT if mimo_alternate_available() else SUBSTITUTE_LOCAL


# ---------------------------------------------------------------------------
# Xiaomi MiMo flash alternate (operator 2026-10-26: "Go with your
# recommendations"). mimo-v2.6-flash is a cheap-tier ALTERNATE, ranked BELOW
# DeepSeek flash off-peak and MiniMax-M3.1-Flash (it matched deepseek-flash on
# review and coding in the 2026-10-26 benchmark but was 3-4x slower on large
# prompts). It is used only when neither preferred cheap route is usable:
#   * MiniMax is cooled down (quota-walled) AND DeepSeek is in its peak window
#     -> minimax_substitute() returns mimo_flash instead of the local coder;
#   * the flash rung would go to MiniMax-M3.1-Flash during DeepSeek's peak
#     while the MiniMax 5-hour window is below MINIMAX_LOW_PCT -> mimo_flash.
# Nothing else changes: the ladder order, the flash balance, the off-peak
# DeepSeek substitution and every reviewer are untouched. mimo-v2.6-pro has no
# automatic placement. The rung exists only on a host whose live zoder config
# carries the mimo_flash agent with a key (FleetOps deploy.py installs the key
# on STUDIO, ACHILLES, CERBERUS and MINOS only); everywhere else the old
# behaviour holds. MiMo is never an author route for strict rescue jobs and
# never a reviewer (see review_model / codex_review_model).
MIMO_AGENT = "mimo_flash"
MIMO_MODEL = "mimo-v2.6-flash"
_MIMO_RE = re.compile(r"(^|[/._-])mimo([._-]|$)", re.IGNORECASE)
MINIMAX_LOW_PCT = float(os.environ.get("HIVE_MINIMAX_LOW_PCT", "25"))
MINIMAX_QUOTA_URL = "https://api.minimax.io/v1/coding_plan/remains"
MINIMAX_QUOTA_TTL = 600.0
MINIMAX_QUOTA_ERROR_TTL = 120.0
_mimo_cache: dict = {}


def is_mimo_model(name: str) -> bool:
    """True for a Xiaomi MiMo model id or agent alias (mimo_flash, mimo-v2.6-pro)."""
    return bool(_MIMO_RE.search((name or "").strip()))


def _live_zoder_config() -> dict | None:
    path = ZODER_CONFIG_PATH
    try:
        mtime = os.stat(path).st_mtime
    except OSError:
        return None
    cached = _mimo_cache.get("config")
    if cached and cached[0] == (path, mtime):
        return cached[1]
    if tomllib is None:
        return None
    try:
        with open(path, "rb") as fh:
            config = tomllib.load(fh)
    except (OSError, ValueError):
        config = None
    _mimo_cache["config"] = ((path, mtime), config)
    return config


def mimo_alternate_available() -> bool:
    """The host's live zoder config routes agent mimo_flash to mimo-v2.6-flash
    with a non-empty key. False on any read or shape problem (fail closed: the
    pre-MiMo behaviour)."""
    config = _live_zoder_config()
    if not isinstance(config, dict):
        return False
    agent = (config.get("agents") or {}).get(MIMO_AGENT) or {}
    ref = str(agent.get("model_provider") or "")
    if agent.get("enabled") is False or not ref.startswith("custom."):
        return False
    profile = (((config.get("providers") or {}).get("models") or {}).get("custom") or {}).get(
        ref.split(".", 1)[1]
    ) or {}
    key = str(profile.get("api_key") or "").strip()
    return profile.get("model") == MIMO_MODEL and bool(key) and not key.startswith("__")


def _minimax_quota_key() -> str:
    config = _live_zoder_config() or {}
    custom = ((config.get("providers") or {}).get("models") or {}).get("custom") or {}
    for alias in ("minimax_flash", "minimax"):
        key = str((custom.get(alias) or {}).get("api_key") or "").strip()
        if key and not key.startswith("__"):
            return key
    return ""


def _fetch_minimax_remains() -> dict | None:
    """The Token Plan's remaining percentages, or None (unknown).

    ``{"interval": 5-hour %, "weekly": weekly %, "weekly_reset": epoch or None}`` from the same
    ``/v1/coding_plan/remains`` endpoint minimax-quota.py and the PYTHIA usage log read.
    """
    key = _minimax_quota_key()
    if not key:
        return None
    req = urllib.request.Request(MINIMAX_QUOTA_URL, headers={"authorization": "Bearer " + key})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            body = json.loads(resp.read())
    except (urllib.error.URLError, OSError, ValueError):
        return None
    if not isinstance(body, dict) or (body.get("base_resp") or {}).get("status_code") != 0:
        return None
    rows = body.get("model_remains") or []
    if not rows or not isinstance(rows[0], dict):
        return None
    interval = rows[0].get("current_interval_remaining_percent")
    weekly = rows[0].get("current_weekly_remaining_percent")
    if not isinstance(interval, (int, float)):
        return None
    reset = rows[0].get("weekly_end_time")
    return {
        "interval": float(interval),
        # a missing weekly figure keeps the 5-hour reading usable (minimax_window_low); the budget then has no data
        "weekly": float(weekly) if isinstance(weekly, (int, float)) else None,
        "weekly_reset": float(reset) / 1000.0 if isinstance(reset, (int, float)) else None,
    }


def _fetch_minimax_interval_pct() -> float | None:
    """MiniMax Token Plan 5-hour window remaining percent, or None (unknown)."""
    remains = _fetch_minimax_remains()
    return remains["interval"] if remains else None


def minimax_window_low(now=None) -> bool:
    """True when the MiniMax 5-hour window is below MINIMAX_LOW_PCT.

    Cached per process for MINIMAX_QUOTA_TTL (MINIMAX_QUOTA_ERROR_TTL after a
    failed read). Unknown counts as NOT low, so a quota endpoint outage keeps
    the pre-MiMo behaviour.
    """
    at = _epoch(now)
    cached = _mimo_cache.get("quota")
    if cached and at - cached[0] < (MINIMAX_QUOTA_TTL if cached[1] is not None else MINIMAX_QUOTA_ERROR_TTL):
        pct = cached[1]
    else:
        pct = _fetch_minimax_interval_pct()
        _mimo_cache["quota"] = (at, pct)
    return pct is not None and pct < MINIMAX_LOW_PCT


# ---------------------------------------------------------------------------
# MiniMax authoring budget (operator 2026-11-07: "limit its slots and track its
# usage ... Needs to be reserved as reviewer", "base this on prior consumption
# behavior"). Before a ladder rung or route pin sends an AUTHORING attempt to
# MiniMax, the worker reads the Token Plan (same endpoint as minimax-quota.py,
# cached MINIMAX_QUOTA_TTL), appends the sample to a host-local history
# (``<state dir>/minimax-usage.jsonl``, last MINIMAX_HISTORY_H hours) and asks
# hive.core.minimax_budget for a verdict: trailing burn over the sustainable
# rate, or the 30/25/10 % fallback thresholds, means no MiniMax authoring and
# the attempt goes to minimax_substitute() (DeepSeek off-peak, else MiMo flash
# or the local coder). An unreadable quota keeps the old behaviour (the 429
# cooldown still covers a walled plan). Reviews do not pass through here.
# HIVE_MINIMAX_AUTHOR_GATE=0 switches it off.
MINIMAX_HISTORY_FILE = "minimax-usage.jsonl"
MINIMAX_HISTORY_H = 48.0


def _minimax_history_path() -> str:
    return os.path.join(worker_state_dir(), MINIMAX_HISTORY_FILE)


def _record_minimax_sample(remains: dict | None, at: float) -> list[dict]:
    """Append this reading (when there is one) and return the history's usable samples, oldest first."""
    try:
        from hive.core import minimax_budget
    except ImportError:  # an old hive package on this host: no budget, no gate
        return []
    path = _minimax_history_path()
    lines: list[str] = []
    try:
        with open(path, encoding="utf-8", errors="replace") as fh:
            lines = fh.read().splitlines()
    except (OSError, ValueError):  # unreadable or corrupt history: start over, never raise into the ladder
        lines = []
    if remains and remains.get("weekly") is None:
        remains = None  # no weekly figure: nothing the budget can use
    if remains:
        reset = remains.get("weekly_reset")
        lines.append(
            json.dumps(
                {
                    "ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(at)),
                    "state": "ok",
                    "interval_remaining_pct": remains["interval"],
                    "weekly_remaining_pct": remains["weekly"],
                    "weekly_reset": time.strftime("%Y-%m-%dT%H:%MZ", time.gmtime(reset)) if reset else None,
                }
            )
        )
    samples = [s for s in minimax_budget.parse_samples(lines) if at - s["ts"] <= MINIMAX_HISTORY_H * 3600]
    if remains:
        keep = [
            ln
            for ln in lines
            if (minimax_budget.parse_samples([ln]) or [{"ts": 0}])[0]["ts"] >= at - MINIMAX_HISTORY_H * 3600
        ]
        try:
            os.makedirs(os.path.dirname(path), exist_ok=True)
            tmp = f"{path}.{os.getpid()}.tmp"
            with open(tmp, "w", encoding="utf-8") as fh:
                fh.write("\n".join(keep) + "\n")
            os.replace(tmp, path)
        except OSError:
            pass
    return samples


def minimax_author_verdict(now=None) -> dict | None:
    """The budget verdict for a MiniMax authoring attempt, or None when the quota is unknown."""
    at = _epoch(now)
    cached = _mimo_cache.get("budget")
    if cached and at - cached[0] < (MINIMAX_QUOTA_TTL if cached[1] is not None else MINIMAX_QUOTA_ERROR_TTL):
        return cached[1]
    remains = _fetch_minimax_remains()
    samples = _record_minimax_sample(remains, at)
    result = None
    if remains and remains.get("weekly") is not None and samples:
        from hive.core import minimax_budget

        result = minimax_budget.verdict(samples, at)
    _mimo_cache["budget"] = (at, result)
    return result


def minimax_author_hold(now=None) -> str:
    """Why MiniMax may not author right now ("" = it may)."""
    if os.environ.get("HIVE_MINIMAX_AUTHOR_GATE", "1").strip() == "0":
        return ""
    verdict = minimax_author_verdict(now)
    if not verdict or verdict.get("authoring", True):
        return ""
    return f"MiniMax budget {verdict.get('state')}: {verdict.get('reason')}"


def _iso_utc(epoch: float) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(epoch))


# preferred_models -> starting rung (the bus returns the submitter's ranked
# list on every claim). Only these exact names route; anything else -- Claude,
# a paid reseller, an EIH-hosted closed model, a typo -- is ignored, never
# guessed at. A provider prefix is accepted only for a verified fleet provider
# serving that same rung, so `nvidia/...` (EIH) or `siliconflow/...` never
# maps to the DeepSeek rung.
_PREFERRED_MODEL_RUNGS = {
    "coder": "coder",
    "qwen38": "coder",
    "flash": "flash",
    "deepseek": "deepseek",
    "deepseek-flash": "deepseek",
    "minimax_flash": "minimax_flash",
    "minimax": "minimax",
    "minimax-m3": "minimax",
    "qwen3.8-flash": "alibaba_flash",
    "qwen3.8-max": "alibaba_max",
    "qwen4-max": "alibaba_max",
    "qwen4-max-preview": "alibaba_max_preview",
}
_PREFERRED_FLASH_RE = re.compile(r"^minimax-m3\.1-flash(-preview)?$")
# Fleet zoder provider ids (config.fleet.toml / config.toml) -> the only rung
# that provider may serve. deepseek-direct is api.deepseek.com; the MiniMax ids
# are api.minimax.io. A prefix must name one of these AND agree with the model.
_DIRECT_PROVIDER_RUNGS = {
    "tydeus-coder": "coder",
    "custom.coder": "coder",
    "deepseek-direct": "deepseek",
    "custom.deepseek": "deepseek",
    "minimax-m3": "minimax",
    "custom.minimax": "minimax",
    "minimax-flash": "minimax_flash",
    "custom.minimax_flash": "minimax_flash",
    "alibaba-plan": {"alibaba_flash", "alibaba_max", "alibaba_max_preview"},
    "custom.alibaba_plan_qwen3_8_flash": "alibaba_flash",
    "custom.alibaba_plan_qwen3_8_max": "alibaba_max",
    "custom.alibaba_plan_qwen4_max": "alibaba_max",
    "custom.alibaba_plan_qwen4_max_preview": "alibaba_max_preview",
}


def preferred_model_rung(job: dict) -> str:
    """The ladder rung named by the job's first routable preferred model, or ""."""
    models = job.get("preferred_models") or []
    if isinstance(models, str):
        models = [models]
    if not isinstance(models, (list, tuple)):
        return ""
    for raw in models:
        if not isinstance(raw, str) or not raw.strip() or forbidden_model(raw):
            continue
        name = raw.strip().lower()
        prefix = None
        if "/" in name:
            prefix, name = name.split("/", 1)
            if prefix not in _DIRECT_PROVIDER_RUNGS:
                continue
        rung = _PREFERRED_MODEL_RUNGS.get(name)
        if rung is None and _PREFERRED_FLASH_RE.match(name):
            rung = "minimax_flash"
        if rung and prefix is not None:
            allowed = _DIRECT_PROVIDER_RUNGS[prefix]
            if rung not in (allowed if isinstance(allowed, set) else {allowed}):
                continue
        if rung:
            return rung
    return ""


def _is_alibaba_plan_route(route: str) -> bool:
    return alibaba_plan.plan_alias(route) or (
        bool(route) and alibaba_plan.plan_route_in_config(route, _live_zoder_config())
    )


class PlanLeaseLost(Exception):
    pass


def _release_alibaba_launch():
    lease = getattr(_execution_local, "alibaba_lease", None)
    if lease is not None:
        _execution_local.alibaba_lease = None
        lease.release()


def _drop_alibaba_reservation(job):
    job_id = job.get("id")
    if not job_id:
        return
    claimed = job.get("claimed_resources")
    if (
        (isinstance(claimed, dict) and claimed.get("provider") == alibaba_plan.PROVIDER)
        or claim_provider(job.get("claimed_model"), job.get("claimed_provider")) == alibaba_plan.PROVIDER
        or preferred_model_rung(job) in alibaba_plan.RUNGS
    ):
        alibaba_plan.post(f"/jobs/{job_id}/drop-alibaba-reservation", actor=_urn)


def _alibaba_quota_response(output, *, author_plan=True, reviewer_plan=True):
    # Attribute errors to the phase that used the plan. The loop also echoes
    # task text and can report a failure from an unrelated provider.
    def reported(value, *, review=False):
        if isinstance(value, list):
            return any(reported(entry, review=review) for entry in value)
        if not isinstance(value, dict):
            return False
        fields = []
        if author_plan and not review:
            fields.append("author_error")
        if reviewer_plan:
            fields.append("reviewer_error")
            if review:
                fields.append("error")
        if any(alibaba_plan.cooling_response(value.get(key)) for key in fields):
            return True
        return reported(value.get("iterations")) or any(
            reported(value.get(key), review=True) for key in _REVIEWER_CONTAINERS
        )

    for line in (output or "").splitlines():
        if line.startswith("{") and len(line) <= _MAX_JSON_LINE:
            try:
                if reported(json.loads(line)):
                    return True
            except (ValueError, RecursionError):
                pass
        elif re.match(r"^\s*(?:error:|\[error\])", line, re.I):
            if (
                (author_plan or reviewer_plan)
                and alibaba_plan.cooling_response(line)
                and re.search(r"alibaba|dashscope|token.plan", line, re.I)
            ):
                return True
    return False


def _report_alibaba_cooling(lease, output, *, author, reviewer):
    if _alibaba_quota_response(
        output, author_plan=_is_alibaba_plan_route(author),
        reviewer_plan=_is_alibaba_plan_route(reviewer),
    ):
        return bool(lease.cool())
    return False


def _alibaba_launch_routes(job, attempt, author, reviewer):
    """Reserve the plan immediately before preparing the driver launch."""
    if not author or not reviewer:
        profile = (_live_zoder_config() or {}).get("profile") or {}
        if not author:
            for default in (profile.get("default_provider"), profile.get("primary_model")):
                if _is_alibaba_plan_route(default):
                    author = default
                    break
        if not reviewer and _is_alibaba_plan_route(profile.get("reviewer_model")):
            reviewer = profile["reviewer_model"]
    if not (_is_alibaba_plan_route(author) or _is_alibaba_plan_route(reviewer)):
        return author, reviewer, None
    lease = alibaba_plan.Lease.acquire(job_id=job["id"], actor=_urn, host=AGENT_HOST)
    if lease is not None:
        return author, reviewer, lease
    if _is_alibaba_plan_route(author):
        author = _skip_dead_route(_escalation_agent(attempt, skip_plan=True), attempt)
        if not author or _is_alibaba_plan_route(author):
            author = "coder" if not _is_alibaba_plan_route("coder") else None
    if _is_alibaba_plan_route(reviewer):
        reviewer = next(
            (route for route in (*reviewer.split(","), ZODER_REVIEWER_ALT, "qwen38", "coder")
             if route and not _is_alibaba_plan_route(route)), None
        )
        if reviewer is None:
            return None, None, None
    return author, reviewer, None


def _alibaba_rung_available(rung: str) -> bool:
    """Require the actual agent, provider and plan key on this host."""
    config = _live_zoder_config() or {}
    agent = (config.get("agents") or {}).get(rung) or {}
    ref = agent.get("model_provider")
    if agent.get("enabled") is False or not isinstance(ref, str) or not ref.startswith("custom.alibaba_plan_"):
        return False
    profile = _provider_table(config, ref) or {}
    key = str(profile.get("api_key") or "").strip()
    return bool(profile.get("model") and key and not key.startswith("__"))


def _muse_rung_available(rung: str) -> bool:
    """True when this host carries the Muse rung's agent and provider entry.

    A Muse rung (`muse`, `muse_contrib`) without the `muse*` provider entry is
    unavailable: falling through to the next rung is correct, and launching it
    anyway buys a zero-diff failure (the 2026-11-15 contributor-route incident
    was 28 authors burning rounds on a route that could not answer).

    The provider entry is read straight from the parsed config (TOML nests
    ``custom.muse_contrib`` under ``providers.models.custom``), never through
    the module-level ``_provider_table`` wrapper: an absent entry or an
    unreadable table means the rung is unavailable, not that resolution
    failed -- a raised lookup here escaped to ``run_job`` and marked the job
    failed instead of falling through."""
    if rung not in MUSE_RUNGS:
        return True
    config = _live_zoder_config() or {}
    agent = (config.get("agents") or {}).get(rung) or {}
    ref = agent.get("model_provider")
    if agent.get("enabled") is False or not isinstance(ref, str) or not ref.startswith("custom."):
        return False
    providers = config.get("providers") if isinstance(config, dict) else None
    models = providers.get("models") if isinstance(providers, dict) else None
    if not isinstance(models, dict):
        return False
    entry = models.get(ref)
    if not isinstance(entry, dict):
        entry = ((models.get("custom") or {}).get(ref.split(".", 1)[1]) if "." in ref else None) or {}
    return bool(entry.get("model"))


def _rung_available(rung: str) -> bool:
    """Whether `rung` can be served on this host; only configured providers are checked.

    Alibaba plan rungs need their plan key, Muse rungs need their provider
    entry; every other rung (coder, flash, minimax, deepseek, mimo) is served
    by the local engine regardless of these provider tables."""
    if rung in {"alibaba_flash", "alibaba_max", "alibaba_max_preview"}:
        return _alibaba_rung_available(rung)
    if rung in MUSE_RUNGS:
        return _muse_rung_available(rung)
    return True


def _skip_dead_route(agent: str, job: dict, now_utc=None) -> str | None:
    """``agent``, or the first substitute whose provider is neither dead nor cooled when ``agent``'s route is dead.

    Substitutes in order: DeepSeek (off-peak only), the MiMo alternate when this host has it, the local coder. When
    no candidate is available, return None to defer placement.
    """
    provider = route_provider(agent)
    dead = route_dead(provider, now=now_utc) if provider else None
    if not dead:
        return agent
    candidates = []
    if not deepseek_peak(now_utc):
        candidates.append(SUBSTITUTE_REMOTE)
    if mimo_alternate_available():
        candidates.append(MIMO_AGENT)
    candidates.append(ZODER_AGENT if ZODER_AGENT else SUBSTITUTE_LOCAL)
    for candidate in candidates:
        cand_provider = route_provider(candidate)
        if cand_provider == provider:
            continue
        if cand_provider and (route_dead(cand_provider, now=now_utc) or read_cooldown(cand_provider, now=now_utc)):
            continue
        print(
            f"[hive-worker:{WORKER_KIND}] job {job.get('id', '')}: route {agent} held off "
            f"({provider} failed {dead['failures']} attempts in a row: {','.join(dead['causes'])}; "
            f"next probe after {_iso_utc(dead['retry_after'])}) -> {candidate}",
            flush=True,
        )
        return candidate
    return None


def escalation_agent(job: dict, now_utc=None) -> str | None:
    """Escalation agent for this attempt, with a dead provider route skipped (see _skip_dead_route)."""
    return _skip_dead_route(_escalation_agent(job, now_utc), job, now_utc)


def _job_complexity_tier(job: dict) -> str:
    """The job's EFFECTIVE complexity tier: the submitter's declared one, raised (never lowered) by the diff.

    The submitter declares a tier (``complexity_tier`` on the job row, set from
    POST /v1/jobs); the delivered diff is recomputed into a tier as well
    (``hive.cp.complexity``). The rule is the module's: the later
    diff-based recomputation may RAISE the tier, never lower it -- so a heavy
    job that turned out small still routes as heavy.
    """
    import json

    from hive.cp import complexity as _complexity

    declared = str(job.get("complexity_tier") or job.get("complexity") or "").strip().lower()
    computed = None
    result = job.get("result") or {}
    if isinstance(result, str):
        try:
            result = json.loads(result)
        except ValueError:
            result = {}
    if isinstance(result, dict):
        files = result.get("files_changed") or result.get("files") or []
        if files:
            diff = {"files": files}
            for key in ("diff_lines", "lines_changed", "changed_lines"):
                if result.get(key) is not None:
                    diff["diff_lines"] = result.get(key)
                    break
            computed = _complexity.classify_diff(diff)
    return _complexity.effective_tag(declared or None, computed)


def _band_route_agent(job: dict, now_utc=None) -> str:
    """Ask the bus for peers; a failed/empty snapshot leaves the static ladder intact."""
    if os.environ.get("HIVE_ROUTE_SELECT", "off").lower() != "on":
        return ""
    # Explicit pins (including review child pins) remain binding; the review loop selects those itself.
    if any(str(c).startswith("route:") for c in job.get("required_capabilities") or []):
        return ""
    try:
        from urllib.parse import urlencode

        from hive.core import minimax_budget
        from hive.core.model_bands import ModelBands

        bands = ModelBands()
        prefs = job.get("preferred_models") or []
        model = prefs[0] if prefs else launch_model(ZODER_LADDER[0]) if ZODER_LADDER else ""
        prior = job.get("result") or {}
        if isinstance(prior, str):
            prior = json.loads(prior)
        previous = prior.get("route_selection", {})
        excluded = list(previous.get("tried_providers", [])) if job.get("retry_count") else []
        if job.get("retry_count") and previous.get("provider"):
            excluded.append(previous["provider"])
        from hive.core.provider_manifest import load_manifest, selector_enabled
        manifest = load_manifest() if selector_enabled() else None
        tier = _job_complexity_tier(job)
        policy = manifest.policy(tier) if manifest else None
        needs = (policy["author_band"], policy["reviewer_band"]) if policy else None
        band = previous.get("need_band") or job.get("band") or (needs[0] if needs else bands.band(model))
        # The lane the job asks for, else the one its tier implies: heavy and
        # critical authoring work belongs on the "hard" lane (2026-11-27). The
        # tier is the EFFECTIVE one (never downgraded), so a diff that raises
        # the tier raises the lane with it.
        lane = job.get("lane") or ("hard" if tier in ("heavy", "critical") else "coding")
        query = urlencode(
            {
                "band": band,
                "lane": lane,
                "job_id": job.get("id", ""),
                "exclude": ",".join(sorted(set(excluded))),
                "host": socket.gethostname().split(".")[0],
            }
        )
        code, body = _http("GET", "/v1/route/select?" + query, timeout=3)
        if code != 200 or not isinstance(body, dict):
            return ""
        for candidate in body.get("candidates", []):
            alias = candidate["launch"]
            record = launch_record(alias)
            # The bus's fleet snapshot is not proof this host can launch that exact route.
            if (
                not record
                or forbidden_model(alias)
                or bands.canonical(record["model"]) != bands.canonical(candidate["model"])
            ):
                continue
            provider = manifest.provider(record.get("provider")) if manifest else record.get("provider")
            if forbidden_model(record["model"]) or provider != candidate["provider"]:
                continue
            if minimax_budget.is_minimax_model(record["model"]) and (
                cooldown_active(now_utc) or minimax_author_hold(now_utc)
            ):
                continue
            if "muse" in record["model"].lower() and muse_cooldown_active(now_utc):
                continue
            if route_dead(record["provider"], now=now_utc):
                continue
            _current_provenance["route_selection"] = {
                **candidate,
                "need_band": band,
                "tried_providers": sorted(set(excluded)),
                "skipped": body.get("skipped", [])[:12],
            }
            return alias
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        return ""
    return ""


def _escalation_agent(job: dict, now_utc=None, *, skip_plan=False) -> str:
    """Return the zoder engine agent for this attempt of `job`, or "" to defer
    to the host's own routing (no ladder, no host pin).

    Contract: `route:<alias>` names the STARTING rung; without a pin, the
    first routable entry of the job's `preferred_models` does (see
    preferred_model_rung). Each retry climbs one
    rung from there and the top rung repeats once reached. An alias that is
    not on the ladder becomes a rung of its own ahead of the paid rungs (the
    local coder is skipped, since an explicit route outranks it).

    A rung this host cannot serve -- an Alibaba plan rung with no plan key, or
    a Muse rung with no provider entry -- is skipped: jobs preferring (or
    pinned to) that rung fall through to the next ladder rung instead of
    failing or idling, and the result is never "" (an empty agent defers
    placement)."""
    preferred = preferred_model_rung(job)
    selected = "" if preferred in {"alibaba_flash", "alibaba_max", "alibaba_max_preview"} else _band_route_agent(job, now_utc)
    if selected and not (skip_plan and _is_alibaba_plan_route(selected)):
        return selected
    caps = job.get("required_capabilities") or []
    pinned = [c.split(":", 1)[1] for c in caps if isinstance(c, str) and c.startswith("route:")]
    ladder = list(ZODER_LADDER)
    start = 0
    # A route pin wins; otherwise the submitter's first routable preferred
    # model picks the starting rung the same way.
    first = pinned[0] if pinned and pinned[0] else preferred
    if first:
        if first in ladder:
            start = ladder.index(first)
        else:
            # An explicit route outranks the local coder, so a retry climbs to
            # the next paid rung rather than dropping back to qwen38.
            ladder = [first] + [r for r in ladder if r != "coder"]
    if not ladder:
        return ZODER_AGENT
    try:
        retries = max(0, int(job.get("retry_count") or 0))
    except (TypeError, ValueError):
        retries = 0
    index = min(start + retries, len(ladder) - 1)
    # Drop rungs this host cannot serve: an Alibaba plan rung without its plan
    # key, or a Muse rung without its provider entry. A job that prefers (or is
    # pinned to) that rung then lands on the next ladder rung instead of being
    # sent to an unlaunchable route and failing or idling.
    while index < len(ladder) and (
        (skip_plan and _is_alibaba_plan_route(ladder[index])) or not _rung_available(ladder[index])
    ):
        index += 1
    rung = ladder[index] if index < len(ladder) else "coder"
    cooled = cooldown_active(now_utc)
    pinned_minimax = bool(pinned) and bool(_MINIMAX_PIN_RE.match(pinned[0]))
    budget_hold = minimax_author_hold(now_utc) if not cooled and (rung in MINIMAX_RUNGS or pinned_minimax) else ""
    if budget_hold:
        substitute = minimax_substitute(now_utc)
        print(
            f"[hive-worker:{WORKER_KIND}] job {job.get('id', '')}: rung {rung} "
            f"held off ({budget_hold}) -> {substitute}" + (" [explicit route pin skipped]" if pinned_minimax else ""),
            flush=True,
        )
        rung = substitute
    elif cooled and (rung in MINIMAX_RUNGS or pinned_minimax) and not await_cooldown(cooled, now=now_utc):
        # The MiniMax Token Plan is quota-walled (see cooldown_active): sending
        # the attempt there buys a zero-diff failure and burns a retry.
        substitute = minimax_substitute(now_utc)
        print(
            f"[hive-worker:{WORKER_KIND}] job {job.get('id', '')}: rung {rung} "
            f"held off (MiniMax cooldown until {_iso_utc(cooled['expires_at'])}, "
            f"model={cooled.get('model') or 'unknown'}) -> {substitute}"
            + (" [explicit route pin skipped]" if pinned_minimax else ""),
            flush=True,
        )
        rung = substitute
    muse_cooled = muse_cooldown_active(now_utc)
    pinned_muse = bool(pinned) and bool(_MUSE_PIN_RE.match(pinned[0]))
    if muse_cooled and (rung in MUSE_RUNGS or pinned_muse) and not await_cooldown(muse_cooled, now=now_utc):
        # The Muse route answered a rate limit on this host a moment ago: another attempt there buys a zero-diff
        # failure. Substitutes are DeepSeek (off-peak), the MiMo alternate, or the local coder: none of them Muse.
        substitute = minimax_substitute(now_utc)
        print(
            f"[hive-worker:{WORKER_KIND}] job {job.get('id', '')}: rung {rung} "
            f"held off (Muse cooldown until {_iso_utc(muse_cooled['expires_at'])}, "
            f"model={muse_cooled.get('model') or 'unknown'}) -> {substitute}"
            + (" [explicit route pin skipped]" if pinned_muse else ""),
            flush=True,
        )
        rung = substitute
    if rung == "coder" and ZODER_AGENT:
        return ZODER_AGENT
    if rung == "flash":
        digest = hashlib.sha256(str(job.get("id", "")).encode()).digest()
        if digest[0] % 2 == 0 and not deepseek_peak(now_utc):
            return "deepseek"
        # MiniMax side. During DeepSeek's peak window with the MiniMax 5-hour
        # window low, the MiMo flash alternate takes it (when this host has it).
        if deepseek_peak(now_utc) and mimo_alternate_available() and minimax_window_low(now_utc):
            print(
                f"[hive-worker:{WORKER_KIND}] job {job.get('id', '')}: flash rung "
                f"-> {MIMO_AGENT} (DeepSeek peak, MiniMax 5h window below "
                f"{MINIMAX_LOW_PCT:g}%)",
                flush=True,
            )
            return MIMO_AGENT
        return "minimax_flash"
    return rung


# Per-process attempt fallback, used only when the bus GET cannot supply the
# authoritative retry_count (see job_with_attempt). Keyed by job id.
_local_attempts: dict[str, int] = {}


def job_with_attempt(job: dict) -> dict:
    """Return `job` carrying the retry counter for THIS attempt.

    `POST /v1/jobs/next` builds its claim payload field-by-field and never
    includes `retry_count`, so every attempt looked like attempt 0 and a
    retried job never climbed ZODER_LADDER (observed 2026-10-03: a requeued
    job ran its second attempt on the `flash` rung with `retry_count=0`
    instead of climbing to `minimax`/MiniMax-M3). The value IS stored on the
    job row and is incremented by the bus while making the job claimable
    again, so re-read the row (GET /v1/jobs/{id}) and merge it in. This fixes
    the worker without changing bus behaviour.

    If the bus cannot be read, fall back to an attempt counter this process
    observes across claims of the same job, so a retry still climbs even
    during a bus blip. A claim that already carries `retry_count` is trusted
    as-is (cheap, no extra request).
    """
    if job.get("retry_count") is not None:
        return job
    job_id = job.get("id")
    if not job_id:
        return job
    code, fresh = _http("GET", f"/v1/jobs/{job_id}", timeout=10)
    if code == 200 and isinstance(fresh, dict) and fresh.get("retry_count") is not None:
        try:
            attempt = max(0, int(fresh["retry_count"]))
        except (TypeError, ValueError):
            attempt = _local_attempts.get(job_id, -1) + 1
        _local_attempts[job_id] = attempt
        merged = dict(job)
        merged["retry_count"] = attempt
        if fresh.get("max_retries") is not None:
            merged["max_retries"] = fresh["max_retries"]
        return merged
    attempt = _local_attempts.get(job_id, -1) + 1
    _local_attempts[job_id] = attempt
    return {**job, "retry_count": attempt}


# ARGONAS canonical bare repos, as ssh://jasonperlow@<ARGONAS>/<git root>.
# Extend as needed -- a job whose `repo` field isn't a URL and isn't in this
# map gets DECLINED, never guessed at.
#
# 2026-10-25 (job 01a17539-d8ca): every entry is an ARGONAS ssh URL *as
# jasonperlow*. Two entries used to be public GitLab https URLs ("zoder",
# "artistpack") and the rest used root@; the zoder job's branch was pushed to
# public GitLab because the worker took REPO_MAP verbatim. A forge URL here is
# a legal FETCH name for a job to *name*, but never a push target, so the map
# now only ever carries the private clone.
_FLEET_SLUGS = (
    "riskyeats",
    "zeroclaw",
    "mnemos",
    "cix-installer",
    "meta-cix",
    "ic-engine",
    "florida-licenses",
    "graeae-hive",
    "zoder",
    "artistpack",
    "ncz-screensavers",
    "wayshade",
    "singularity-plugins",
    "amd64-kernel-t2",
    "fleet-ops",
)
REPO_MAP = {slug: push_policy.argonas_url_for_slug(slug) for slug in _FLEET_SLUGS}
# GitLab's ncz-os/graeae-hive-mind is this same codebase; ARGONAS keeps it as
# graeae-hive.git. Without this alias a job naming the GitLab repo was
# declined with no_repo_mapping.
REPO_MAP["graeae-hive-mind"] = REPO_MAP["graeae-hive"]

_urn: str = ""
_running = True
_current_job_id: str | None = None
# The exact model/agent THIS worker launched for the job it is currently
# running. Set from the command that was actually built (never inferred later),
# so a claim renewal carries the same provenance as the first PATCH.
_current_provenance: dict = {}
# The PER-JOB model this worker is currently running ('' between jobs). A
# codex worker's registration names the default it would use for a job that
# names no gpt-* model; this is the real one, reported on every heartbeat as
# metadata.current_model so provenance never lies while a job is in flight.
_current_model: str = ""
# result['models'] determined from the loop's own JSON output, once the run ends.
_current_run_models: dict | None = None
# The zoder ledger window [start, end] of the run in flight; result['models']
# is attributed from the provider calls that landed inside it.
_current_run_window: tuple[float, float] | None = None
_claim_renewal_blocked_id: str | None = None

# ARGONAS login preflight (2026-10-26). Every job clones from ARGONAS, so a
# worker that cannot log in there must not claim jobs: before this, a broken
# transport failed every claimed job with clone_transport_error and burned
# its retries fleet-wide. Checked before each claim, cached for
# ARGONAS_CHECK_TTL seconds when it passes and retried after
# ARGONAS_RECHECK_SECS when it fails; the state rides on every heartbeat.
ARGONAS_CHECK_TTL = float(os.environ.get("HIVE_ARGONAS_CHECK_TTL", "600"))
ARGONAS_RECHECK_SECS = float(os.environ.get("HIVE_ARGONAS_RECHECK_SECS", "60"))
_argonas_auth: dict = {"ok": None, "checked_at": 0.0, "detail": ""}


def argonas_auth_ok(now: float | None = None) -> bool:
    """True when this worker can log in to ARGONAS; rechecks on a schedule."""
    now = time.time() if now is None else now
    age = now - _argonas_auth["checked_at"]
    ok = _argonas_auth["ok"]
    if ok is not None and age < (ARGONAS_CHECK_TTL if ok else ARGONAS_RECHECK_SECS):
        return bool(ok)
    ok, detail = codex_delivery.argonas_login_check()
    if ok != _argonas_auth["ok"]:
        print(
            f"[hive-worker:{WORKER_KIND}] argonas_auth={'ok' if ok else 'fail'}"
            + (f" ({detail})" if detail else "")
            + ("" if ok else "; not claiming jobs until it passes"),
            flush=True,
        )
    _argonas_auth.update(ok=ok, checked_at=now, detail=detail)
    return ok


#: Operator drain switch (2026-10-26). While this file exists the worker
#: finishes its current job and claims nothing new, so a host can be emptied
#: for a config deploy without stopping units or killing in-flight work.
#: Remove the file to resume. Reported on every heartbeat as ``draining``.
DRAIN_FILE = os.path.expanduser(os.environ.get("HIVE_WORKER_DRAIN_FILE", "~/.config/hive-worker/drain"))


class ClaimLost(BaseException):
    """Unwind preparation/execution/finalization without reporting a result."""


class JobDeadline(ClaimLost):
    """Stop local execution and settle the claim with the deadline reason."""


class JobBudget:
    def __init__(self, job):
        self.job_id = job.get("id")
        self.claimed_at = job.get("claimed_at")
        self.deadline = time.monotonic() + wall_seconds(job.get("kind"), WORKER_KIND)
        self.ledger_checked_at = self.ledger_stamp = time.time()
        self.progress_at = None

    def heartbeat_evidence(self):
        workspace = job_workspace(self.job_id)
        now = time.time()
        if workspace and now - self.ledger_checked_at >= 1:
            for row in ledger_calls(self.ledger_stamp, now, max_bytes=1024 * 1024):
                stamp = ledger_stamp(row.get("ts_utc"))
                tags = _ledger_tags(row)
                paths = (os.path.normpath(path) for path in (tags.get("cwd"), tags.get("path"))
                         if isinstance(path, str))
                if stamp > self.ledger_stamp and any(
                    path == workspace or path.startswith(workspace + os.sep) for path in paths
                ):
                    self.ledger_stamp = stamp
                    observed = time.monotonic() - (now - stamp)
                    self.progress_at = max(self.progress_at or observed, observed)
            self.ledger_checked_at = now
        if self.progress_at is None:
            return None
        age = time.monotonic() - self.progress_at
        if age > PROGRESS_WINDOW:
            return None
        return {"id": self.job_id, "claimed_at": self.claimed_at, "age_seconds": max(0, age)}


_execution = None
_execution_local = threading.local()
_job_budget = None
_maintenance_deadline = None


def _check_claim():
    execution = getattr(_execution_local, "execution", None)
    if execution is None:
        return
    if execution[1].is_set():
        raise ClaimLost()
    now = time.monotonic()
    maintenance = _maintenance_deadline
    if maintenance is not None and now >= maintenance:
        raise JobDeadline("host_maintenance_deadline")
    budget = getattr(_execution_local, "budget", None)
    if budget is not None and now >= budget.deadline:
        raise JobDeadline("job_wall_time_ceiling")


def _stop_job_process(proc):
    # This thread owns the unreaped Popen child; its PID cannot be reused.
    for sig in (signal.SIGTERM, signal.SIGKILL):
        with contextlib.suppress(ProcessLookupError):
            os.killpg(proc.pid, sig)
        if sig == signal.SIGTERM:
            # Do not reap the leader until the final signal: an unreaped child
            # reserves its PID even if it exits during the grace period.
            time.sleep(5)
    try:
        proc.communicate(timeout=5)
    except subprocess.TimeoutExpired:
        if proc.stdout is not None:
            proc.stdout.close()
        if proc.stderr is not None:
            proc.stderr.close()
        proc.poll()


def _communicate_job(proc, timeout=None, input=None, *, plan_lease=None, plan_output=None):
    deadline = None if timeout is None else time.monotonic() + timeout
    budget = getattr(_execution_local, "budget", None)
    output_bytes = 0
    try:
        while True:
            _check_claim()
            if plan_lease is not None and (not _running or not plan_lease.renew_if_due()):
                _stop_job_process(proc)
                raise PlanLeaseLost()
            remaining = None if deadline is None else deadline - time.monotonic()
            if remaining is not None and remaining <= 0:
                raise subprocess.TimeoutExpired(proc.args, timeout)
            try:
                communicate_kwargs = {"timeout": min(1, remaining) if remaining is not None else 1}
                if input is not None:
                    communicate_kwargs["input"] = input
                result = proc.communicate(**communicate_kwargs)
                if budget is not None and sum(len(stream or b"") for stream in result) > output_bytes:
                    budget.progress_at = time.monotonic()
                break
            except subprocess.TimeoutExpired as exc:
                input = None
                if plan_output is not None and exc.output:
                    plan_output(exc.output)
                size = len(exc.output or b"") + len(exc.stderr or b"")
                if budget is not None and size > output_bytes:
                    budget.progress_at = time.monotonic()
                output_bytes = size
        _check_claim()
        return result
    except ClaimLost:
        if proc.returncode is None:
            _stop_job_process(proc)
        raise


def _job_subprocess_run(*popenargs, **kwargs):
    if getattr(_execution_local, "execution", None) is None:
        return subprocess.run(*popenargs, **kwargs)
    input = kwargs.pop("input", None)
    capture_output = kwargs.pop("capture_output", False)
    timeout = kwargs.pop("timeout", None)
    check = kwargs.pop("check", False)
    _check_claim()
    if input is not None:
        if kwargs.get("stdin") is not None:
            raise ValueError("stdin and input arguments may not both be used")
        kwargs["stdin"] = subprocess.PIPE
    if capture_output:
        if kwargs.get("stdout") is not None or kwargs.get("stderr") is not None:
            raise ValueError("stdout and stderr arguments may not be used with capture_output")
        kwargs.update(stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    kwargs["start_new_session"] = True
    proc = subprocess.Popen(*popenargs, **kwargs)
    try:
        stdout, stderr = _communicate_job(proc, timeout, input)
    except subprocess.TimeoutExpired:
        _stop_job_process(proc)
        raise
    if check and proc.returncode:
        raise subprocess.CalledProcessError(proc.returncode, proc.args, output=stdout, stderr=stderr)
    return subprocess.CompletedProcess(proc.args, proc.returncode, stdout, stderr)


def _job_check_output(*args, **kwargs):
    if getattr(_execution_local, "execution", None) is None:
        return subprocess.check_output(*args, **kwargs)
    kwargs["stdout"] = subprocess.PIPE
    return _job_subprocess_run(*args, check=True, **kwargs).stdout


def _deadline_setting(name, default):
    try:
        value = int(os.environ.get("HIVE_WORKER_REVIEW_DEADLINE_" + name, default))
        return max(1, value)
    except (ValueError, TypeError):
        return default


def _driver_deadlines(job, workdir, env, route):
    """Return (agent, loop, outer) seconds; see worker deadline operations note."""
    agent = JOB_TIMEOUT
    if str(job.get("kind") or "").startswith("review:"):
        # Unknown diff size gets the conservative fallback, never a zero budget.
        lines = _deadline_setting("UNKNOWN_LINES", 5000)
        base = _base_ref(workdir, str(job.get("base_branch") or ""), env)
        if base:
            try:
                diff = _job_check_output(
                    ["git", "-C", workdir, "diff", "--numstat", f"{base}...HEAD"],
                    text=True,
                    env=env,
                    timeout=30,
                )
                lines = sum(
                    int(a) + int(b) if a.isdigit() and b.isdigit() else 1000
                    for a, b, _ in (row.split("\t", 2) for row in diff.splitlines())
                )
            except (OSError, ValueError, subprocess.SubprocessError):
                pass
        route_class = (
            "REASONING"
            if any(x in str(route).lower() for x in ("astra", "argon", "reason", "o3", "o4"))
            else "STANDARD"
        )
        computed = _deadline_setting("BASE", 1800) + ((lines + 999) // 1000) * _deadline_setting("PER_1000_LINES", 300)
        computed *= _deadline_setting(route_class + "_MULTIPLIER", 2 if route_class == "REASONING" else 1)
        agent = max(agent, min(_deadline_setting("MAX", 14400), computed))
    loop = agent + 300
    return agent, loop, loop + _deadline_setting("GRACE", 60)


def write_busy_marker(path, pid=None, *, hard=False):
    """Producer API: bind a marker to Linux PID identity, preserving hard gates."""
    pid = os.getpid() if pid is None else pid
    start = _proc_start_time(pid)
    if not start:
        raise ValueError("cannot establish busy marker process identity")
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(f"{pid}\nstart_time={start}\n" + ("hard\n" if hard else ""))


def drain_heartbeat_fields(now=None):
    try:
        age = max(0, (time.time() if now is None else now) - os.path.getmtime(DRAIN_FILE))
    except OSError:
        return {"drain_age_seconds": None, "drain_age_warning": False}
    return {"drain_age_seconds": age, "drain_age_warning": age >= 86400}


def draining() -> bool:
    return _maintenance_deadline is not None or os.path.exists(DRAIN_FILE)


#: Build-host busy gate (2026-10-28). A host that is running an image or system
#: build must not take new Hive jobs: they compete for the CPU, RAM and IO the
#: build needs, and the build's cleanup rules assume nothing else is running.
#: Between jobs only -- a job already running is never interrupted. Two signals:
#:   * a marker file in ``BUSY_DIR`` (a build script ``touch``es one; a pid on
#:     its first line makes it stale when that process is gone, otherwise it
#:     expires after ``BUSY_MARKER_TTL`` seconds);
#:   * a running build orchestrator named in ``HIVE_WORKER_BUSY_PROCS``.
BUSY_DIR = os.path.expanduser(os.environ.get("HIVE_WORKER_BUSY_DIR", "~/.config/hive-worker/busy.d"))
BUSY_MARKER_TTL = float(os.environ.get("HIVE_WORKER_BUSY_TTL", str(12 * 3600)))
BUSY_PROCS = tuple(
    name.strip()
    for name in os.environ.get(
        "HIVE_WORKER_BUSY_PROCS",
        "build-image.sh,bitbake,mkosi,mksquashfs,mmdebstrap,debootstrap",
    ).split(",")
    if name.strip()
)


#: Pipeline participation (2026-10-28): a host that is a stage of a pipeline
#: (CI job on a GitLab runner / Buildkite agent, the RiskyEats pipeline, the apt
#: publish) takes no new jobs either. Two signals besides the busy markers:
#:   * a named pipeline process, ``HIVE_WORKER_PIPELINE_PROCS``;
#:   * any process owned by a CI user, ``HIVE_WORKER_PIPELINE_USERS`` (the
#:     runner daemon itself is ignored; idle hosts own no such processes).
PIPELINE_PROCS = tuple(
    name.strip()
    for name in os.environ.get(
        "HIVE_WORKER_PIPELINE_PROCS",
        "ncz-reprepro-publish.sh,reprepro,riskyeats.pipeline,pipeline.py",
    ).split(",")
    if name.strip()
)
PIPELINE_USERS = tuple(
    name.strip()
    for name in os.environ.get("HIVE_WORKER_PIPELINE_USERS", "gitlab-runner,buildkite-agent").split(",")
    if name.strip()
)
_PIPELINE_DAEMONS = ("gitlab-runner", "gitlab-ci-multi-runner", "buildkite-agent")


def _pipeline_uids() -> dict[int, str]:
    out: dict[int, str] = {}
    for name in PIPELINE_USERS:
        try:
            import pwd

            out[pwd.getpwnam(name).pw_uid] = name
        except (ImportError, KeyError):
            continue
    return out


def _busy_marker_pid_alive(pid: int, start_time: str | None = None) -> bool:
    # kill(0, 0) probes our process group, not a build process.
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        pass
    # A zombie still answers kill(pid, 0) but cannot do any build work.
    # Split after the last ')' because Linux comm may itself contain ')'.
    try:
        with open(f"/proc/{pid}/stat", encoding="utf-8") as fh:
            state = fh.read().rsplit(")", 1)[1].split()[0]
        if state in {"Z", "X"}:
            return False
    except (OSError, IndexError):
        # An unreadable procfs is not evidence that a live build is gone.
        pass
    if start_time is not None:
        try:
            actual = _proc_start_time(pid)
            if actual and actual != start_time:
                return False
        except (OSError, IndexError):
            pass
    return True


def _marker_is_hard(name: str, lines: list[str]) -> bool:
    """A busy marker blocks EVERY job kind when its name ends in ``.hard`` or
    one of its first lines is the word ``hard`` (``echo $$; echo hard``)."""
    return name.endswith(".hard") or any(line.strip().lower() == "hard" for line in lines)


def build_gate_state(now: float | None = None) -> dict:
    """``{"reason": why the host is busy ("" = not busy), "hard": bool}``.

    ``hard`` is True only for a live hard busy marker; build orchestrators,
    pipelines and ordinary markers are soft (they block heavy kinds only, see
    ``claim_gate``). Every marker is read, so a soft marker sorting first
    cannot hide a hard one."""
    now = time.time() if now is None else now
    try:
        names = sorted(os.listdir(BUSY_DIR))
    except OSError:
        names = []
    soft = ""
    for name in names:
        path = os.path.join(BUSY_DIR, name)
        try:
            age = now - os.path.getmtime(path)
            with open(path, encoding="utf-8", errors="replace") as fh:
                lines = fh.read(4096).splitlines()[:8]
        except OSError:
            continue
        first = lines[0].strip() if lines else ""
        if first.isdigit():
            start_time = next((line.split("=", 1)[1] for line in lines[1:] if line.startswith("start_time=")), None)
            if not _busy_marker_pid_alive(int(first), start_time):
                continue
            reason = f"marker {name} (pid {first})"
        elif age < BUSY_MARKER_TTL:
            reason = f"marker {name}"
        else:
            continue
        if _marker_is_hard(name, lines):
            return {"reason": reason + " [hard]", "hard": True}
        soft = soft or reason
    if soft:
        return {"reason": soft, "hard": False}
    return {"reason": _build_process_scan(), "hard": False}


def build_busy(now: float | None = None) -> str:
    """Why this host is busy with a build, or "" when it may claim work."""
    return build_gate_state(now)["reason"]


def _build_process_scan() -> str:
    # CI users are dedicated service accounts (gitlab-runner, buildkite-agent):
    # on an idle host they own no processes besides the daemon, so any other
    # process of theirs is a pipeline job. Do not list a human's login here.
    ci_uids = _pipeline_uids()
    if not (BUSY_PROCS or PIPELINE_PROCS or ci_uids):
        return ""
    try:
        pids = [p for p in os.listdir("/proc") if p.isdigit()]
    except OSError:
        return ""
    for pid in pids:
        try:
            with open(f"/proc/{pid}/cmdline", "rb") as fh:
                argv = [a.decode("utf-8", "replace") for a in fh.read().split(b"\0")]
        except OSError:
            continue
        # argv[0], then for interpreter-run scripts argv[1] (``bash build-image.sh``)
        # and ``python -m module`` (argv[2])
        bases = [os.path.basename(a) for a in argv[:3] if a]
        for base in bases:
            if base in BUSY_PROCS:
                return f"process {base} (pid {pid})"
            if base in PIPELINE_PROCS:
                return f"pipeline {base} (pid {pid})"
        if ci_uids:
            try:
                uid = os.stat(f"/proc/{pid}").st_uid
            except OSError:
                continue
            # the runner/agent daemon is always up; only its job processes count
            if uid in ci_uids and not (
                bases[:1] and bases[0] in _PIPELINE_DAEMONS and argv[1:2] and argv[1] in ("run", "start")
            ):
                return f"pipeline CI job as {ci_uids[uid]} ({bases[0] if bases else '?'}, pid {pid})"
    return ""


# ── load-aware build gate (operator 2026-11-07, lifecycle review item #7) ─────
# The gate above used to be binary: while a build or pipeline ran the worker
# claimed nothing, and HYDRA 0/8, ULTRA 0/5 and MINOS 2/4 slots sat idle for
# hours (ULTRA load ~1.3 under 3 image builds) while review and verify jobs
# queued. Now a build/pipeline still blocks HEAVY job kinds, but LIGHT kinds
# are admitted while the host has headroom:
#
#   * load1 < GATE_LIGHT_LOAD_FRACTION * cores   (HIVE_WORKER_GATE_LIGHT_LOAD_FRAC, 0.6)
#   * MemAvailable >= GATE_LIGHT_MIN_FREE_GIB    (HIVE_WORKER_GATE_LIGHT_MIN_FREE_GIB, 4)
#   * fewer than light_cap() light jobs running on the host, counted across
#     worker processes in LIGHT_DIR (HIVE_WORKER_GATE_LIGHT_MAX, default
#     min(4, worker slots); slots = HIVE_WORKER_SLOTS or the live hive_worker.py
#     processes of this user)
#   * no drain file and no HARD busy marker (``<name>.hard`` or a ``hard`` line):
#     both still block everything.
#
# A busy host claims with ``POST /v1/jobs/{id}/claim`` (same bus eligibility as
# /v1/jobs/next) on queued LIGHT jobs only, so a heavy job is never claimed and
# released (a release costs the job a retry and a backoff).
#
# Weight mapping (job_weight), fail closed, unknown = heavy:
#   heavy  any required_capabilities in GATE_HEAVY_CAPABILITIES (linux-compile,
#          pool:full), a ``pool:full`` kind token, ``build:*``, ``verify:*`` for
#          a repo with a suite in _VERIFY_SUITES (it runs pytest/cargo on base
#          and head), and every other kind;
#   light  ``review:*``, ``triage``/``triage:*``, ``report``/``report:*``, and
#          ``verify:*`` for a repo with no suite (it answers at once) or named
#          in HIVE_WORKER_GATE_LIGHT_VERIFY_REPOS.
# Kill switch: HIVE_WORKER_GATE_LIGHT=0 restores the binary gate.
GATE_LIGHT_ENABLED = os.environ.get("HIVE_WORKER_GATE_LIGHT", "1") != "0"
GATE_LIGHT_LOAD_FRACTION = float(os.environ.get("HIVE_WORKER_GATE_LIGHT_LOAD_FRAC", "0.6"))
GATE_LIGHT_MIN_FREE_GIB = float(os.environ.get("HIVE_WORKER_GATE_LIGHT_MIN_FREE_GIB", "4"))
GATE_LIGHT_MAX: int | None = (
    int(os.environ["HIVE_WORKER_GATE_LIGHT_MAX"]) if os.environ.get("HIVE_WORKER_GATE_LIGHT_MAX", "").strip() else None
)
GATE_LIGHT_TRIES = int(os.environ.get("HIVE_WORKER_GATE_LIGHT_TRIES", "8"))
GATE_HEAVY_CAPABILITIES = frozenset(
    c.strip().lower()
    for c in os.environ.get("HIVE_WORKER_GATE_HEAVY_CAPS", "linux-compile,pool:full").split(",")
    if c.strip()
)
GATE_LIGHT_VERIFY_REPOS = frozenset(
    r.strip() for r in os.environ.get("HIVE_WORKER_GATE_LIGHT_VERIFY_REPOS", "").split(",") if r.strip()
)
LIGHT_DIR = os.path.expanduser(os.environ.get("HIVE_WORKER_LIGHT_DIR", "~/.config/hive-worker/light.d"))
_LIGHT_KIND_PREFIXES = ("review:",)
_LIGHT_KIND_FAMILIES = ("triage", "report")


def job_weight(job: dict) -> tuple[str, str]:
    """("light" | "heavy", why) for a job row; anything unrecognised is heavy."""
    kind = str((job or {}).get("kind") or "").strip().lower()
    caps = {str(c).strip().lower() for c in ((job or {}).get("required_capabilities") or [])}
    heavy_caps = sorted(caps & GATE_HEAVY_CAPABILITIES)
    if heavy_caps:
        return "heavy", f"requires {','.join(heavy_caps)}"
    if "pool:full" in kind:
        return "heavy", "pool:full kind"
    if not kind:
        return "heavy", "no kind"
    if kind.startswith(VERIFY_KIND_PREFIX):
        repo = str(job.get("repo") or job.get("project") or "")
        if repo in GATE_LIGHT_VERIFY_REPOS:
            return "light", f"verify {repo} listed light"
        if _VERIFY_SUITES.get(repo):
            return "heavy", f"verify runs the {repo} suite"
        return "light", "verify without a suite"
    if kind.startswith(_LIGHT_KIND_PREFIXES):
        return "light", kind.split(":", 1)[0]
    for family in _LIGHT_KIND_FAMILIES:
        if kind == family or kind.startswith(family + ":"):
            return "light", family
    return "heavy", f"kind {kind} is not a light kind"


def _read_load1() -> float:
    with open("/proc/loadavg", encoding="ascii") as fh:
        return float(fh.read().split()[0])


def _read_mem_available() -> int:
    with open("/proc/meminfo", encoding="ascii") as fh:
        for line in fh:
            if line.startswith("MemAvailable:"):
                return int(line.split()[1]) * 1024
    raise OSError("MemAvailable missing from /proc/meminfo")


def _cpu_count() -> int:
    try:
        return len(os.sched_getaffinity(0))
    except (AttributeError, OSError):
        return os.cpu_count() or 1


def worker_slots() -> int:
    """Worker slots on this host: HIVE_WORKER_SLOTS, else live hive_worker.py
    processes owned by this user (each worker process is one slot)."""
    raw = os.environ.get("HIVE_WORKER_SLOTS", "").strip()
    if raw.isdigit():
        return int(raw)
    me = os.getuid()
    count = 0
    try:
        pids = [p for p in os.listdir("/proc") if p.isdigit()]
    except OSError:
        return 1
    for pid in pids:
        try:
            with open(f"/proc/{pid}/cmdline", "rb") as fh:
                argv = [a.decode("utf-8", "replace") for a in fh.read().split(b"\0")[:3]]
            if os.stat(f"/proc/{pid}").st_uid != me:
                continue
        except OSError:
            continue
        if any(os.path.basename(a) == "hive_worker.py" for a in argv):
            count += 1
    return max(1, count)


def light_cap() -> int:
    if GATE_LIGHT_MAX is not None:
        return max(0, GATE_LIGHT_MAX)
    return max(1, min(4, worker_slots()))


def _light_markers() -> list[str]:
    try:
        return [n for n in os.listdir(LIGHT_DIR) if n.isdigit()]
    except OSError:
        return []


def light_running(exclude_self: bool = False) -> int:
    """Light jobs running on this host now: live-pid markers in LIGHT_DIR."""
    me = str(os.getpid())
    return sum(1 for n in _light_markers() if not (exclude_self and n == me) and _busy_marker_pid_alive(int(n)))


def _host_load() -> dict:
    """load1 / cores / mem_free_gib; a value that cannot be read is None."""
    out: dict = {"cores": _cpu_count()}
    try:
        out["load1"] = round(float(_read_load1()), 2)
    except (OSError, ValueError, IndexError):
        out["load1"] = None
    try:
        out["mem_free_gib"] = round(_read_mem_available() / 1024**3, 2)
    except (OSError, ValueError, IndexError):
        out["mem_free_gib"] = None
    return out


def _claim_gate_base(now: float | None = None) -> dict:
    """What this worker may claim now, before elastic-slot adjustment.

    ``mode`` is "all" (no build: the normal /v1/jobs/next claim), "light"
    (build/pipeline running with headroom: light kinds only) or "none".
    Also carries ``build_busy`` (the old string, "" when idle),
    ``light_admitted``, ``load`` and ``reason``."""
    load = _host_load()
    out = {"mode": "none", "build_busy": "", "light_admitted": False, "load": load, "reason": ""}
    if draining():
        out["reason"] = "draining (bus maintenance)" if _maintenance_deadline is not None else f"draining ({DRAIN_FILE})"
        out["build_busy"] = build_busy(now)
        return out
    # ZODER ROUTE COOLDOWN (2026-11-18): the shared daemon failed the preflight
    # and one bounded reconnect could not bring it back. The job was released
    # (not failed), but this host must not claim more jobs it cannot run until
    # the route cools off.
    if WORKER_KIND == "zeroclaw":
        hold = zoder_route_hold(now=now)
        if hold:
            out["reason"] = (
                f"zoder daemon route cooled ({hold.get('reason') or 'daemon unavailable'}); "
                f"claims resume after {_iso_utc(hold['expires_at'])}"
            )
            out["build_busy"] = ""
            return out
    state = build_gate_state(now)
    out["build_busy"] = state["reason"]
    if not state["reason"]:
        out.update(mode="all", reason="idle")
        return out
    if state["hard"]:
        out["reason"] = f"hard busy marker blocks all kinds: {state['reason']}"
        return out
    if not GATE_LIGHT_ENABLED:
        out["reason"] = f"build busy, light admission off (HIVE_WORKER_GATE_LIGHT=0): {state['reason']}"
        return out
    cores = load["cores"] or 1
    limit = GATE_LIGHT_LOAD_FRACTION * cores
    if load["load1"] is None or load["load1"] >= limit:
        out["reason"] = f"build busy, load {load['load1']} >= {limit:.1f} ({GATE_LIGHT_LOAD_FRACTION} x {cores} cores)"
        return out
    if load["mem_free_gib"] is None or load["mem_free_gib"] < GATE_LIGHT_MIN_FREE_GIB:
        out["reason"] = f"build busy, free RAM {load['mem_free_gib']} GiB < {GATE_LIGHT_MIN_FREE_GIB} GiB"
        return out
    running, cap = light_running(exclude_self=True), light_cap()
    if running >= cap:
        out["reason"] = f"build busy, {running}/{cap} light jobs already running"
        return out
    out.update(
        mode="light",
        light_admitted=True,
        reason=f"build busy, light kinds only (load {load['load1']}/{limit:.1f}, "
        f"{load['mem_free_gib']} GiB free, {running}/{cap} light): {state['reason']}",
    )
    return out


def reviewer_load_gate_apply(gate: dict) -> dict:
    """``gate`` with heavy claims held while every local reviewer engine is saturated (2026-11-15).

    Only an open gate ("all") is narrowed: to light kinds when a light slot is free, else nothing. Light kinds
    (reviews, verifies) keep draining the load. Off unless HIVE_REVIEWER_LOAD_ENDPOINTS is set; a probe error holds
    nothing."""
    if gate.get("mode") != "all":
        return gate
    try:
        from hive.workers.reviewer_load_gate import reviewer_hold

        why = reviewer_hold()
        if not why:
            return gate
        running, cap = light_running(exclude_self=True), light_cap()
    except Exception:  # noqa: BLE001 -- the gate never stops claiming (or kills the loop) on its own error
        return gate
    admitted = running < cap
    mode = "light" if admitted else "none"
    verify_admitted = False
    if not admitted and ELASTIC_SLOTS_ENABLED:
        # Verify is not reviewer work: saturated reviewer engines hold heavy
        # claims, but spare elastic verify slots keep draining the queue.
        state = elastic_slot_state()
        if state["verify"]["target"] > state["verify"]["used"]:
            mode = "verify"
            verify_admitted = True
    if verify_admitted:
        suffix = ", elastic verify admitted"
    elif admitted:
        suffix = ", light kinds only"
    else:
        suffix = f", {running}/{cap} light running"
    return {
        **gate,
        "mode": mode,
        "light_admitted": admitted,
        "reason": f"{why}; heavy claims held" + suffix,
    }


def gate_heartbeat_fields() -> dict:
    """Heartbeat facts for the dashboard / doctor. ``build_busy`` keeps its old
    meaning (string, "" when idle); the rest are additive."""
    g = claim_gate()
    return {
        "build_busy": g["build_busy"],
        "light_admitted": g["light_admitted"],
        "load": g["load"],
        "gate_reason": g["reason"],
        "light_running": light_running(),
    }


def acquire_light_slot(job_id: str) -> bool:
    """Take one of the host's light slots for this process (flock-serialised
    across worker processes). Idempotent for the same process."""
    os.makedirs(LIGHT_DIR, exist_ok=True)
    me = str(os.getpid())
    with open(os.path.join(LIGHT_DIR, ".lock"), "a+") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        for n in _light_markers():
            if n != me and not _busy_marker_pid_alive(int(n)):
                with contextlib.suppress(OSError):
                    os.unlink(os.path.join(LIGHT_DIR, n))
        if me not in _light_markers() and light_running(exclude_self=True) >= light_cap():
            return False
        with open(os.path.join(LIGHT_DIR, me), "w", encoding="utf-8") as fh:
            fh.write(f"{job_id}\n")
    return True


def release_light_slot() -> None:
    with contextlib.suppress(OSError):
        os.unlink(os.path.join(LIGHT_DIR, str(os.getpid())))


# ── elastic model/verify slots (operator order 2026-11-24) ────────────────────
# One CPU/RAM budget per host (the FLEET-FO-002 formula; worker_slots() counts processes and still bounds concurrency),
# two slot classes: MODEL slots hold LLM-allocated authoring/review capacity
# and are never consumed by verify; VERIFY slots (clone + suite, no model)
# grow and shrink with measured headroom between a configured min and max.
# Default OFF: HIVE_ELASTIC_SLOTS=1 enables. Control law and failure modes:
# docs/design/ELASTIC-SLOTS.md and hive/bus/domain/elastic_slots.py.
ELASTIC_SLOTS_ENABLED = os.environ.get("HIVE_ELASTIC_SLOTS", "0").strip().lower() in ("1", "true", "yes", "on")
SLOT_DIR = os.path.expanduser(os.environ.get("HIVE_WORKER_SLOT_DIR", "~/.config/hive-worker/slots.d"))


def _elastic_env_int(name: str, default: int) -> int:
    try:
        return max(0, int(os.environ.get(name, str(default))))
    except ValueError:
        return default


def _elastic_env_float(name: str, default: float) -> float:
    try:
        value = float(os.environ.get(name, str(default)))
        return value if value > 0 else default
    except ValueError:
        return default


ELASTIC_VERIFY_MIN = max(1, _elastic_env_int("HIVE_ELASTIC_VERIFY_MIN", 1))
ELASTIC_VERIFY_MAX = _elastic_env_int("HIVE_ELASTIC_VERIFY_MAX", 0) or None
ELASTIC_LOAD_FRACTION = _elastic_env_float("HIVE_ELASTIC_LOAD_FRACTION", 0.85)
ELASTIC_CPU_PER_VERIFY = _elastic_env_float("HIVE_ELASTIC_CPU_PER_VERIFY", 2.0)
ELASTIC_RAM_PER_VERIFY_GIB = _elastic_env_float("HIVE_ELASTIC_RAM_PER_VERIFY_GIB", 2.0)
ELASTIC_RESERVE_GIB = _elastic_env_float("HIVE_ELASTIC_RESERVE_GIB", 4.0)


def _read_mem_total() -> int:
    with open("/proc/meminfo", encoding="ascii") as fh:
        for line in fh:
            if line.startswith("MemTotal:"):
                return int(line.split()[1]) * 1024
    raise OSError("MemTotal missing from /proc/meminfo")


def _slot_markers() -> list:
    try:
        return [n for n in os.listdir(SLOT_DIR) if n.isdigit()]
    except OSError:
        return []


def slot_running(exclude_self: bool = False) -> dict:
    """Live model/verify slot markers across worker processes on this host."""
    me = str(os.getpid())
    counts = {"model": 0, "verify": 0}
    for name in _slot_markers():
        if exclude_self and name == me:
            continue
        if not _busy_marker_pid_alive(int(name)):
            continue
        try:
            with open(os.path.join(SLOT_DIR, name), encoding="utf-8") as fh:
                cls = fh.readline().strip()
        except OSError:
            continue
        if cls in counts:
            counts[cls] += 1
    return counts


def _is_verify_kind(kind) -> bool:
    """Worker alias for the shared bus predicate (``elastic_slots.is_verify_kind``): a kind that starts with "verify"."""
    return elastic_slots.is_verify_kind(kind)


def acquire_slot(job_id: str, cls: str) -> bool:
    """Take one elastic slot of ``cls`` ("model"/"verify") for this process.

    Flock-serialised across worker processes. The target check counts only
    the OTHER live markers (``slot_running(exclude_self=True)``), which is
    exactly how a relabel is treated: this process's own marker is dropped
    so retaking the same class is never seen as one slot over target. The
    check is enforced on EVERY call, including the relabel after a claim:
    if other workers saturated the class in the claim window, the relabel
    is refused and the caller must release the job, never run it without a
    valid slot.
    """
    if cls not in ("model", "verify"):
        return False
    os.makedirs(SLOT_DIR, exist_ok=True)
    me = str(os.getpid())
    with open(os.path.join(SLOT_DIR, ".lock"), "a+") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        for n in _slot_markers():
            if n != me and not _busy_marker_pid_alive(int(n)):
                with contextlib.suppress(OSError):
                    os.unlink(os.path.join(SLOT_DIR, n))
        # Compare like with like: state["..."]["used"] counts every live
        # marker INCLUDING this process's, while slot_running(exclude_self=True)
        # excludes it. Comparing the two directly made a relabel that already
        # held the class look one slot over target (and a fresh claim could
        # look one under). Both sides count only the OTHER workers here.
        state = elastic_slot_state()
        others = slot_running(exclude_self=True)
        if others[cls] >= state[cls]["target"]:
            return False
        with open(os.path.join(SLOT_DIR, me), "w", encoding="utf-8") as fh:
            fh.write(f"{cls}\n{job_id}\n")
    return True


def release_slot() -> None:
    with contextlib.suppress(OSError):
        os.unlink(os.path.join(SLOT_DIR, str(os.getpid())))


def elastic_slot_state(now: float | None = None) -> dict:
    """Measured per-host slot budget: model/verify used/target + reason."""
    load = _host_load()
    try:
        ram_gib = _read_mem_total() / 1024**3
    except (OSError, ValueError, IndexError):
        ram_gib = 0
    gate = build_gate_state(now=now)
    counts = slot_running()
    return elastic_slots.slot_targets(
        cores=load.get("cores"),
        ram_gib=ram_gib,
        load1=load.get("load1"),
        mem_free_gib=load.get("mem_free_gib"),
        disk_ok=not disk_full(),
        draining=draining(),
        hard_busy=bool(gate.get("hard")),
        build_busy=gate.get("reason", "") if not gate.get("hard") else "",
        model_used=counts["model"],
        verify_used=counts["verify"],
        verify_min=ELASTIC_VERIFY_MIN,
        verify_max=ELASTIC_VERIFY_MAX,
        load_fraction=ELASTIC_LOAD_FRACTION,
        cpu_per_verify=ELASTIC_CPU_PER_VERIFY,
        ram_per_verify_gib=ELASTIC_RAM_PER_VERIFY_GIB,
        reserve_gib=ELASTIC_RESERVE_GIB,
    )


def claim_gate(now: float | None = None) -> dict:
    """The build gate plus elastic-slot admission (flag OFF: unchanged).

    Adds a "verify" mode: verify needs no model daemon, so a zoder/engine
    cooldown (the argos idle-worker bug) or saturated model slots drop the
    worker to verify-only claims instead of starving the verify queue.
    """
    out = _claim_gate_base(now)
    if not ELASTIC_SLOTS_ENABLED:
        return out
    state = elastic_slot_state(now=now)
    out["elastic_slots"] = state
    spare_verify = state["verify"]["target"] - state["verify"]["used"]
    spare_model = state["model"]["target"] - state["model"]["used"]
    if out["mode"] == "none":
        # Hard markers, drain, disk and unreadable sensors already zeroed the
        # verify target in the control law; whatever remains is safe to run.
        if spare_verify > 0:
            out.update(
                mode="verify",
                reason=(out["reason"] + "; verify-only admission (elastic slots)").lstrip("; "),
            )
    elif out["mode"] == "all" and spare_model <= 0:
        # Light kinds (reviews, triage, reports) hold no model slot, so full model slots must not stop them.
        running, cap = light_running(exclude_self=True), light_cap()
        if running < cap:
            out.update(mode="light", light_admitted=True, reason="model slots full; light kinds only (elastic slots)")
        elif spare_verify > 0:
            out.update(mode="verify", reason="model slots full; verify headroom remains (elastic slots)")
        else:
            out.update(mode="none", reason="elastic slots full (model and verify)")
    return out


def elastic_heartbeat_fields() -> dict:
    """Per-host slot counts for the dashboard worker pool (flag OFF: {})."""
    if not ELASTIC_SLOTS_ENABLED:
        return {}
    try:
        return {"slots": elastic_slot_state()}
    except Exception as exc:  # noqa: BLE001 -- facts never stop a heartbeat
        return {"slots_error": f"state unreadable: {exc!r}"[:200]}


def claim_verify_job() -> dict | None:
    """Claim one queued verify job by id into an elastic VERIFY slot.

    Mirrors claim_light_job (priority desc, then oldest first; targeted
    claims; never /v1/jobs/next, never reaps). A verify job never holds a
    model slot: the marker class is "verify".
    """
    if _claim_wait() or not acquire_slot("claiming", "verify"):
        return None
    claimed = None
    try:
        code, resp = _http("GET", "/v1/jobs?status=queued&limit=200", timeout=10)
        if code != 200 or not isinstance(resp, dict):
            return None
        candidates = [
            j
            for j in (resp.get("jobs") or [])
            if isinstance(j, dict)
            and j.get("id")
            and _is_verify_kind(j.get("kind"))
            and _job_targets_this_host(j)
        ]
        candidates.sort(key=lambda j: (-(j.get("priority") or 0), j.get("started_at") or 0))
        by = urllib.parse.quote(str(_urn or ""), safe=":")
        capacity_hold = None
        for job in candidates[: max(1, GATE_LIGHT_TRIES)]:
            job_id = str(job["id"])
            if not _JOB_ID_RE.match(job_id):
                continue
            ccode, cresp = _http("POST", f"/v1/jobs/{job_id}/claim?by={by}", timeout=10)
            if ccode != 200 or not isinstance(cresp, dict) or not cresp.get("claimed"):
                if ccode == 429 and _observe_claim_hold(cresp):
                    return None
                if ccode == 409 and isinstance(cresp, dict) and cresp.get("claim_result"):
                    capacity_hold = cresp
                continue
            claimed = dict(job)
            claimed.update(
                status="claimed",
                claimed_by=_urn,
                claimed_at=cresp.get("ts"),
                claimed_resources={
                    "runtime": cresp.get("claimed_runtime"),
                    "model": cresp.get("claimed_model"),
                    "provider": cresp.get("claimed_provider"),
                    "cost_tier": cresp.get("claimed_cost_tier"),
                },
            )
            # Relabel the held slot with the job id. The target is re-checked:
            # if other workers saturated verify in the claim window, give the
            # job back (no retry burn) and free the "claiming" marker — never
            # hand a job to run_job without a valid verify slot.
            if not acquire_slot(job_id, "verify"):
                release_slot()
                release_without_retry(job_id, {}, "elastic_slots_full")
                claimed = None
                return None
            return claimed
        _observe_claim_hold(capacity_hold)
        return None
    finally:
        if claimed is None:
            release_slot()


def _run_verify_tick() -> bool:
    """One elastic verify claim-and-run tick (mirrors _run_light_tick).

    Slot lifetime: claim_verify_job holds the verify marker; run_job
    relabels it (same class, idempotent) and releases it in its finally.
    The release here is a safety net for a run_job that never reached its
    own finally — os.unlink is idempotent, so the double release is safe.
    """
    job = claim_verify_job()
    if job is None:
        time.sleep(POLL_INTERVAL)
        return False
    try:
        run_job(job)
    finally:
        release_slot()
        try:
            post_job_cleanup(job)
        except Exception as exc:  # noqa: BLE001 -- cleanup never stops claiming
            print(f"[hive-worker:{WORKER_KIND}] verify cleanup failed for {job.get('id')}: {exc!r}", flush=True)
    return True


def _job_targets_this_host(job: dict) -> bool:
    hosts = [str(h).strip().lower() for h in (job.get("eligible_hosts") or []) if str(h).strip()]
    return not hosts or AGENT_HOST.lower() in hosts


_placement_backoff = PlacementBackoff()


def _claim_route() -> str:
    return (ZODER_AGENT if WORKER_KIND == "zeroclaw" else CODEX_MODEL) or WORKER_KIND


def _claim_wait() -> float:
    return _placement_backoff.remaining(AGENT_HOST, _claim_route())


def _observe_claim_hold(response: dict | None) -> bool:
    if not isinstance(response, dict):
        return False
    result = response.get("claim_result")
    if result == ALL_RUNGS_FULL:
        retry_after = response.get("retry_after", "")
        if isinstance(retry_after, str) and retry_after.isascii() and retry_after.isdecimal() and len(retry_after) <= 3:
            _placement_backoff.defer(AGENT_HOST, min(int(retry_after), CAP_SECONDS))
        else:
            _placement_backoff.fail(AGENT_HOST)
    elif isinstance(result, str) and result in CAPACITY_RESULTS:
        _placement_backoff.fail(AGENT_HOST, _claim_route())
    else:
        return False
    return True


def claim_light_job() -> dict | None:
    """Claim the best queued LIGHT job by id while a build holds the host.

    Holds a light slot on success (the caller runs the job, then
    ``release_light_slot``); returns None, slot freed, when nothing was
    claimed. The bus applies its full eligibility to every targeted claim."""
    if _claim_wait() or not acquire_light_slot("claiming"):
        return None
    claimed: dict | None = None
    try:
        code, data = _http("GET", "/v1/jobs?status=queued&limit=200", timeout=10)
        rows = data.get("jobs") if code == 200 and isinstance(data, dict) else None
        candidates = [
            j
            for j in (rows or [])
            if isinstance(j, dict) and j.get("id") and job_weight(j)[0] == "light" and _job_targets_this_host(j)
        ]
        candidates.sort(key=lambda j: (-(j.get("priority") or 0), j.get("started_at") or 0))
        by = urllib.parse.quote(str(_urn or ""), safe=":")
        capacity_hold = None
        for job in candidates[: max(1, GATE_LIGHT_TRIES)]:
            job_id = str(job["id"])
            if not _JOB_ID_RE.match(job_id):
                continue
            ccode, resp = _http("POST", f"/v1/jobs/{job_id}/claim?by={by}", timeout=10)
            if ccode != 200 or not isinstance(resp, dict) or not resp.get("claimed"):
                if ccode == 429 and _observe_claim_hold(resp):
                    return None
                if ccode == 409 and isinstance(resp, dict) and resp.get("claim_result"):
                    capacity_hold = resp
                continue
            claimed = dict(job)
            claimed.update(
                status="claimed",
                claimed_by=_urn,
                claimed_at=resp.get("ts"),
                claimed_resources={
                    "runtime": resp.get("claimed_runtime"),
                    "model": resp.get("claimed_model"),
                    "provider": resp.get("claimed_provider"),
                    "cost_tier": resp.get("claimed_cost_tier"),
                },
            )
            acquire_light_slot(job_id)  # relabel the held slot with the job id
            return claimed
        _observe_claim_hold(capacity_hold)
        return None
    finally:
        # Every path without a claim (empty queue, all refused, bus down,
        # exception) gives the slot back; a claimed job keeps it until the
        # caller's release_light_slot() after run_job.
        if claimed is None:
            release_light_slot()


# ── workspace cleanup and disk gate (operator 2026-11-02) ─────────────────────
# PROTEUS reached 97% with 197 finished job workspaces (385 GB, ~2 GB each:
# cargo target/ dirs and full clones) and ACHILLES held 423 GB in 290: the
# worker kept every workspace and only the scratch reaper's 7-day rule ever
# removed one. The worker now cleans up after itself, but ONLY what is provably
# safe to lose:
#
#   * the job's terminal status was accepted by the bus (patch_job -> 200);
#   * ``git status --porcelain`` is empty (nothing uncommitted or untracked);
#   * every commit reachable from HEAD and from every local branch is reachable
#     from a ref ARGONAS advertises right now (``git ls-remote``), so nothing
#     exists only in this checkout. A head branch that exists on ARGONAS must
#     equal the local one (recorded as evidence on the stub).
#
# Then ignored build output (target/, node_modules, caches, any ignored dir over
# HIVE_WORKER_CLEAN_HEAVY_MB) goes at once and the whole workspace after a grace
# (HIVE_WORKER_CLEAN_GRACE_MIN; failed/cancelled rows keep it for
# HIVE_WORKER_CLEAN_FAILED_GRACE_MIN so an operator can still look). Dirty or
# unpushed work is NEVER deleted: the workspace gets a ``.hive-stranded`` file
# (an untracked file, so the reaper's git-dirty guard also keeps it) and a log
# line. A check that cannot run (ARGONAS unreachable) is not a verdict: it is
# retried at the next sweep and nothing is deleted meanwhile.
#
# Continuations never reuse a workspace: every doctor continuation / grind /
# review job is a NEW job id, so a new ``WORKSPACE_ROOT/<id>`` cloned fresh from
# the branch on ARGONAS; a re-claim of the SAME id moves any old checkout aside
# (``_rescue_workspace``) instead of reading it. The doctor reads a workspace
# only for its own host's review children (``_child_workspace``) and falls back
# to its git cache, which holds every pushed commit.
#
# Each scheduled workspace has a small JSON stub in ``WORKSPACE_ROOT/.hive-clean``
# (status, head, branch, verification, sizes); it outlives the workspace by
# HIVE_WORKER_CLEAN_STUB_HOURS so "where did job X's checkout go" has an answer.
CLEAN_ENABLED = os.environ.get("HIVE_WORKER_CLEAN", "1") == "1"
CLEAN_GRACE_SEC = float(os.environ.get("HIVE_WORKER_CLEAN_GRACE_MIN", "120")) * 60
CLEAN_FAILED_GRACE_SEC = float(os.environ.get("HIVE_WORKER_CLEAN_FAILED_GRACE_MIN", "1440")) * 60
CLEAN_STUB_SEC = float(os.environ.get("HIVE_WORKER_CLEAN_STUB_HOURS", "24")) * 3600
CLEAN_HEAVY_BYTES = int(float(os.environ.get("HIVE_WORKER_CLEAN_HEAVY_MB", "100")) * 1024 * 1024)
CLEAN_SWEEP_INTERVAL = float(os.environ.get("HIVE_WORKER_CLEAN_SWEEP_SEC", "60"))
#: Ignored directories removed after a clean, pushed job whatever their size.
HEAVY_DIR_NAMES = frozenset(
    {
        "target",
        "node_modules",
        ".venv",
        "venv",
        "build",
        "dist",
        "_build",
        "__pycache__",
        ".pytest_cache",
        ".mypy_cache",
        ".ruff_cache",
        ".tox",
        ".nox",
        ".gradle",
        ".cache",
        ".next",
        ".turbo",
        ".parcel-cache",
    }
)
#: Disk gate: between jobs, claim nothing while the workspace filesystem is
#: more than DISK_MAX_PCT used (df's Use%) or has less than MIN_FREE_GB free.
DISK_MAX_PCT = float(os.environ.get("HIVE_WORKER_DISK_MAX_PCT", "92"))
MIN_FREE_GB = float(os.environ.get("HIVE_WORKER_MIN_FREE_GB", "15"))
#: Clone size assumed for a repo this host has not measured yet.
REPO_SIZE_GB_DEFAULT = float(os.environ.get("HIVE_WORKER_REPO_SIZE_GB", "2"))
#: The fleet scratch reaper, run once (``--apply``, its own in-use guards) when
#: the disk gate trips; at most once per DISK_REAP_INTERVAL per host.
REAPER_BIN = os.environ.get("HIVE_WORKER_REAPER", "ncz-scratch-reaper")
DISK_REAP_INTERVAL = float(os.environ.get("HIVE_WORKER_DISK_REAP_SEC", "3600"))
DISK_REAP_TIMEOUT = float(os.environ.get("HIVE_WORKER_DISK_REAP_TIMEOUT", "1800"))
_GIB = 1024**3
STRANDED_FILE = ".hive-stranded"

#: job id -> (terminal status, result asked to preserve the workspace), set by
#: patch_job when the bus accepted a terminal status; consumed by the cleanup.
_terminal_posted: dict[str, tuple[str, bool]] = {}


def _clean_dir() -> str:
    return os.path.join(os.path.realpath(WORKSPACE_ROOT), ".hive-clean")


def job_workspace(job_id: str) -> str | None:
    """``WORKSPACE_ROOT/<job_id>`` when it is a real directory directly under the
    resolved root, else None. Derived from the id alone (never a stored path):
    a symlink, a ``..`` or an absolute id names nothing."""
    if not isinstance(job_id, str) or not _JOB_ID_RE.fullmatch(job_id):
        return None
    root = os.path.realpath(WORKSPACE_ROOT)
    path = os.path.join(root, job_id)
    try:
        info = os.lstat(path)
    except OSError:
        return None
    import stat as _stat

    if not _stat.S_ISDIR(info.st_mode):
        return None
    if os.path.realpath(path) != path or os.path.dirname(path) != root:
        return None
    return path


def _inside(path: str, root: str) -> bool:
    """True when ``path`` (resolved) is strictly below ``root`` (resolved)."""
    real_root = os.path.realpath(root)
    real = os.path.realpath(path)
    if real == real_root:
        return False
    try:
        return os.path.commonpath([real, real_root]) == real_root
    except ValueError:
        return False


def safe_rmtree(path: str, root: str, *, raise_errors: bool = False) -> bool:
    """Remove ``path`` only when it is a real directory strictly inside ``root``.

    The path is resolved first and compared with the resolved root, so a
    symlink pointing out of the root is refused, and a symlink itself is never
    followed (``shutil.rmtree`` unlinks links inside the tree, never their
    targets). Returns True when the directory is gone afterwards."""
    try:
        info = os.lstat(path)
    except FileNotFoundError:
        return True
    except OSError:
        if raise_errors:
            raise
        return False
    import stat as _stat

    if _stat.S_ISLNK(info.st_mode) or not _stat.S_ISDIR(info.st_mode):
        return False
    if os.path.realpath(path) != os.path.abspath(path) or not _inside(path, root):
        return False
    try:
        shutil.rmtree(path)
    except OSError as exc:
        if raise_errors:
            raise
        print(
            f"[hive-worker:{WORKER_KIND}] cleanup: could not remove {path}: {exc}",
            flush=True,
        )
    return not os.path.lexists(path)


def _cleanup_target(job_id: str, path: str, original: os.stat_result | None = None) -> bool:
    workspace = job_workspace(job_id)
    if workspace is None or os.path.realpath(path) != path or not os.path.isdir(path):
        return False
    if path != workspace and not _inside(path, workspace):
        return False
    # Recursive chown also crosses bind mounts, including same-device mounts.
    # Refuse repair if the mount table is unavailable or any mount lies here.
    try:
        if original is not None and not os.path.samestat(original, os.lstat(path)):
            return False
        with open("/proc/self/mountinfo", encoding="utf-8") as mounts:
            for line in mounts:
                encoded = line.split()[4]
                mount = re.sub(r"\\([0-7]{3})", lambda m: chr(int(m[1], 8)), encoded)
                if mount == path or mount.startswith(path + "/"):
                    return False
    except (OSError, IndexError):
        return False
    return True


CLEAN_REPAIR_TIMEOUT = 60
_REPAIR_MAX_IMAGES = 3
_REPAIR_BASE_IMAGES = ("busybox", "alpine", "debian", "ubuntu", "fedora", "ubi-minimal")


def _repair_command(path: str, step: str, argv: list[str]):
    try:
        result = subprocess.run(
            argv, stdin=subprocess.DEVNULL, capture_output=True, text=True,
            timeout=CLEAN_REPAIR_TIMEOUT,
        )
        outcome = f"exit={result.returncode}"
    except (OSError, subprocess.TimeoutExpired) as exc:
        result = None
        outcome = f"{type(exc).__name__} errno={getattr(exc, 'errno', None)}"
    print(f"[hive-worker:{WORKER_KIND}] cleanup repair {path}: {step} {outcome}", flush=True)
    return result if result is not None and result.returncode == 0 else None


def _repair_workspace_owner(
    job_id: str, path: str, brief: str = "", original: os.stat_result | None = None,
) -> bool:
    if not _cleanup_target(job_id, path, original):
        print(f"[hive-worker:{WORKER_KIND}] cleanup repair {path}: refused path", flush=True)
        return False
    uid = os.getuid()
    owner = f"{uid}:{os.getgid()}"
    chown = ["chown", "-hRP", "--", owner]
    sudo, timeout = shutil.which("sudo"), shutil.which("timeout")
    if sudo and timeout and _repair_command(
        path, "sudo chown", [timeout, "--kill-after=4s", "55s", sudo, "-n", *chown, path],
    ) is not None:
        return True

    brief_words = set(re.findall(r"[\w./:@-]+", brief))
    for engine in ("docker", "podman"):
        executable = shutil.which(engine)
        if not executable or any(c in path for c in ",:\n\r"):
            continue
        cli = [executable, "--host=unix:///var/run/docker.sock"] if engine == "docker" else [
            executable, "--remote=false",
        ]
        images = _repair_command(
            path, f"{engine} local images", [*cli, "images", "--no-trunc", "--format",
                                              "{{.Repository}}:{{.Tag}} {{.ID}}"],
        )
        if images is None:
            continue
        candidates = []
        for line in images.stdout.splitlines():
            fields = line.split()
            if len(fields) != 2 or not re.fullmatch(r"(?:sha256:)?[a-f0-9]{64}", fields[1]):
                continue
            tag, image_id = fields
            if tag == "<none>:<none>":
                continue
            base = tag.rsplit(":", 1)[0].rsplit("/", 1)[-1]
            preferred = tag in brief_words or tag.removesuffix(":latest") in brief_words
            rank = 0 if preferred else 1 if base in _REPAIR_BASE_IMAGES else 2
            candidates.append((rank, tag, image_id.removeprefix("sha256:")))
        image_ids = dict.fromkeys(image_id for _, _, image_id in sorted(candidates))
        # Rootless Podman's default mapping gives container root the caller's host identity.
        container_owner = "0:0" if engine == "podman" and uid != 0 else owner
        mount = (["--mount", f"type=bind,src={path},dst=/workspace,bind-recursive=disabled"]
                 if engine == "docker" else ["--volume", f"{path}:/workspace:private"])
        for image_id in list(image_ids)[:_REPAIR_MAX_IMAGES]:
            if not _cleanup_target(job_id, path, original):
                return False
            name = f"hive-clean-{uuid.uuid4().hex}"
            if _repair_command(path, f"{engine} chown", [
                *cli, "run", "--rm", "--name", name, "--pull=never", "--network=none",
                "--read-only", "--security-opt=no-new-privileges", "--cap-drop=ALL",
                "--cap-add=CHOWN", "--cap-add=DAC_OVERRIDE", "--cap-add=FOWNER",
                "--user=0:0", *mount, "--entrypoint=chown", f"sha256:{image_id}",
                "-hRP", "--", container_owner, "/workspace",
            ]) is not None:
                return True
            # A timed-out client can leave the container running on the engine.
            _repair_command(path, f"{engine} remove repair container", [*cli, "rm", "-f", name])
    return False


def _remove_job_path(job_id: str, path: str, brief: str = "") -> dict | None:
    try:
        original = os.lstat(path)
    except FileNotFoundError:
        return None
    if not _cleanup_target(job_id, path):
        raise OSError(errno.EINVAL, "cleanup path refused", path)
    try:
        if safe_rmtree(path, WORKSPACE_ROOT, raise_errors=True):
            return
    except PermissionError as exc:
        warning = _cleanup_warning(path, exc)
        if not _repair_workspace_owner(job_id, path, brief, original):
            raise
        if _cleanup_target(job_id, path, original) and safe_rmtree(path, WORKSPACE_ROOT, raise_errors=True):
            return warning
    raise OSError(errno.EIO, "workspace removal refused or incomplete", path)


def _cleanup_warning(path: str, exc: Exception) -> dict:
    warning = {"path": path, "errno": getattr(exc, "errno", None), "error": type(exc).__name__}
    print(f"[hive-worker:{WORKER_KIND}] cleanup warning {path}: {warning['error']} errno={warning['errno']}", flush=True)
    return warning


def _report_cleanup_warning(job_id: str, warning: dict, claimant: str, retry_count: int | None) -> bool:
    try:
        code, _ = _http("PATCH", f"/v1/jobs/{job_id}/cleanup-warning", {
            **warning, "claimed_by": claimant, "retry_count": retry_count,
        }, timeout=10)
        if code == 200:
            return True
        print(f"[hive-worker:{WORKER_KIND}] job {job_id}: cleanup warning update returned {code}", flush=True)
    except Exception as exc:
        _cleanup_warning(warning["path"], exc)
    return False


def tree_bytes(path: str) -> int:
    """Allocated bytes under ``path``; symlinks are counted, never followed."""
    total = 0
    stack = [path]
    while stack:
        current = stack.pop()
        try:
            with os.scandir(current) as entries:
                for entry in entries:
                    try:
                        st = entry.stat(follow_symlinks=False)
                    except OSError:
                        continue
                    total += getattr(st, "st_blocks", 0) * 512 or st.st_size
                    if entry.is_dir(follow_symlinks=False):
                        stack.append(entry.path)
        except OSError:
            continue
    return total


def _ws_git(workdir: str, *args: str, env: dict | None = None, stdin: str | None = None, timeout: int = 120):
    return _job_subprocess_run(
        ["git", "--no-optional-locks", "-C", workdir, *args],
        capture_output=True,
        text=True,
        input=stdin,
        env=env,
        timeout=timeout,
    )


def workspace_push_state(workdir: str, repo_url: str, head_branch: str | None = None, env: dict | None = None) -> dict:
    """Is everything in ``workdir`` safe on ARGONAS?

    ``state`` is ``safe`` (clean, and every local commit is reachable from a ref
    ARGONAS advertises), ``stranded`` (uncommitted/untracked files, or commits
    ARGONAS does not have) or ``unknown`` (the check itself could not run; never
    a reason to delete). ``reason`` says why; ``head``/``remote_head`` are the
    evidence."""
    out: dict = {"state": "unknown", "reason": "", "head": None, "remote_head": None}
    if env is None:
        try:
            env = fleet_git_env(repo_url, os.environ.copy())
        except Exception:  # noqa: BLE001 -- credential helper is best effort here
            env = None
        env = env or os.environ.copy()
    try:
        status = _ws_git(workdir, "status", "--porcelain", env=env)
        if status.returncode != 0:
            out["reason"] = f"git status failed: {_cap_text(status.stderr.strip(), 200)}"
            return out
        if status.stdout.strip():
            out.update(
                state="stranded",
                reason=f"uncommitted changes ({len(status.stdout.splitlines())} entries)",
            )
            return out
        head = _ws_git(workdir, "rev-parse", "--verify", "-q", "HEAD", env=env)
        if head.returncode != 0:
            out["reason"] = "no HEAD commit"
            return out
        out["head"] = head.stdout.strip()
        refusal = guard_push_target(repo_url, where="cleanup check")
        if refusal:
            out["reason"] = refusal
            return out
        remote = _job_subprocess_run(
            ["git", "ls-remote", repo_url],
            capture_output=True,
            text=True,
            env=env,
            timeout=120,
            cwd=workdir,
        )
        if remote.returncode != 0:
            out["reason"] = f"ls-remote failed: {_cap_text(remote.stderr.strip(), 200)}"
            return out
        tips: dict[str, str] = {}
        for line in remote.stdout.splitlines():
            parts = line.split("\t", 1)
            if len(parts) != 2 or parts[1].endswith("^{}"):
                continue
            sha, ref = parts[0].strip(), parts[1].strip()
            if ref.startswith(("refs/heads/", "refs/tags/")) and re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", sha):
                tips[ref] = sha
        if head_branch:
            out["remote_head"] = tips.get(f"refs/heads/{head_branch}")
            local = _ws_git(workdir, "rev-parse", "--verify", "-q", f"refs/heads/{head_branch}", env=env)
            local_sha = local.stdout.strip() if local.returncode == 0 else None
            out["local_head_branch"] = local_sha
            if out["remote_head"] and local_sha and out["remote_head"] != local_sha:
                # Not a verdict by itself (ARGONAS may have moved on), but it is
                # recorded; the reachability check below decides.
                out["head_branch_mismatch"] = True
        shas = sorted(set(tips.values()))
        present: list[str] = []
        if shas:
            batch = _ws_git(workdir, "cat-file", "--batch-check", env=env, stdin="\n".join(shas) + "\n")
            if batch.returncode != 0:
                out["reason"] = "cat-file failed"
                return out
            for line in batch.stdout.splitlines():
                parts = line.split()
                if len(parts) >= 2 and parts[1] in ("commit", "tag"):
                    present.append(parts[0])
        missing = _ws_git(
            workdir,
            "rev-list",
            "--max-count=1",
            "--stdin",
            "HEAD",
            "--branches",
            env=env,
            stdin="".join(f"^{sha}\n" for sha in present),
        )
        if missing.returncode != 0:
            out["reason"] = f"rev-list failed: {_cap_text(missing.stderr.strip(), 200)}"
            return out
        if missing.stdout.strip():
            out.update(
                state="stranded",
                reason=f"commit {missing.stdout.strip()[:12]} is not on ARGONAS",
            )
            return out
        out.update(state="safe", reason="clean; every local commit is on ARGONAS")
        return out
    except (OSError, subprocess.SubprocessError) as exc:
        out["reason"] = f"check failed: {type(exc).__name__}: {exc}"[:200]
        return out


def prune_heavy_dirs(workdir: str, env: dict | None = None, *, remove=None) -> int:
    """Delete ignored build output inside a clean, pushed workspace.

    Only paths git reports as IGNORED are candidates (tracked source is never
    one), each must resolve inside ``workdir`` and not be a symlink, and it is
    removed when its name is a known build/cache dir or it is over
    CLEAN_HEAVY_BYTES. Returns the bytes freed."""
    listing = _ws_git(
        workdir,
        "ls-files",
        "--others",
        "--ignored",
        "--exclude-standard",
        "--directory",
        "-z",
        env=env,
    )
    if listing.returncode != 0:
        return 0
    freed = 0
    for rel in listing.stdout.split("\0"):
        rel = rel.rstrip("/")
        if not rel or rel == ".git" or rel.startswith(".git/"):
            continue
        path = os.path.join(workdir, rel)
        if not os.path.isdir(path) or os.path.islink(path) or not _inside(path, workdir):
            continue
        size = tree_bytes(path)
        if os.path.basename(rel) not in HEAVY_DIR_NAMES and size < CLEAN_HEAVY_BYTES:
            continue
        if (remove(path) if remove is not None else safe_rmtree(path, workdir)):
            freed += size
    return freed


def _write_json_atomic(path: str, data: dict) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=os.path.dirname(path), prefix=".tmp-")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(data, fh, sort_keys=True)
        os.replace(tmp, path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(tmp)
        raise


def _repo_sizes_path() -> str:
    return os.path.join(_clean_dir(), "repo-sizes.json")


def record_repo_size(slug: str | None, size: int) -> None:
    if not slug or size <= 0:
        return
    path = _repo_sizes_path()
    try:
        with open(path, encoding="utf-8") as fh:
            sizes = json.load(fh)
        if not isinstance(sizes, dict):
            sizes = {}
    except (OSError, ValueError):
        sizes = {}
    sizes[slug] = int(size)
    with contextlib.suppress(OSError):
        _write_json_atomic(path, sizes)


def repo_size_estimate(slug: str | None) -> int:
    """Bytes a fresh workspace for ``slug`` is expected to need on this host."""
    try:
        with open(_repo_sizes_path(), encoding="utf-8") as fh:
            sizes = json.load(fh)
        value = int(sizes.get(slug or "", 0)) if isinstance(sizes, dict) else 0
    except (OSError, ValueError, TypeError):
        value = 0
    return value if value > 0 else int(REPO_SIZE_GB_DEFAULT * _GIB)


def mark_stranded(job_id: str, workdir: str, status: str, reason: str) -> None:
    """Leave the workspace in place, with a note for the reaper and operator."""
    note = {
        "job_id": job_id,
        "status": status,
        "reason": reason,
        "host": AGENT_HOST,
        "marked_at": _iso_utc(time.time()),
    }
    with contextlib.suppress(OSError):
        _write_json_atomic(os.path.join(workdir, STRANDED_FILE), note)
    print(
        f"[hive-worker:{WORKER_KIND}] job {job_id}: workspace STRANDED, kept at {workdir}: {reason}",
        flush=True,
    )


def _stub_path(job_id: str) -> str:
    return os.path.join(_clean_dir(), f"{job_id}.json")


def _record_cleanup_warning(stub: dict, warning: dict) -> None:
    stub["cleanup_warning"] = warning
    stub["cleanup_warning_attempts"] = stub.get("cleanup_warning_attempts", 0) + 1
    reported = _report_cleanup_warning(
        stub["job_id"], warning, stub["claimant"], stub.get("retry_count"),
    )
    stub["cleanup_warning_pending"] = not reported and stub["cleanup_warning_attempts"] < 3


def _strand_cleanup(stub: dict, workdir: str, warning: dict) -> None:
    reason = f"cleanup of {warning['path']} failed ({warning['error']}, errno={warning['errno']})"
    mark_stranded(stub["job_id"], workdir, stub["status"], reason)
    stub.pop("delete_after", None)
    stub.update(state="stranded", note=reason, size_bytes=tree_bytes(workdir))
    _record_cleanup_warning(stub, warning)


def post_job_cleanup(job: dict, now: float | None = None) -> dict | None:
    """Schedule (or refuse) cleanup of a finished job's workspace.

    Runs after run_job returned. Returns the stub written, or None when the
    workspace is left alone (cleanup off, no accepted terminal status, no
    workspace)."""
    now = time.time() if now is None else now
    job_id = str(job.get("id") or "")
    posted = _terminal_posted.pop(job_id, None)
    if not CLEAN_ENABLED or KEEP_WORKSPACE or str(job.get("kind", "")).startswith(VERIFY_KIND_PREFIX):
        return None
    workdir = job_workspace(job_id)
    if workdir is None:
        return None
    if posted is None:
        # Released (queued), or the terminal PATCH was not accepted: the row is
        # not settled, so neither is the workspace. The reaper's rules apply.
        print(
            f"[hive-worker:{WORKER_KIND}] job {job_id}: no accepted terminal status; workspace kept",
            flush=True,
        )
        return None
    # ``workspace_preserved`` on the row (a failed delivery/clone) only means
    # "look here": the same push check decides, with the long failed grace.
    status, preserve = posted
    repo_url = resolve_repo_url(job) or ""
    head_branch = job.get("head_branch") or None
    state = (
        workspace_push_state(workdir, repo_url, head_branch)
        if repo_url
        else {
            "state": "unknown",
            "reason": "no repo url",
        }
    )
    stub = {
        "job_id": job_id,
        "status": status,
        "repo": repo_slug(job),
        "repo_url": repo_url,
        "head_branch": head_branch,
        "host": AGENT_HOST,
        "claimant": _urn,
        "retry_count": job.get("retry_count"),
        "finished_at": now,
        "workspace_preserved": preserve,
        "check": state,
    }
    with contextlib.suppress(OSError):
        ident = os.lstat(workdir)
        # The directory's identity: a later claim of the same id moves this
        # checkout aside and clones afresh at the same path, and the sweep must
        # never mistake that live clone for the one scheduled here.
        stub["dev"], stub["ino"] = ident.st_dev, ident.st_ino
    if state["state"] == "stranded":
        mark_stranded(job_id, workdir, status, state["reason"])
        stub["state"] = "stranded"
    else:
        short = status in ("done", "needs-review") and not preserve
        grace = CLEAN_GRACE_SEC if short else CLEAN_FAILED_GRACE_SEC
        stub["delete_after"] = now + grace
        if state["state"] == "safe":
            size = tree_bytes(workdir)
            stub["size_bytes"] = size
            record_repo_size(stub["repo"], size)
            stub["state"] = "scheduled"

            def remove(path):
                try:
                    warning = _remove_job_path(job_id, path, job.get("description") or "")
                except Exception as exc:
                    _strand_cleanup(stub, workdir, _cleanup_warning(path, exc))
                    return False
                if warning:
                    _record_cleanup_warning(stub, warning)
                return True

            stub["heavy_freed_bytes"] = prune_heavy_dirs(
                workdir, remove=lambda path: stub["state"] != "stranded" and remove(path),
            )
        else:
            stub["state"] = "pending-verify"
        if stub["state"] != "stranded":
            print(
                f"[hive-worker:{WORKER_KIND}] job {job_id}: workspace {stub['state']} "
                f"(freed {stub.get('heavy_freed_bytes', 0) // (1024 * 1024)} MB now, "
                f"delete after {grace / 60:.0f} min): {state['reason']}",
                flush=True,
            )
    _write_json_atomic(_stub_path(job_id), stub)
    return stub


def finish_job_cleanup(job: dict) -> None:
    job_id = job.get("id") or ""
    posted = _terminal_posted.get(job_id)
    try:
        post_job_cleanup(job)
    except Exception as exc:
        _terminal_posted.pop(job_id, None)
        path = os.path.join(WORKSPACE_ROOT, job_id)
        warning = _cleanup_warning(path, exc)
        if posted is None or not _JOB_ID_RE.fullmatch(job_id):
            return
        stub = {"job_id": job_id, "status": posted[0], "claimant": _urn,
                "retry_count": job.get("retry_count"), "finished_at": time.time()}
        try:
            workdir = job_workspace(job_id)
            if workdir is not None:
                _strand_cleanup(stub, workdir, warning)
            else:
                _record_cleanup_warning(stub, warning)
            _write_json_atomic(_stub_path(job_id), stub)
        except Exception as record_error:
            _cleanup_warning(path, record_error)


def forget_cleanup(job_id: str) -> None:
    """Cancel any cleanup scheduled for ``job_id`` (it is being claimed again).

    Waits for a sweep that is handling this stub right now, so the new run
    never starts while its old checkout is being removed."""
    if not _JOB_ID_RE.fullmatch(job_id or ""):
        return
    path = _stub_path(job_id)
    if not os.path.exists(path):
        return
    try:
        fd = os.open(path + ".lock", os.O_RDWR | os.O_CREAT, 0o600)
    except OSError:
        return
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        with contextlib.suppress(OSError):
            os.unlink(path)
    finally:
        os.close(fd)


@contextlib.contextmanager
def _try_lock(path: str):
    """Non-blocking exclusive flock on ``path``; yields False when held elsewhere."""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            yield False
            return
        try:
            yield True
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


def sweep_workspace_cleanup(now: float | None = None, *, pressure: bool = False) -> int:
    """Delete workspaces whose grace expired (re-checked first); expire stubs.

    ``pressure`` (the disk gate tripped) ignores the grace for ``done`` rows,
    never the safety checks. Several workers share a host's root, so each stub
    is handled under its own lock. Returns how many workspaces were removed."""
    now = time.time() if now is None else now
    removed = skipped = skipped_bytes = 0
    clean_dir = _clean_dir()
    try:
        names = sorted(os.listdir(clean_dir))
    except OSError:
        return 0
    for name in names:
        if not name.endswith(".json"):
            continue
        job_id = name[: -len(".json")]
        if not _JOB_ID_RE.fullmatch(job_id):
            continue
        path = os.path.join(clean_dir, name)
        with _try_lock(path + ".lock") as locked:
            if not locked:
                continue
            try:
                with open(path, encoding="utf-8") as fh:
                    stub = json.load(fh)
            except (OSError, ValueError):
                continue
            if not isinstance(stub, dict):
                continue
            state = stub.get("state")
            workdir = job_workspace(job_id)
            if stub.get("cleanup_warning_pending") and stub.get("claimant"):
                _record_cleanup_warning(stub, stub["cleanup_warning"])
                with contextlib.suppress(OSError):
                    _write_json_atomic(path, stub)
            if state in ("deleted", "stranded"):
                if state == "stranded" and workdir is not None and stub.get("cleanup_warning"):
                    skipped += 1
                    skipped_bytes += int(stub.get("size_bytes") or 0)
                stamp = float(stub.get("deleted_at") or stub.get("finished_at") or now)
                # A stranded stub stays while its workspace does: it is the record.
                if (state == "deleted" or workdir is None) and now - stamp >= CLEAN_STUB_SEC:
                    with contextlib.suppress(OSError):
                        os.unlink(path)
                    with contextlib.suppress(OSError):
                        os.unlink(path + ".lock")
                continue
            if state not in ("scheduled", "pending-verify"):
                continue
            due = now >= float(stub.get("delete_after") or 0)
            urgent = pressure and stub.get("status") == "done" and not stub.get("workspace_preserved")
            if not due and not urgent:
                continue
            if workdir is None:
                stub.update(state="deleted", deleted_at=now, note="workspace already gone")
                with contextlib.suppress(OSError):
                    _write_json_atomic(path, stub)
                continue
            try:
                ident = os.lstat(workdir)
                same = (ident.st_dev, ident.st_ino) == (stub.get("dev"), stub.get("ino"))
            except OSError:
                same = False
            if not same:
                # Not the checkout this stub scheduled (the id was claimed again
                # and cloned afresh): never touch it; drop the stale schedule.
                stub.update(state="deleted", deleted_at=now, note="superseded by a new checkout")
                with contextlib.suppress(OSError):
                    _write_json_atomic(path, stub)
                continue
            try:
                check = workspace_push_state(workdir, str(stub.get("repo_url") or ""), stub.get("head_branch"))
            except Exception as exc:
                stub.setdefault("claimant", _urn)
                _strand_cleanup(stub, workdir, _cleanup_warning(workdir, exc))
                skipped += 1
                skipped_bytes += stub["size_bytes"]
                with contextlib.suppress(OSError):
                    _write_json_atomic(path, stub)
                continue
            stub["recheck"] = check
            if check["state"] == "stranded":
                mark_stranded(job_id, workdir, str(stub.get("status")), check["reason"])
                stub["state"] = "stranded"
            elif check["state"] == "safe":
                stub.setdefault("claimant", _urn)
                try:
                    warning = _remove_job_path(job_id, workdir)
                except Exception as exc:
                    _strand_cleanup(stub, workdir, _cleanup_warning(workdir, exc))
                    skipped += 1
                    skipped_bytes += stub["size_bytes"]
                else:
                    if warning:
                        _record_cleanup_warning(stub, warning)
                    removed += 1
                    stub.update(state="deleted", deleted_at=now)
                    print(
                        f"[hive-worker:{WORKER_KIND}] job {job_id}: workspace removed "
                        f"({int(stub.get('size_bytes') or 0) // (1024 * 1024)} MB)",
                        flush=True,
                    )
            # unknown: keep, retry at the next sweep
            with contextlib.suppress(OSError):
                _write_json_atomic(path, stub)
    if skipped:
        print(
            f"[hive-worker:{WORKER_KIND}] cleanup sweep skipped {skipped} workspace(s), "
            f"{skipped_bytes} bytes measured",
            flush=True,
        )
    return removed


def _existing_probe(path: str) -> str:
    """The nearest EXISTING ancestor of ``path`` (itself when it exists).

    The space preflight runs before the clone creates
    ``WORKSPACE_ROOT/<job_id>``; statvfs on the not-yet-existing directory
    raises FileNotFoundError. Walking up to the nearest existing ancestor
    (the pre-existing workspace root) measures the filesystem the clone
    will land on without inventing a directory.
    """
    probe = os.path.realpath(path)
    while not os.path.exists(probe) and os.path.dirname(probe) != probe:
        probe = os.path.dirname(probe)
    return probe


def disk_usage(path: str | None = None) -> tuple[float, int]:
    """(Use% as df reports it, bytes available to this user) for ``path``'s fs."""
    probe = _existing_probe(path or WORKSPACE_ROOT)
    st = os.statvfs(probe)
    used = (st.f_blocks - st.f_bfree) * st.f_frsize
    avail = st.f_bavail * st.f_frsize
    pct = 100.0 * used / (used + avail) if used + avail else 100.0
    return pct, avail


def disk_full(path: str | None = None) -> str:
    """Why the workspace filesystem is too full to take a job, or ""."""
    try:
        pct, avail = disk_usage(path)
    except OSError as exc:
        return f"disk check failed: {exc}"
    free_gb = avail / _GIB
    if pct > DISK_MAX_PCT or free_gb < MIN_FREE_GB:
        return f"disk {pct:.0f}% used, {free_gb:.1f} GB free (limits {DISK_MAX_PCT:.0f}% / {MIN_FREE_GB:.0f} GB)"
    return ""


# --- Accelerator telemetry (operator 2026-11-03) -------------------------------
# The heartbeat carries what GPUs / NPUs the host has and how busy they are, so
# the dashboard host card shows them. Read-only and cheap: sysfs plus one
# bounded `nvidia-smi` query, cached so twenty-second heartbeats do not spawn it
# every time. Nothing here can fail a heartbeat.
ACCEL_SYSFS = os.environ.get("HIVE_ACCEL_SYSFS", "/sys")
ACCEL_TTL = float(os.environ.get("HIVE_ACCEL_TTL", "30"))
_ACCEL_VENDORS = {"0x10de": "NVIDIA", "0x1002": "AMD", "0x8086": "Intel"}
_accel_cache: dict = {"at": 0.0, "value": []}
_npu_prev: dict = {}


def _sysfs_text(path: str) -> str:
    try:
        with open(path, encoding="utf-8", errors="replace") as fh:
            return fh.read().strip()
    except OSError:
        return ""


def _accel_driver(devdir: str) -> str:
    try:
        return os.path.basename(os.readlink(os.path.join(devdir, "driver")))
    except OSError:
        return ""


def _nvidia_gpus() -> list[dict]:
    try:
        out = _job_subprocess_run(
            [
                "nvidia-smi",
                "--query-gpu=name,utilization.gpu,memory.used,memory.total,temperature.gpu",
                "--format=csv,noheader,nounits",
            ],
            capture_output=True,
            text=True,
            timeout=5,
        ).stdout
    except (OSError, subprocess.SubprocessError):
        return []
    gpus = []
    for line in out.splitlines():
        parts = [x.strip() for x in line.split(",")]
        if len(parts) < 5:
            continue

        def num(v: str) -> float | None:
            try:
                return float(v)
            except ValueError:
                return None

        gpus.append(
            {
                "kind": "gpu",
                "vendor": "NVIDIA",
                "name": parts[0],
                "driver": "nvidia",
                "util_pct": num(parts[1]),
                "mem_used_mb": num(parts[2]),
                "mem_total_mb": num(parts[3]),
                "temp_c": num(parts[4]),
            }
        )
    return gpus


def _drm_gpus() -> list[dict]:
    """AMD / Intel display GPUs from sysfs (NVIDIA comes from nvidia-smi)."""
    gpus = []
    for card in sorted(glob.glob(os.path.join(ACCEL_SYSFS, "class/drm/card[0-9]*"))):
        if "-" in os.path.basename(card):
            continue  # connector nodes such as card0-DP-1
        dev = os.path.join(card, "device")
        vendor = _ACCEL_VENDORS.get(_sysfs_text(os.path.join(dev, "vendor")).lower(), "")
        if vendor in ("", "NVIDIA"):
            continue
        entry: dict = {"kind": "gpu", "vendor": vendor, "name": f"{vendor} GPU", "driver": _accel_driver(dev)}
        busy = _sysfs_text(os.path.join(dev, "gpu_busy_percent"))
        if busy.isdigit():
            entry["util_pct"] = float(busy)
        used = _sysfs_text(os.path.join(dev, "mem_info_vram_used"))
        total = _sysfs_text(os.path.join(dev, "mem_info_vram_total"))
        if used.isdigit() and total.isdigit():
            entry["mem_used_mb"] = round(int(used) / 1048576, 1)
            entry["mem_total_mb"] = round(int(total) / 1048576, 1)
        gpus.append(entry)
    return gpus


def _npus(now: float) -> list[dict]:
    """NPU / VPU devices from /sys/class/accel (Intel intel_vpu, AMD amdxdna)."""
    npus = []
    for acc in sorted(glob.glob(os.path.join(ACCEL_SYSFS, "class/accel/accel[0-9]*"))):
        dev = os.path.join(acc, "device")
        vendor = _ACCEL_VENDORS.get(_sysfs_text(os.path.join(dev, "vendor")).lower(), "unknown")
        driver = _accel_driver(dev)
        name = {"intel_vpu": "Intel NPU", "amdxdna": "AMD XDNA NPU"}.get(driver, f"{vendor} accelerator")
        entry: dict = {"kind": "npu", "vendor": vendor, "name": name, "driver": driver}
        busy_us = _sysfs_text(os.path.join(dev, "npu_busy_time_us"))
        if busy_us.isdigit():
            key = os.path.basename(acc)
            prev = _npu_prev.get(key)
            _npu_prev[key] = (now, int(busy_us))
            if prev and now > prev[0]:
                entry["util_pct"] = round(
                    min(100.0, max(0.0, (int(busy_us) - prev[1]) / ((now - prev[0]) * 1e6) * 100)), 1
                )
        npus.append(entry)
    return npus


def accelerators(now: float | None = None) -> list[dict]:
    """GPUs and NPUs on this host with utilisation where the driver exposes it."""
    now = time.time() if now is None else now
    if _accel_cache["at"] and now - _accel_cache["at"] < ACCEL_TTL:
        return _accel_cache["value"]
    try:
        found = _nvidia_gpus() + _drm_gpus() + _npus(now)
    except Exception:  # telemetry must never break a heartbeat
        found = []
    _accel_cache["at"] = now
    _accel_cache["value"] = found
    return found


def workspace_space_error(job: dict, *, workdir: str | None = None) -> str:
    """A clear refusal when this host cannot hold the job's clone, else "".

    ``workdir`` is the ``WORKSPACE_ROOT/<job_id>`` this run would clone into.
    It is used only to find the filesystem the clone actually lands on: the
    probe walks UP from it to the nearest existing ancestor. That ancestor is
    the pre-existing ``WORKSPACE_ROOT`` on every deployment -- the directory
    does not exist yet when the gate runs (the clone is what creates it), and
    it sits on the same filesystem as ``WORKSPACE_ROOT`` by construction (the
    workspace guard above guarantees the workdir lives under the root), so
    measuring it measures exactly what the pre-change gate measured. A test
    that repoints ``WORKSPACE_ROOT`` at a ``tempfile.TemporaryDirectory`` --
    or a deployment that puts workspaces on a dedicated disk -- therefore sees
    the filesystem that actually holds the clone, not the root filesystem
    where the import-time ``WORKSPACE_ROOT`` constant resolved. The live
    default (``workdir=None``) probes ``WORKSPACE_ROOT`` verbatim."""
    need = repo_size_estimate(repo_slug(job))
    probe = WORKSPACE_ROOT if not workdir else _existing_probe(workdir)
    try:
        _pct, avail = disk_usage(probe)
    except OSError as exc:
        return f"disk_full: cannot stat {probe}: {exc}"
    floor = int(MIN_FREE_GB * _GIB)
    if avail - need < floor:
        return (
            f"disk_full: {avail / _GIB:.1f} GB free on the {WORKSPACE_ROOT} "
            f"filesystem; the {repo_slug(job) or 'job'} workspace needs about "
            f"{need / _GIB:.1f} GB plus the {MIN_FREE_GB:.0f} GB floor "
            "(HIVE_WORKER_MIN_FREE_GB); not cloning on this host"
        )
    return ""


def _reaper_path() -> str | None:
    found = shutil.which(REAPER_BIN)
    if found:
        return found
    local = os.path.expanduser(os.path.join("~/.local/bin", os.path.basename(REAPER_BIN)))
    return local if os.path.isfile(local) and os.access(local, os.X_OK) else None


def run_scratch_reaper(now: float | None = None) -> int | None:
    """Run ``ncz-scratch-reaper --apply`` once for this host, if installed.

    One run per DISK_REAP_INTERVAL across every worker on the host (a stamp
    file under a shared lock), so eight workers tripping together start one
    reaper. The reaper keeps its own in-use guards (busy markers, process cwd,
    git dirty/unpushed, age). Returns its exit code, or None when not run."""
    now = time.time() if now is None else now
    binary = _reaper_path()
    if not binary:
        return None
    stamp = os.path.join(_clean_dir(), ".reaper-last")
    with _try_lock(stamp + ".lock") as locked:
        if not locked:
            return None
        try:
            if now - os.path.getmtime(stamp) < DISK_REAP_INTERVAL:
                return None
        except OSError:
            pass
        with contextlib.suppress(OSError):
            with open(stamp, "w", encoding="utf-8") as fh:
                fh.write(f"{os.getpid()}\n")
        print(f"[hive-worker:{WORKER_KIND}] disk gate: running {binary} --apply", flush=True)
        try:
            done = _job_subprocess_run(
                [binary, "--apply"],
                capture_output=True,
                text=True,
                timeout=DISK_REAP_TIMEOUT,
            )
        except (OSError, subprocess.SubprocessError) as exc:
            print(f"[hive-worker:{WORKER_KIND}] disk gate: reaper failed: {exc}", flush=True)
            return None
        tail = (done.stdout or done.stderr or "").strip().splitlines()[-3:]
        print(
            f"[hive-worker:{WORKER_KIND}] disk gate: reaper exit={done.returncode} " + " | ".join(tail),
            flush=True,
        )
        return done.returncode


def disk_gate(now: float | None = None, *, free_space: bool = True) -> str:
    """The disk gate for the claim loop: "" to claim, else the reason.

    When the gate is shut and ``free_space`` is set (the claim loop sets it on
    the trip and then at most every DISK_REAP_INTERVAL while it stays shut),
    the worker first frees what it safely can -- its own expired and ``done``
    workspaces, then one scratch-reaper run -- and checks again."""
    reason = disk_full()
    if not reason or not free_space:
        return reason
    sweep_workspace_cleanup(now, pressure=True)
    run_scratch_reaper(now)
    return disk_full()


def argonas_auth_state() -> str:
    ok = _argonas_auth["ok"]
    return "unknown" if ok is None else ("ok" if ok else "fail")


def _cgroup_has_other_processes() -> bool:
    """Keep a shared engine child alive even after this worker becomes idle."""
    try:
        with open("/proc/self/cgroup", encoding="ascii") as handle:
            group = next(line.split(":", 2)[2].strip() for line in handle if line.startswith("0::"))
        root = os.path.join("/sys/fs/cgroup", group.lstrip("/"))
        if not os.path.isdir(root):
            return True
        seen = False

        def _walk_error(error: OSError) -> None:
            raise error

        for directory, _, filenames in os.walk(root, onerror=_walk_error):
            if "cgroup.procs" not in filenames:
                continue
            seen = True
            with open(os.path.join(directory, "cgroup.procs"), encoding="ascii") as handle:
                if any(int(pid) != os.getpid() for pid in handle.read().split()):
                    return True
        return not seen
    except (OSError, StopIteration, ValueError):
        # Unknown cgroup layout: defer the restart rather than risk its children.
        return True


def restart_after_source_update() -> None:
    """Exit only between claims; systemd then loads the installed revision."""
    if not AUTO_RESTART:
        return
    try:
        changed = os.stat(__file__).st_mtime_ns != SOURCE_MTIME_NS
    except OSError:
        return
    if changed and not _cgroup_has_other_processes():
        print(
            f"[hive-worker:{WORKER_KIND}] source updated; restarting while idle",
            flush=True,
        )
        raise SystemExit(75)


_ROUTE_RELOADER = route_reload.RouteReloader.from_env()


_STARTUP_CODEX_REVIEWER = os.environ.get("HIVE_CODEX_REVIEWER")


def reload_route_at_boundary() -> None:
    """Apply a changed route file to the NEXT job (called only between claims).

    HIVE_ROUTE_FILE unset: no-op. A running job never sees a mid-job change
    because this runs only on the single claim loop, before a claim. An
    invalid file keeps the previous route (all of it: a failure while applying
    restores what was in force); the reason rides the heartbeat.
    """
    global ZODER_LADDER, ZODER_AGENT, ZODER_REVIEWER
    if not _ROUTE_RELOADER.enabled:
        return
    try:
        route = _ROUTE_RELOADER.poll()
        if route is None:
            return
        agent = route.get("HIVE_ZODER_AGENT", "")
        reviewer = route.get("HIVE_ZODER_REVIEWER", "")
        codex_reviewer = route.get("HIVE_CODEX_REVIEWER", "")
        if (
            (agent and forbidden_model(agent))
            or (reviewer and forbidden_model(reviewer))
            or (codex_reviewer and forbidden_model(codex_reviewer))
            or (reviewer and _codex_model_name(reviewer) in CODEX_AUTHORIZATION_MODELS)
            or (codex_reviewer and _codex_model_name(codex_reviewer) in CODEX_AUTHORIZATION_MODELS)
        ):
            _ROUTE_RELOADER.reject("forbidden route")
            print(f"[hive-worker:{WORKER_KIND}] route reload rejected: forbidden route", flush=True)
            return
        previous = (ZODER_LADDER, ZODER_AGENT, ZODER_REVIEWER, os.environ.get("HIVE_CODEX_REVIEWER"))
        try:
            ZODER_LADDER = [rung for rung in route["HIVE_ZODER_LADDER"].split(",") if rung]
            if agent:
                ZODER_AGENT = agent
            if reviewer:
                ZODER_REVIEWER = reviewer
            # a route that omits it returns the reviewer to what the unit started with
            wanted = codex_reviewer or _STARTUP_CODEX_REVIEWER
            if wanted:
                os.environ["HIVE_CODEX_REVIEWER"] = wanted
            else:
                os.environ.pop("HIVE_CODEX_REVIEWER", None)
            reset_agent_models_cache()
        except Exception:
            ZODER_LADDER, ZODER_AGENT, ZODER_REVIEWER = previous[0], previous[1], previous[2]
            if previous[3] is None:
                os.environ.pop("HIVE_CODEX_REVIEWER", None)
            else:
                os.environ["HIVE_CODEX_REVIEWER"] = previous[3]
            raise
        _ROUTE_RELOADER.accept()
        print(
            f"[hive-worker:{WORKER_KIND}] route reloaded for the next job "
            f"(ladder={','.join(ZODER_LADDER)} hash={_ROUTE_RELOADER.applied_hash[:12]})",
            flush=True,
        )
    except Exception as exc:  # noqa: BLE001 -- a reload failure never stops claiming
        _ROUTE_RELOADER.reject("reload failed")
        print(f"[hive-worker:{WORKER_KIND}] route reload error: {exc!r}", flush=True)


def _signal(signum, frame):
    global _running
    print(f"[hive-worker:{WORKER_KIND}] signal {signum} -- shutting down", flush=True)
    _running = False


signal.signal(signal.SIGTERM, _signal)
signal.signal(signal.SIGINT, _signal)


def _claim_response(headers) -> dict | None:
    result = headers.get("X-Hive-Claim-Result")
    if result == ALL_RUNGS_FULL or result in CAPACITY_RESULTS:
        return {"claim_result": result, "retry_after": headers.get("Retry-After", "")}
    return None


def _http(method: str, path: str, body: dict | None = None, timeout: float = 15) -> tuple[int, dict | None]:
    if not HIVE_URL:
        # No baked-in bus (operator rule 2026-10-29): an unset HIVE_URL is an
        # unreachable bus, never a relative-URL ValueError out of a job.
        print(
            f"[hive-worker:{WORKER_KIND}] http refused {method} {path}: HIVE_URL is not set",
            flush=True,
        )
        return 0, None
    url = f"{HIVE_URL}{path}"
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method, headers={"content-type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read()
            if r.status == 204:
                return r.status, _claim_response(r.headers)
            return r.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as e:
        if e.code in (409, 429) and e.headers and (hold := _claim_response(e.headers)):
            return e.code, hold
        try:
            return e.code, json.loads(e.read())
        except Exception:
            return e.code, None
    except Exception as e:
        print(f"[hive-worker:{WORKER_KIND}] http error {method} {path}: {e}", flush=True)
        return 0, None


def registered_models() -> dict:
    """The models this worker is configured to launch, for /v1/agents/register.

    A zeroclaw worker used to register the literal string 'zoder', which says
    nothing about what it runs. It now registers the configured coder (author)
    and reviewer aliases' real models -- the ones `zoder agents` lists for
    this host -- so the bus's agent roster names the fleet's actual models.
    Unknown routes are omitted (never a placeholder).

    A codex worker serves the whole ladder it can dispatch on: the host default
    plus the per-job resolver's allowed rungs (CODEX_ALLOWED_MODELS). It does
    NOT register the authorization-gated rungs (gpt-6.2-astra / legacy
    gpt-6-astra): those only ever run on a job that carries an explicit
    codex_model_authorization naming them, so advertising them as always-served
    would tell the bus that an unauthorised pin will be honoured. Registering
    the ladder is what stops the bus from warning
    'preferred_model_not_served' for a pinned terra or sol job.
    """
    if WORKER_KIND != "zeroclaw":
        models = [CODEX_MODEL]
        for name in CODEX_ALLOWED_MODELS:
            if name not in models:
                models.append(name)
        return {"model": CODEX_MODEL, "models": models}
    primary = ""
    if ZODER_AGENT and not forbidden_model(ZODER_AGENT):
        primary = launch_model(ZODER_AGENT) or ""
    reviewer_alias = ZODER_REVIEWER or ZODER_REVIEWER_ALT
    reviewer = launch_model(reviewer_alias) or ""
    if not primary:
        # No author pin: this host's first ladder rung is what it launches, so
        # register that model rather than nothing (and never 'zoder').
        first_rung = ZODER_LADDER[0] if ZODER_LADDER else ""
        if first_rung:
            primary = launch_model(first_rung) or ""
    models: list[str] = []
    for model in (primary, reviewer):
        if model and model not in models:
            models.append(model)
    return {"model": primary or None, "models": models}


def register() -> None:
    global _urn
    driver = _find_driver("zoder" if WORKER_KIND == "zeroclaw" else "codex")
    if not os.path.isfile(driver) or not os.access(driver, os.X_OK):
        print(
            f"[hive-worker:{WORKER_KIND}] driver unavailable; refusing registration",
            flush=True,
        )
        raise SystemExit(2)
    if not _driver_supports_verified_delivery(driver):
        print(
            f"[hive-worker:{WORKER_KIND}] driver lacks verified-delivery CLI contract; refusing registration",
            flush=True,
        )
        raise SystemExit(2)
    caps = [
        "python",
        "git",
        "bash",
        "linux-compile",
        WORKER_KIND,
        "verified-git-delivery",
    ]
    if ELASTIC_SLOTS_ENABLED:
        # Elastic verify admission (2026-11-24): the bus also requires spare
        # verify slots in the heartbeat metadata, so this never admits a
        # saturated worker. verify-only semantics stay unchanged.
        caps.append(elastic_slots.VERIFY_HEADROOM_CAPABILITY)
    if WORKER_KIND == "zeroclaw" and _driver_supports_strict_routes(driver):
        try:
            load_strict_routes()
            caps.append("strict-rescue-routes")
        except ValueError:
            pass
    launches = registered_models()
    # ATTRIBUTION AT REGISTRATION (2026-11-21): the Codex worker registers its
    # TOOL family ('codex'), never 'local' -- it is ChatGPT-plan work via OAuth,
    # zero marginal cost, not a local model. zeroclaw workers keep 'local'
    # (they run whatever the host ladder resolves).
    reg_provider = "codex" if WORKER_KIND == "codex" else "local"
    body = {
        "runtime": WORKER_KIND,
        "kind": WORKER_KIND,
        "host": AGENT_HOST,
        "instance": f"hive-worker-{WORKER_KIND}-{os.environ.get('HIVE_WORKER_SLOT', '1')}",
        "pid": os.getpid(),
        "model": launches["model"],
        "models": launches["models"],
        "provider": reg_provider,
        "autonomy_level": "autonomous",
        "capabilities": caps,
        "version": "hive_worker.py/2",
        # The stable slot lets the bus replace stale registrations on restart;
        # job UUIDs still isolate workspaces.
        "metadata": {
            "driver": WORKER_KIND,
            BOUNDS_PROTOCOL: True,
            "workspace_root": WORKSPACE_ROOT,
            "slot": os.environ.get("HIVE_WORKER_SLOT", "1"),
            "authored_by": ZODER_AGENT if WORKER_KIND == "zeroclaw" else "codex",
            "reviewed_by": ZODER_REVIEWER if WORKER_KIND == "zeroclaw" else "",
            "accelerators": accelerators(),
        },
    }
    code, resp = _http("POST", "/v1/agents/register", body)
    if code == 200 and resp:
        _urn = resp["urn"]
        print(
            f"[hive-worker:{WORKER_KIND}] registered urn={_urn} models={launches['models']}",
            flush=True,
        )
    else:
        print(
            f"[hive-worker:{WORKER_KIND}] register failed code={code} resp={resp}",
            flush=True,
        )
        sys.exit(1)


def _set_current_model(model: str | None) -> None:
    """Record the model this worker is running (None or "" = between jobs).

    Set from the command the worker ACTUALLY built, never inferred later, so
    the heartbeat's ``current_model`` cannot drift from what is running. The
    agent registration keeps its own ``model`` (the host default).
    """
    global _current_model
    _current_model = str(model or "").strip()


def current_model() -> str | None:
    """The model this worker is running right now, or None between jobs."""
    return _current_model or None


#: Proactive reaping (2026-11-03, deployed behaviour ported here). The reaper
#: itself is a host tool; the worker only records what it did and reports it, and
#: the supervisor's ``host_health`` tool and the doctor's disk pass read exactly
#: these fields from the heartbeat metadata.
REAP_ENABLED = os.environ.get("HIVE_WORKER_REAP", "1") != "0"
REAP_TOP_KEPT = 5
REAPER_HEARTBEAT_FIELDS = (
    "reaper_last_run",
    "reaper_exit",
    "reaper_error",
    "reaper_freed_bytes",
    "disk_pct_before",
    "disk_pct_after",
    "reap_trigger",
    "reap_request_honored",
    "reaper_top_kept",
)


def _write_json_atomic(path: str, data: dict) -> None:
    """Write ``data`` to ``path`` atomically (temp file in the same directory)."""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=os.path.dirname(path), prefix=".tmp-")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(data, fh, sort_keys=True)
        os.replace(tmp, path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(tmp)
        raise


def _reaper_state_path() -> str:
    return os.path.join(_clean_dir(), "reaper-state.json")


def reaper_state() -> dict:
    """The host's last reaper run (shared by every worker on the host), or {}."""
    try:
        with open(_reaper_state_path(), encoding="utf-8") as fh:
            data = json.load(fh)
    except (OSError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def _disk_pct() -> float | None:
    """Use% of the workspace filesystem, one decimal, or None when unreadable."""
    try:
        return round(disk_usage()[0], 1)
    except OSError:
        return None


def _reap_summary(stdout: str) -> dict:
    """Freed bytes, refusals and the largest kept items from ``--json`` output."""
    try:
        report = json.loads(stdout or "")
    except ValueError:
        return {"reaper_freed_bytes": None}
    if not isinstance(report, dict):
        return {"reaper_freed_bytes": None}
    kept = [k for k in report.get("kept") or [] if isinstance(k, dict)]
    kept.sort(key=lambda k: k.get("bytes") or 0, reverse=True)
    return {
        "reaper_freed_bytes": report.get("removed_bytes"),
        "reaper_refused": report.get("refused_count"),
        "reaper_top_kept": [
            {key: k.get(key) for key in ("path", "bytes", "kind", "protected_by")} for k in kept[:REAP_TOP_KEPT]
        ],
    }


def reaper_heartbeat_fields() -> dict:
    """Disk and reaper facts for the heartbeat (the supervisor and doctor read them)."""
    st = reaper_state()
    out = {k: st.get(k) for k in REAPER_HEARTBEAT_FIELDS if k in st}
    out["disk_pct"] = _disk_pct()
    out["reap_enabled"] = REAP_ENABLED
    # Only while the disk is STILL above the claim gate: a later cleanup that
    # freed space makes an old ineffective reap irrelevant.
    out["reap_ineffective"] = bool(st.get("reap_ineffective")) and bool(disk_full())
    return out


def heartbeat_metadata() -> dict:
    """The metadata block of one heartbeat (pure enough to assert on)."""
    try:
        reap_facts = reaper_heartbeat_fields()
    except Exception as exc:  # noqa: BLE001 -- facts never stop a heartbeat
        reap_facts = {"reaper_error": f"state unreadable: {exc!r}"[:200]}
    budget = _job_budget
    return {
        BOUNDS_PROTOCOL: True,
        "job_progress": budget.heartbeat_evidence() if budget is not None else None,
        "current_job": _current_job_id,
        # The model this worker is really running right now; the registration's
        # `model` stays the per-host default.
        "current_model": _current_model or None,
        "argonas_auth": argonas_auth_state(),
        "draining": draining(),
        **drain_heartbeat_fields(),
        **_ROUTE_RELOADER.metadata(),
        # Load-aware build gate (2026-11-07): build_busy keeps its string
        # meaning; light_admitted / load / gate_reason / light_running are additive.
        **_gate_facts(),
        # Elastic model/verify slot counts (2026-11-24), additive, flag-gated.
        **elastic_heartbeat_fields(),
        # The disk gate (2026-11-02): non-empty while the workspace
        # filesystem is too full to claim; the dashboard shows DISK-FULL.
        "disk_full": disk_full(),
        # Proactive reaping (2026-11-03): disk_pct and the host's last reaper
        # run, read by the supervisor's host_health and the doctor's disk pass.
        **reap_facts,
        # GPUs / NPUs with utilisation, for the dashboard host card.
        "accelerators": accelerators(),
    }


#: Consecutive rejected renewals tolerated (2026-11-24). A rejection is final at once when the bus CONFIRMS
#: the loss: the job is terminal, another agent holds it, or it was released (queued/offered). Otherwise the job
#: keeps running and the renewal is retried next tick: a bus restart window or a status race (the bus itself
#: answers "claim changed concurrently; retry") must not SIGTERM/SIGKILL a healthy hour-long verify suite.
#: Live 2026-11-24, tydeus: a restart gave one failed renewal (code 0) and a 409 whose confirming read did not
#: settle; the claim-lost flag was set at once and the suite was killed ("exit -1", no summary). 13 of 14 verify
#: failures that day were that. The count only resets on a SUCCESSFUL renewal, so a read that keeps listing
#: this worker as holder buys a longer leash (HELD limit), never an unbounded one.
def _renew_limit(name: str, default: int, ceiling: int) -> int:
    try:
        value = int(os.environ.get(name, "") or default)
    except ValueError:
        value = default
    return max(1, min(value, ceiling))


CLAIM_RENEW_REJECT_LIMIT = _renew_limit("HIVE_WORKER_CLAIM_RENEW_REJECT_LIMIT", 3, 20)
CLAIM_RENEW_HELD_LIMIT = _renew_limit("HIVE_WORKER_CLAIM_RENEW_HELD_LIMIT", 10, 60)
_claim_renewal_rejections: dict[str, int] = {}


def _renewal_rejection_is_final(job_id: str) -> bool:
    """Whether a rejected lease renewal means the claim is really gone (see the note above)."""
    read_code, current = _http("GET", f"/v1/jobs/{job_id}", timeout=10)
    count = _claim_renewal_rejections.get(job_id, 0) + 1
    _claim_renewal_rejections[job_id] = count
    if read_code == 200 and isinstance(current, dict):
        status = str(current.get("status") or "")
        holder = current.get("claimed_by")
        if status in _TERMINAL_PATCH_STATUSES or (holder and holder != _urn):
            return True
        if status and status not in ("claimed", "running"):
            return True  # released or requeued: the bus no longer treats the job as running under this worker
        if holder == _urn:
            return count >= CLAIM_RENEW_HELD_LIMIT
    return count >= CLAIM_RENEW_REJECT_LIMIT


def heartbeat_loop() -> None:
    global _claim_renewal_blocked_id, _maintenance_deadline
    while _running:
        time.sleep(HEARTBEAT_INTERVAL)
        if not _urn:
            continue
        _hb_code, heartbeat = _http(
            "POST",
            "/v1/agents/heartbeat",
            {
                "urn": _urn,
                "metadata": heartbeat_metadata(),
            },
            timeout=10,
        )
        if _hb_code == 200 and isinstance(heartbeat, dict) and heartbeat.get("ack"):
            deadline = (heartbeat.get("directives") or {}).get("drain_deadline")
            _maintenance_deadline = (
                time.monotonic() + deadline - heartbeat["ts"] if deadline is not None else None
            )
        if _hb_code == 404:
            # The bus no longer knows this URN (reaped after a long stall, or a
            # bus restore): without re-registering, the worker 404s here and on
            # /v1/jobs/next forever (observed live 2026-10-16: hydra worker
            # urn:...:70ed36aa hammered 404s for hours). Re-register and carry on.
            print(
                f"[hive-worker:{WORKER_KIND}] heartbeat 404 (agent not registered), re-registering",
                flush=True,
            )
            try:
                register()
            except SystemExit:
                return
            continue
        execution = _execution
        job_id = _current_job_id
        if not job_id or job_id == _claim_renewal_blocked_id:
            continue
        # An agent heartbeat does not refresh the job's 30-minute lease.
        # A same-status PATCH does, without replacing an existing result.
        code, _ = _http(
            "PATCH",
            f"/v1/jobs/{job_id}",
            {
                "status": "claimed",
                "claimed_by": _urn,
            },
            timeout=15,
        )
        if code == 409:
            # Another progress writer may have advanced claimed -> running.
            # Renew that same state, never demote it or revive a finished job.
            read_code, current = _http("GET", f"/v1/jobs/{job_id}", timeout=10)
            if (
                read_code == 200
                and isinstance(current, dict)
                and current.get("status") == "running"
                and current.get("claimed_by") == _urn
                and _current_job_id == job_id
            ):
                code, _ = _http(
                    "PATCH",
                    f"/v1/jobs/{job_id}",
                    {"status": "running", "claimed_by": _urn, "expected_status": "running"},
                    timeout=15,
                )
        if code == 200:
            _claim_renewal_rejections.pop(job_id, None)
        if code in (403, 404, 409) and not _renewal_rejection_is_final(job_id):
            print(
                f"[hive-worker:{WORKER_KIND}] WARNING: claim renewal rejected for {job_id}: code={code}, "
                "not confirmed as lost; keeping the job running",
                flush=True,
            )
        elif code in (403, 404, 409):
            # The bus CONFIRMED the claim was reassigned or the job became terminal/cancelled.
            # Never try to claim it again through this heartbeat.
            if execution is not None and execution is _execution and execution[0] == job_id:
                execution[1].set()
            if execution is _execution and _current_job_id == job_id:
                _claim_renewal_blocked_id = job_id
            print(
                f"[hive-worker:{WORKER_KIND}] WARNING: claim renewal rejected "
                f"for {job_id}: code={code} (provenance="
                f"{_claim_provenance(job_id).get('claimed_model')})",
                flush=True,
            )
        elif code != 200:
            print(
                f"[hive-worker:{WORKER_KIND}] WARNING: claim renewal failed for {job_id}: code={code}",
                flush=True,
            )


# Jobs are submitted only by registered orchestrator agents (bus-enforced,
# require_orchestrator_submitter), so this isn't an adversarial-multi-tenant
# boundary -- but a job's `repo` field still shouldn't be able to point git
# (which inherits this host's SSH agent / credential helpers) at an arbitrary
# host. Only resolve against the known-repo map; never trust a bare URL from
# the job (codex review finding, 2026-09-14).
# URL forms are accepted ONLY when they normalize to a name already in
# REPO_MAP; the clone then uses the REPO_MAP URL, never the job's string. That
# keeps the 2026-09-14 guarantee (no arbitrary hosts) while letting jobs that
# name the repo by its GitLab or ARGONAS URL resolve (4 jobs sat queued as
# no_repo_mapping on 2026-10-03 for exactly this).
_REPO_URL_RES = (
    re.compile(r"^https://gitlab\.com/(?:ncz-os|argonautsystems)/([A-Za-z0-9._-]+?)(?:\.git)?/?$"),
    re.compile(r"^git@gitlab\.com:(?:ncz-os|argonautsystems)/([A-Za-z0-9._-]+?)(?:\.git)?$"),
    re.compile(r"^(?:ssh://)?(?:root|jasonperlow)@192\.168\.207\.101[:/]+mnt/datapool/git/([A-Za-z0-9._-]+?)\.git/?$"),
)


_REGISTRY_TTL_SECONDS = 300.0
_registry_cache: dict[str, tuple[float, str | None]] = {}


def _registry_clone_block(slug: str) -> dict | None:
    """The registry's ``clone`` block for ``slug`` (cached), or None."""
    now = time.time()
    cached = _registry_cache.get(slug)
    if cached and now - cached[0] < _REGISTRY_TTL_SECONDS:
        return cached[1]
    clone: dict | None = None
    try:
        code, body = _http("GET", f"/v1/repos/{slug}", timeout=10)
        if code == 200 and isinstance(body, dict):
            raw = body.get("clone")
            if isinstance(raw, dict):
                clone = raw
    except Exception:
        clone = None
    _registry_cache[slug] = (now, clone)
    return clone


def _registry_repo_url(slug: str) -> str | None:
    """Resolve a repo slug to its PRIVATE ARGONAS clone URL, or None.

    The bus serves the authoritative, auto-updating catalog at /v1/repos (built
    from the gitlab PAT + github + ARGONAS + buildkite + R2). REPO_MAP is only a
    bootstrap/offline fallback; without this, every repo not hand-added to
    REPO_MAP is declined as no_repo_mapping (the exact gap 2026-10-16). The URL
    still comes from the *trusted catalog*, never the job string, so the
    2026-09-14 "no arbitrary host" guarantee holds. Cached with a short TTL.

    ONLY ``clone.ssh`` on the ARGONAS host is accepted (2026-10-25, job
    01a17539-d8ca). The previous fallback chain -- ``ssh``, then ``nfs``, then
    the first value of ``clone.remotes`` -- chose a *forge* URL for a repo
    that also lists ARGONAS, and the zoder job's branch was pushed to public
    GitLab. ``clone.remotes``/``clone.forges`` are never consulted now: a
    repo with no ARGONAS ``clone.ssh`` resolves to None, which the caller
    turns into ``failure_reason=no_private_remote`` (fail closed). A
    ``root@`` ARGONAS URL is rewritten to jasonperlow.
    """
    if not slug:
        return None
    return push_policy.resolve_private_clone_url(_registry_clone_block(slug))


def resolve_repo_url(job: dict) -> str | None:
    """The job's ARGONAS (private) clone URL, or None if it has none.

    Whatever the job names -- a bare slug, a GitLab URL, an ARGONAS URL --
    the returned URL is always the registry/REPO_MAP ARGONAS clone as
    jasonperlow. A forge URL is only ever a *name* here, never a target.
    """
    repo = (job.get("repo") or "").strip()
    if not repo:
        return None
    if repo in REPO_MAP:
        return REPO_MAP[repo]
    for rx in _REPO_URL_RES:
        m = rx.match(repo)
        if m:
            slug = m.group(1)
            return REPO_MAP.get(slug) or _registry_repo_url(slug)
    if any(t in repo for t in ("://", "@", "/")):
        # A URL or qualified path that did NOT match a known forge/ARGONAS
        # pattern: refuse. Without this the registry fallback would query the bus
        # with arbitrary URL-shaped slugs (observed live 2026-10-16: GET
        # /v1/repos/https%3A//evil.example/x.git). Only bare slugs are looked up.
        return None
    return _registry_repo_url(repo)


def repo_slug(job: dict) -> str | None:
    """The registry slug a job's ``repo`` field names, or None."""
    repo = (job.get("repo") or "").strip()
    if not repo:
        return None
    if repo in REPO_MAP:
        return "graeae-hive" if repo == "graeae-hive-mind" else repo
    for rx in _REPO_URL_RES:
        m = rx.match(repo)
        if m:
            return m.group(1)
    if any(t in repo for t in ("://", "@", "/")):
        return None
    return repo


def private_remote_failure(job: dict, repo_url: str | None) -> str | None:
    """Why this job has no legal push target, or None when it has one.

    Fleet policy (2026-10-25): the ONLY push target is the registry's ARGONAS
    clone. A repo with no ARGONAS clone fails closed with
    ``failure_reason=no_private_remote`` instead of pushing to a forge.
    """
    if not repo_url:
        return (
            f"no_private_remote: repo {job.get('repo')!r} has no ARGONAS clone "
            f"(ssh://{push_policy.ARGONAS_USER}@{push_policy.ARGONAS_HOST}"
            f"{push_policy.ARGONAS_GIT_ROOT}<repo>.git); automation pushes only "
            "to ARGONAS, never to a public forge"
        )
    reason = push_policy.push_refusal_reason(repo_url)
    if reason:
        return f"no_private_remote: resolved remote is not a legal ARGONAS push target ({reason})"
    return None


# Bus job ids are UUIDv7 (see agent_bus.py uuidv7()). Enforced here because
# job_id is used as a path component below -- an unvalidated id could
# traverse out of WORKSPACE_ROOT via "../" or an absolute path (codex review
# finding, 2026-09-14).
_JOB_ID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")


def _redact_tree(value):
    """redact_secrets applied to every string in a JSON-shaped value."""
    if isinstance(value, str):
        return redact_secrets(value)
    if isinstance(value, dict):
        return {key: _redact_tree(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_redact_tree(item) for item in value]
    return value


# F2 idempotency audit (2026-10-29): ONE terminal patch per (job id, status) per
# process. The bus's auto-retry branch fires on `req.status == "failed"`, not only
# on a transition, so a second `failed` PATCH increments retry_count and requeues a
# job the first patch already failed. run_job's always-terminal except path does
# exactly that after _run_job_inner has already failed the row. Renewals
# (claimed/running) are deliberately NOT deduped: repeating them is the point.
_TERMINAL_PATCH_STATUSES = frozenset({"done", "failed", "cancelled", "needs-review"})
_terminal_patched: set[tuple[str, str]] = set()
_TERMINAL_PATCH_MEMORY = 5000  # long-lived worker: bound the set, oldest first


def _terminal_patch_already_sent(job_id: str, status: str) -> bool:
    """True when this process already sent this exact terminal patch."""
    if status not in _TERMINAL_PATCH_STATUSES or not job_id:
        return False
    return (job_id, status) in _terminal_patched


def _remember_terminal_patch(job_id: str, status: str) -> None:
    if status not in _TERMINAL_PATCH_STATUSES or not job_id:
        return
    if len(_terminal_patched) >= _TERMINAL_PATCH_MEMORY:
        # A set has no order; dropping half is enough to keep a multi-day worker
        # from growing without bound, and a dropped entry can only cost one
        # redundant terminal patch (the bus still refuses a second terminal move
        # on a finished row).
        for _ in range(_TERMINAL_PATCH_MEMORY // 2):
            _terminal_patched.pop()
    _terminal_patched.add((job_id, status))


#: How many times a TERMINAL result is offered to the bus, and the base backoff.
#: A transient 5xx / connection error gets another chance; a sustained outage
#: still fails, loudly, after these (2026-11-07: the Oracle outage lost every
#: finish in the window, and one retry would have saved the blips).
TERMINAL_PATCH_ATTEMPTS = 3
TERMINAL_PATCH_BACKOFF_S = 1.0
#: A PATCH answer that means "the bus did not hear you" rather than "no".
#: 0 is `_http`'s connection-error/timeout code.
PATCH_RETRY_CODES = frozenset({0, 500, 502, 503, 504})


def patch_job(job_id: str, status: str, result: dict) -> bool:
    _check_claim()
    if job_id == _claim_renewal_blocked_id:
        return False
    # PATCH /v1/jobs/{id} requires claimed_by to match the job's current
    # claimant (agent_bus.py: "job update requires claimed_by to match the
    # current claimant") -- omitting it 403s every single call (found live
    # on PROTEUS, 2026-09-14: every job ended up stranded in 'claimed'
    # because this worker never sent it).
    # Every free-text field (tail, finalizer/attribution stderr, exception
    # text) is redacted here, once, so no path can post a credential.
    if job_id == _current_job_id and _current_provenance.get("route_selection"):
        result = {**result, "route_selection": dict(_current_provenance["route_selection"])}
    body = {"status": status, "result": _redact_tree(result), "claimed_by": _urn}
    if _terminal_patch_already_sent(job_id, status):
        print(
            f"[hive-worker:{WORKER_KIND}] {job_id}: terminal patch {status} already sent "
            "by this process — skipping the duplicate (it would spend a retry)",
            flush=True,
        )
        _note_terminal_posted(job_id, status, result)
        return True
    if status in ("claimed", "running", "done", "needs-review", "failed"):
        # Provenance-in-progress: the bus serializes claimed_model/provider/
        # runtime/cost_tier, so every renewal keeps reporting the real route
        # instead of the registration-time placeholder. JobUpdate has no
        # claimed_provenance_source column (it would be dropped silently), so
        # send only the four bus fields; the worker-internal source stays in
        # _current_provenance for local diagnostics.
        _claim_prov = _claim_provenance(job_id)
        body.update(
            {
                "claimed_model": _claim_prov.get("claimed_model"),
                "claimed_provider": _claim_prov.get("claimed_provider"),
                "claimed_runtime": _claim_prov.get("claimed_runtime"),
                "claimed_cost_tier": _claim_prov.get("claimed_cost_tier"),
            }
        )
    # TERMINAL RESULT DELIVERY (2026-11-07). A finished job's PATCH sent once is
    # a finished job whose result is lost on a bus blip: live 2026-11-06T17:26Z
    # the Oracle behind /v1/jobs lost its PMON and answered 500 for hours, and
    # every worker that finished in that window left its row claimed with the
    # work thrown away. Only a terminal patch is worth retrying, a 4xx (403, or
    # the 409 a duplicate earns) is an ANSWER and is never retried, and the
    # retries are bounded and short so the slot is not held hostage.
    attempts = TERMINAL_PATCH_ATTEMPTS if status in _TERMINAL_PATCH_STATUSES else 1
    code = 0
    for attempt in range(1, attempts + 1):
        _check_claim()
        if job_id == _claim_renewal_blocked_id:
            return False
        code, _ = _http(
            "PATCH",
            f"/v1/jobs/{job_id}",
            body,
            timeout=15,
        )
        if code == 200 or code not in PATCH_RETRY_CODES:
            break
        if attempt < attempts:
            print(
                f"[hive-worker:{WORKER_KIND}] patch({job_id}, {status}) got code={code}; "
                f"retry {attempt + 1}/{attempts} after {TERMINAL_PATCH_BACKOFF_S * attempt:g}s",
                flush=True,
            )
            time.sleep(TERMINAL_PATCH_BACKOFF_S * attempt)
    if code != 200:
        print(
            f"[hive-worker:{WORKER_KIND}] WARNING: patch({job_id}, {status}) got code={code} -- "
            f"job may be stranded in claimed state",
            flush=True,
        )
    if code == 200:
        if status in ("done", "needs-review"):
            _placement_backoff.clear(AGENT_HOST)
            _placement_backoff.clear(AGENT_HOST, _claim_route())
        _remember_terminal_patch(job_id, status)
        _note_terminal_posted(job_id, status, result)
    return code == 200


def _note_terminal_posted(job_id: str, status: str, result: dict) -> None:
    """Remember an ACCEPTED terminal status for the post-job workspace cleanup."""
    if status not in _TERMINAL_PATCH_STATUSES or not job_id:
        return
    if len(_terminal_posted) >= 1000:
        _terminal_posted.clear()
    preserve = isinstance(result, dict) and bool(result.get("workspace_preserved"))
    _terminal_posted[job_id] = (status, preserve)


def _claim_provenance(job_id: str) -> dict:
    """claimed_* fields for a PATCH about `job_id`: this run's launched route
    when it is the current job, else nothing (never another job's route).

    ``claimed_provenance_source`` ('live_config' / 'static_fallback') is
    worker-internal: the bus JobUpdate schema has no column for it, so callers
    that ride the PATCH body must strip it and send only the four ``claimed_*``
    fields. It is kept in the returned dict for local diagnostics (heartbeat
    renewal logs, result attribution) where the source distinction matters.
    """
    if job_id != _current_job_id or not _current_provenance:
        return {}
    # Never fall back to 'zoder': a route whose model this host cannot resolve
    # reports no model rather than the registration-time placeholder.
    model = _current_provenance.get("model")
    provider = _current_provenance.get("provider")
    tier = _current_provenance.get("cost_tier")
    source = _current_provenance.get("provenance_source")
    observed = _current_provenance.get("observed_model")
    if observed and observed != model:
        # The ledger of this run proves the launched alias was not the model
        # that served the calls (a fallback rung answered instead): claim the
        # model that really ran, so the bus never reports the ladder's intent.
        record = agent_model(observed) or {}
        model = observed
        provider = record.get("provider") or provider
        tier = record.get("cost_tier") or tier
        source = "ledger"
    return {
        "claimed_model": model,
        "claimed_provider": (provider if model else None),
        "claimed_runtime": _current_provenance.get("runtime"),
        "claimed_cost_tier": (tier if model else None),
        "claimed_provenance_source": source,
    }


def _worker_slot() -> str:
    """This worker's slot id (the one the register body already advertises)."""
    return os.environ.get("HIVE_WORKER_SLOT", "1").strip() or "1"


def record_observed_models(models: dict | None) -> None:
    """Store the ledger's author for this job on the running provenance.

    Called as soon as the run's ledger window is readable, so the claim
    PATCH (first one and every renewal) names the model that actually served
    the calls instead of the model the launched alias is configured to use.
    A ledger that agrees with the launched route changes nothing.
    """
    if not isinstance(models, dict):
        return
    author = models.get("author")
    if isinstance(author, str) and author:
        _current_provenance["observed_model"] = author


def release_job(job_id: str, reason: str) -> None:
    # NOT /v1/jobs/{id}/release -- that endpoint is a completely different
    # feature (zc-gate's human-gated "Release & Push" PR workflow, expects a
    # preview bundle already on the job). The real way to decline a claimed
    # job back to the queue is a PATCH to status=queued (same claimed_by
    # requirement as patch_job above), matching the worker_error/note shape
    # observed from the bus's own existing workers (thrash-guard dead-letters
    # a job after 3 such declines).
    patch_job(job_id, "queued", {"worker_error": reason, "via": "hive_worker"})


def release_without_retry(job_id: str, result: dict, reason: str) -> bool:
    """Hand a claimed job back without recording a failed execution."""
    if host_release(reason):
        _placement_backoff.fail(AGENT_HOST)
    released = dict(result)
    released["worker_error"] = reason
    released["via"] = "hive_worker"
    return patch_job(job_id, "queued", released)


def completion_evidence(workdir: str, baseline: str, env: dict) -> dict:
    """Inspect Git, never infer delivered work from model prose or exit status."""

    def git(*args):
        return _job_check_output(
            ["git", "-C", workdir, *args],
            env=env,
            text=True,
            stderr=subprocess.PIPE,
            timeout=60,
        ).strip()

    evidence = {
        "base_sha": baseline,
        "commits": [],
        "files_changed": [],
        "worktree_clean": False,
        "remote_verified": False,
        # Carried for the failure-reason builder (read-only probe of the
        # push transport error); popped out of the bus result by the caller.
        "workdir": workdir,
    }
    try:
        head = git("rev-parse", "HEAD")
        evidence["head_sha"] = head
        entries = _porcelain_entries(workdir, env)
        evidence["untracked_files"] = [path for xy, path in entries if xy == "??"]
        evidence["tracked_worktree_clean"] = all(xy == "??" for xy, _ in entries)
        evidence["worktree_clean"] = not entries
        # Divergent/replaced histories cannot be presented as this job's work.
        git("merge-base", "--is-ancestor", baseline, head)
        evidence["commits"] = git("rev-list", f"{baseline}..{head}").splitlines()
        evidence["files_changed"] = git("diff", "--name-only", baseline, head).splitlines()
        upstream = git("rev-parse", "--symbolic-full-name", "@{upstream}")
        branch = git("symbolic-ref", "--short", "HEAD")
        evidence["branch"] = branch
        remote = git("config", f"branch.{branch}.remote")
        merge = git("config", f"branch.{branch}.merge")
        if remote == "." or not upstream.startswith("refs/remotes/"):
            raise ValueError("upstream must be a remote branch")
        actual = git("ls-remote", "--exit-code", remote, merge).split()
        evidence["remote_ref"] = merge
        evidence["remote_sha"] = actual[0] if actual else None
        evidence["remote_verified"] = evidence["remote_sha"] == head
        evidence["pushed"] = evidence["remote_verified"]
    except (subprocess.SubprocessError, OSError, ValueError) as exc:
        # Bounded, redacted, actionable: the command, its status and the LAST
        # stderr lines -- never a bare exception class name, which told an
        # operator nothing about why the push was rejected.
        stderr = (getattr(exc, "stderr", "") or "") + (getattr(exc, "output", "") or "")
        if not isinstance(stderr, str):
            stderr = ""
        detail = _stderr_tail(stderr.splitlines())
        if isinstance(exc, subprocess.CalledProcessError):
            cmd = exc.cmd if isinstance(exc.cmd, list) else str(exc.cmd).split()
            what = f"`{' '.join(cmd[3:])}` exited {exc.returncode}"
        else:
            what = f"{type(exc).__name__}: {exc}"
        evidence["verification_error"] = _cap_text(f"{what}: {detail}" if detail else what)
    return evidence


def completion_ready(evidence: dict) -> bool:
    return bool(
        evidence.get("commits")
        and evidence.get("files_changed")
        and evidence.get("tracked_worktree_clean") is True
        and evidence.get("remote_verified") is True
        and evidence.get("remote_sha") == evidence.get("head_sha")
    )


# ---------------------------------------------------------------------------
# Codex delivery gate (punchlist J12, incident 2026-11-23; ported from main
# b04639e0c onto the worker line). The worker-owned codex delivery stranded the
# whole commit when the inline review said request_changes for ANY finding --
# low and info included -- and the work existed only in the workspace
# (.hive-stranded marker, no alert; three jobs lost 8-12 files each). The
# control plane blocks only high/blocker/critical; the worker now applies the
# same severity rule, pushes the task branch before the gate can strand
# non-blocking work, and preserves blocking work on a '<branch>-rescued' ref
# before anything is discarded. A stranded delivery is recorded on the bus
# (result.stranded_delivery + a fleet.alert message), never only as a local
# marker. Protected branches stay refused.
#: Mirrors the control plane's BLOCKING_SEVERITIES (hive/cp/reviewer.py on
#: main); a test pins the set so the worker gate cannot drift from that rule.
CODEX_BLOCKING_SEVERITIES = frozenset({"high", "blocker", "critical"})
#: low/medium are the control plane's non-blocking scale; ``info`` (the inline
#: review's advisory level) never blocks a push either. An unknown severity is
#: NOT on this list and fails closed, exactly like the control plane's rank.
CODEX_NON_BLOCKING_SEVERITIES = frozenset({"low", "medium", "info"})
#: Suffix of the holding ref a blocked delivery pushes before any discard.
RESCUED_REF_SUFFIX = "-rescued"
#: Bus topic whose messages the bus emits as events.
STRANDED_ALERT_TOPIC = "fleet.alert"
#: The ONLY verdicts a completed inline review may carry (hive.engine.verdict
#: accepts exactly approve | request_changes | comment). Anything else -- a
#: sentinel such as ``reviewer_unavailable`` or ``error``, an empty string, a
#: bare non-empty word -- is NOT a completed review and fails closed: the commit
#: is rescued, never pushed to the task branch as delivered.
CODEX_COMPLETED_VERDICTS = frozenset({"approve", "comment", "request_changes"})
#: Review statuses that mean the inline review actually finished on this line.
#: ``run_structured_review`` sets ``approved`` / ``request_changes``; ``ok`` is
#: the control-plane spelling. Every other status (review_failed,
#: review_unverified, review_unavailable, nothing_to_review, not_run, error) is
#: NOT a completed review.
CODEX_COMPLETED_REVIEW_STATUSES = frozenset({"ok", "approved", "request_changes"})


def _codex_verdict_word(review) -> str:
    """Normalized verdict word, the same way hive.engine.verdict._word does."""
    raw = review.get("verdict") if isinstance(review, dict) else ""
    return str(raw or "").strip().lower().replace("-", "_").replace(" ", "_")


def codex_finding_severity(finding) -> str:
    """Normalized severity of one inline-review finding (dict or 'sev: text')."""
    if isinstance(finding, dict):
        raw = finding.get("severity") or finding.get("level") or ""
    else:
        raw = str(finding or "").split(":", 1)[0]
    return str(raw or "").strip().lower()


def _codex_findings_items(raw) -> list:
    """Structured finding items from a findings field (list or JSON text).

    The line's ``run_structured_review`` stores findings as TEXT: a JSON-encoded
    list when the payload carried structured findings, prose otherwise. A JSON
    list is decoded back to items; prose is not structured and contributes
    nothing (a request_changes refusal with only prose fails closed).
    """
    if isinstance(raw, list):
        return list(raw)
    if isinstance(raw, str) and raw.strip():
        try:
            decoded = json.loads(raw)
        except ValueError:
            return []
        if isinstance(decoded, list):
            return decoded
    return []


def codex_review_findings(review: dict) -> list:
    """Every structured finding of the inline review: top level plus reviewers'."""
    review = review if isinstance(review, dict) else {}
    out = _codex_findings_items(review.get("findings"))
    for reviewer in review.get("reviewers") or []:
        if isinstance(reviewer, dict):
            out.extend(_codex_findings_items(reviewer.get("findings")))
    # Tuple form (not ``dict | str``) so the isinstance check is valid on every
    # supported interpreter, not only 3.10+; behavior is identical.
    return [f for f in out if isinstance(f, (dict, str)) and f]


def codex_review_completed(review) -> bool:
    """True only for a finished inline review: a completed status AND verdict.

    The verdict must be one of CODEX_COMPLETED_VERDICTS (approve, comment,
    request_changes), normalized the same way hive.engine.verdict._word does.
    A non-empty sentinel verdict (``reviewer_unavailable``, ``error``, ...) is
    NOT a completed review: accepting any truthy string let an unreviewed commit
    push as delivered with zero findings (fail open). This fails closed.
    """
    if not isinstance(review, dict) or not review:
        return False
    if review.get("status") not in CODEX_COMPLETED_REVIEW_STATUSES:
        return False
    return _codex_verdict_word(review) in CODEX_COMPLETED_VERDICTS


def codex_blocking_findings(review: dict) -> list:
    """Findings that block delivery: anything not low/medium/info.

    The same line the control plane draws: only high, blocker and critical
    block; an unknown severity fails closed.
    """
    return [
        f
        for f in codex_review_findings(review)
        if codex_finding_severity(f) not in CODEX_NON_BLOCKING_SEVERITIES
    ]


def codex_push_task_branch(workdir: str, branch: str, repo_url: str, env: dict) -> dict:
    """Push the task branch with upstream tracking; never raises.

    Protected/default branches are refused exactly as the codex sidecar's
    push_branch refuses them, and the ARGONAS push guard runs immediately
    before the push (same contract as finalize_uncommitted_work).
    """
    report: dict = {"status": "push_failed", "pushed": False}
    if (
        not branch
        or branch.lower() in {"main", "master"}
        or branch.lower().startswith(("rollout/", "deploy/", "deployment/"))
    ):
        report["status"] = "push_refused"
        report["error"] = "push refused: a task branch is required"
        return report
    refusal = guard_workspace_push(workdir, env, "origin")
    if refusal:
        report["status"] = "push_refused"
        report["error"] = _cap_text(refusal)
        return report
    try:
        _job_check_output(
            ["git", "-C", workdir, "push", "--set-upstream", "origin", branch],
            env=codex_delivery.fleet_git_env(repo_url, env),
            stderr=subprocess.STDOUT,
        )
    except (subprocess.SubprocessError, OSError) as exc:
        output = getattr(exc, "output", "") or getattr(exc, "stderr", "") or ""
        detail = _stderr_tail((output if isinstance(output, str) else str(output)).splitlines())
        report["error"] = _cap_text(f"push failed: {detail}" if detail else f"push failed: {type(exc).__name__}: {exc}")
        return report
    report["status"] = "pushed"
    report["pushed"] = True
    return report


def codex_push_rescued_ref(workdir: str, branch: str, repo_url: str, env: dict, job_id: str = "") -> dict:
    """Push HEAD to a rescue holding ref before anything is discarded.

    The rescue ref preserves refused committed work on the repository host
    (incident 2026-11-23: the work existed only in the worker tree and was
    lost). It is a holding ref, never the task branch: the task-branch refusal
    for a blocking review -- and for protected branches -- stays in force.
    Never raises.

    Per-job suffix: the plain ``<branch>-rescued`` is used only for jobs without
    an id (tests, ad-hoc runs). A retry or second run on the same branch with a
    diverged commit would otherwise be rejected as non-fast-forward against the
    older rescue commit and left local-only. With a job id the ref is unique per
    run (``<branch>-rescued-<job_id>``) and the push is forced, so an older
    rescue commit can never block the newer one.
    """
    report: dict = {"status": "push_failed", "pushed": False}
    if not branch or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._/-]*", branch):
        report["error"] = "rescue refused: invalid branch name"
        return report
    refusal = guard_workspace_push(workdir, env, "origin")
    if refusal:
        report["status"] = "push_refused"
        report["error"] = _cap_text(refusal)
        return report
    # Normalize the job id ONCE and validate/interpolate that same string, so
    # the charset check and the ref can never disagree (a non-string id whose
    # __str__ passes the regex still yields exactly the validated suffix). The
    # job-id charset deliberately excludes '/' (unlike the branch charset): a
    # job id is a flat identifier (a UUID on this line), and allowing slashes
    # would forge a nested ref. A non-conforming id falls back to the plain
    # holding ref -- intentional, pinned by test, never an unsafe interpolation.
    job_suffix = str(job_id) if job_id else ""
    if job_suffix and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", job_suffix):
        ref = f"refs/heads/{branch}{RESCUED_REF_SUFFIX}-{job_suffix}"
    else:
        ref = f"refs/heads/{branch}{RESCUED_REF_SUFFIX}"
    try:
        _job_check_output(
            ["git", "-C", workdir, "push", "--force", "origin", f"HEAD:{ref}"],
            env=codex_delivery.fleet_git_env(repo_url, env),
            stderr=subprocess.STDOUT,
        )
    except (subprocess.SubprocessError, OSError) as exc:
        output = getattr(exc, "output", "") or getattr(exc, "stderr", "") or ""
        detail = _stderr_tail((output if isinstance(output, str) else str(output)).splitlines())
        report["error"] = _cap_text(f"rescue push failed: {detail}" if detail else f"rescue push failed: {type(exc).__name__}: {exc}")
        return report
    report.update(status="pushed", pushed=True, rescued_ref=ref)
    return report


def apply_codex_delivery_gate(
    workdir: str, job: dict, baseline: str, env: dict, repo_url: str, delivery: dict
) -> dict:
    """Severity rule + push-before-strand on the worker's codex delivery record.

    Runs right after ``codex_delivery.deliver_codex_edits`` (worker commit +
    inline review) and BEFORE anything is stranded or discarded:

    * only high/blocker/critical (or unknown-severity) findings block; a
      request_changes carrying just low/medium/info findings pushes the task
      branch exactly like an approve, with the findings left as follow-up;
    * a completed review is required for any non-blocking push: a failed,
      errored, empty or missing review is treated as blocking -- the commit is
      rescued to the holding ref, never pushed to the task branch, and the
      delivery stays refused;
    * a request_changes verdict with NO structured findings is not a fail-open
      on this line (the inline review stores findings as prose): it is treated
      as blocking and rescued, never pushed as delivered;
    * a blocking review (or failed review) keeps the task branch task-only but
      pushes the commit to ``<branch>-rescued`` so the work is never lost; if
      the task-branch push itself fails, the commit is rescued there too;
    * protected/default branches stay refused, unchanged.

    Always returns a dict. A non-dict ``delivery`` (``None`` from a failed
    ``deliver_codex_edits``, a sentinel, etc.) yields an empty dict, NOT the
    input echoed back: the sole caller reads ``.get("delivered")`` on the
    result immediately, so returning the non-dict input would raise there. The
    empty dict is the caller's "no delivery" value and keeps that path safe.

    Never raises: a gate failure leaves the delivery record as it was, so the
    original disposition (and its error string) still reaches the bus.
    """
    # Always operate on (and return) a dict: a non-dict input yields an empty
    # dict rather than None, so the never-raises guard below can never hand a
    # caller None where a dict is expected (callers treat both as "no delivery").
    if not isinstance(delivery, dict):
        return {}
    if delivery.get("delivered") or delivery.get("read_only"):
        return delivery
    try:
        commit = delivery.get("commit") or {}
        if commit.get("status") != "committed":
            # No worker commit to preserve: never push a branch whose head is
            # whatever happened to be there already.
            return delivery
        review = delivery.get("review") or {}
        if review.get("status") == "review_unavailable" and (delivery.get("push") or {}).get("pushed") is True:
            # The sidecar already pushed the task branch for a later review: the
            # commit is remote, so there is nothing to rescue. If that push did
            # NOT land, fall through -- the committed work is local-only and must
            # be rescued like any other refused delivery, never left stranded.
            return delivery
        on_task, branch = _on_task_branch(workdir, env)
        if branch:
            delivery["branch"] = branch
        if not on_task or not branch:
            delivery["gate"] = {"decision": "protected_branch_refused", "branch": branch}
            return delivery
        review_completed = codex_review_completed(review)
        findings = codex_review_findings(review) if review_completed else []
        blocking = codex_blocking_findings(review) if review_completed else []
        # Fail closed: a request_changes with no structured findings cannot be
        # severity-classified on this line, so it blocks and rescues rather than
        # pushing an unreviewed refusal as delivered.
        unstructured_refusal = (
            review_completed
            and _codex_verdict_word(review) == "request_changes"
            and not findings
        )
        if not review_completed:
            # Failed, errored, empty or missing review -- or a non-completed
            # sentinel verdict (this includes review_unavailable whose sidecar
            # push did NOT land): never push an unreviewed commit to the task
            # branch, and never clear the refusal strings. This branch performs
            # no task push; control falls through to the forced rescue below so
            # the local commit is preserved, never left stranded.
            delivery["gate"] = {"decision": "review_failed", "blocking": ["review_unavailable"]}
        elif not blocking and not unstructured_refusal:
            push = codex_push_task_branch(workdir, branch, repo_url, env)
            delivery["push"] = push
            if push.get("pushed"):
                delivery["gate"] = {
                    "decision": "pushed_non_blocking",
                    "blocking": [],
                    "follow_up_findings": len(findings),
                }
                delivery["delivered"] = True
                delivery["error"] = ""
                delivery["failure_reason"] = ""
            else:
                # The push failed: name the real cause, not the stale
                # review-rejection message, and rescue the commit so it is not
                # lost. The gate decision says push_failed, never pushed: the
                # work did not reach the task branch.
                push_error = str(push.get("error") or "push failed")
                delivery["gate"] = {
                    "decision": "push_failed",
                    "blocking": [],
                    "follow_up_findings": len(findings),
                }
                delivery["error"] = f"codex task-branch push failed: {push_error}"
                delivery["failure_reason"] = "push_failed"
                rescue = codex_push_rescued_ref(workdir, branch, repo_url, env, str(job.get("id") or ""))
                delivery["rescue_push"] = rescue
                if rescue.get("pushed"):
                    delivery["rescued_ref"] = rescue["rescued_ref"]
            return delivery
        else:
            blocking_severities = [codex_finding_severity(f) for f in blocking][:20]
            if unstructured_refusal and not blocking_severities:
                blocking_severities = ["request_changes"]
            delivery["gate"] = {"decision": "blocking_findings", "blocking": blocking_severities}
        rescue = codex_push_rescued_ref(workdir, branch, repo_url, env, str(job.get("id") or ""))
        delivery["rescue_push"] = rescue
        if rescue.get("pushed"):
            delivery["rescued_ref"] = rescue["rescued_ref"]
        return delivery
    except Exception:  # noqa: BLE001 -- the gate must never mask the delivery outcome
        return delivery


def record_stranded_delivery(result: dict, job: dict, workdir: str, delivery: dict | None) -> dict | None:
    """Bus-visible record of a codex delivery that stranded committed work.

    ``result.stranded_delivery`` carries the workspace host and branch (plus
    the rescue ref when one landed), and a ``fleet.alert`` message goes to the
    bus -- the bus emits every published message as an event, so the strand is
    visible beyond the local ``.hive-stranded`` marker. Never raises; an
    unreachable bus leaves ``alert_posted`` false and the result record intact.
    """
    if not isinstance(delivery, dict) or delivery.get("delivered"):
        return None
    # The task branch was already pushed (sidecar push for a later review, or a
    # gate push attempt that landed): the commit is remote, never local-only, so
    # never emit a false stranded alert for it.
    if (delivery.get("push") or {}).get("pushed") is True:
        return None
    commit = delivery.get("commit") or {}
    gate = delivery.get("gate") or {}
    has_work = commit.get("status") == "committed"
    if not has_work and gate.get("decision") == "protected_branch_refused":
        # A protected-branch refusal only strands work when the workspace holds
        # some: commits beyond the baseline, tracked edits, or new untracked
        # files. These come from completion_evidence, where `commits` and
        # `untracked_files` are always lists (rev-list / porcelain output), so
        # bool() is a safe emptiness test. The caller spreads that evidence into
        # `result` (via **bus_evidence) BEFORE invoking this record, so the
        # fields reflect the live git state at call time, never a stale snapshot.
        # A read-only job -- or one that failed before editing anything -- on a
        # default branch has none of these and must not write .hive-stranded or
        # post a false fleet.alert.
        has_work = (
            bool(result.get("commits"))
            or bool(result.get("untracked_files"))
            or result.get("tracked_worktree_clean") is False
        )
    if not has_work:
        return None
    job_id = str(job.get("id") or "")
    failure_reason = str(result.get("failure_reason") or delivery.get("failure_reason") or "codex_delivery_failed")
    record = {
        "host": AGENT_HOST,
        "workspace": workdir,
        "branch": str(delivery.get("branch") or ""),
        "reason": failure_reason,
        "rescued_ref": str(delivery.get("rescued_ref") or ""),
        "alert_posted": False,
    }
    result["stranded_delivery"] = record
    if record["rescued_ref"]:
        result["rescued_ref"] = record["rescued_ref"]
    mark_stranded(job_id, workdir, str(result.get("failure_reason") or failure_reason), record["reason"])
    if _urn:
        text = (
            f"stranded delivery: job {job_id} on {AGENT_HOST}: branch {record['branch'] or '?'} "
            f"kept in {workdir}"
            + (
                f"; work preserved at {record['rescued_ref']}"
                if record["rescued_ref"]
                else "; work is local only"
            )
        )
        try:
            code, _ = _http(
                "POST",
                "/v1/messages",
                {
                    "from_urn": _urn,
                    "topic": STRANDED_ALERT_TOPIC,
                    "payload": {
                        "text": text,
                        "kind": "stranded_delivery",
                        "severity": "warning",
                        "job_id": job_id,
                        "host": AGENT_HOST,
                        "branch": record["branch"],
                        "rescued_ref": record["rescued_ref"],
                    },
                },
                timeout=10,
            )
            record["alert_posted"] = code == 200
        except Exception:  # noqa: BLE001 -- the record must survive a dead bus
            record["alert_posted"] = False
    return record


# ---------------------------------------------------------------------------
# Delivery finalizer (2026-10-04). On 2026-10-03 a zoder loop edited the right
# files on the task branch (122 changed lines, a new module and tests) but
# never ran `git commit`/`git push`, so every iteration's --check gate saw
# check_passed=false and the job was marked failed; the work survived only
# because it was recovered by hand. Before judging the loop outcome we now
# rescue substantive uncommitted work: stage the EXPLICIT changed paths only
# (never `git add -A`), commit, and push the task branch. Build junk and
# credential-looking files are never committed; a finalizer failure is
# recorded but never masks the loop's original outcome.
_MAX_RESCUE_FILE_BYTES = 1_000_000
# A repo with no .gitignore for target/, node_modules/ or a venv can present
# thousands of "changed" paths. Never sweep more than this many surviving paths
# (overridable via HIVE_FINALIZER_MAX_FILES), and never even parse a porcelain
# listing bigger than _MAX_PORCELAIN_ENTRIES entries.
_MAX_RESCUE_FILES = 200
_MAX_PORCELAIN_ENTRIES = 5000
_IGNORED_PATH_SUFFIXES = (".pyc", ".log")
_SECRET_PATH_RES = (
    re.compile(r"(^|/)\.env($|\.)", re.IGNORECASE),
    re.compile(r"\.(key|pem)$", re.IGNORECASE),
    re.compile(r"(^|/)id_[^/]*$"),
)
_SECRET_CONTENT_RE = re.compile(r"(?i)(api[_-]?key|secret|token)\s*[=:]\s*\S{16,}")


def _finalizer_ignored(path: str) -> bool:
    if path.endswith(_IGNORED_PATH_SUFFIXES):
        return True
    if "__pycache__" in path.split("/"):
        return True
    return os.path.basename(path).startswith(".opencode")


# Untracked scratch the finalizer must never rescue (2026-10-26). A stopped job's
# finalizer pushed a commit holding only .tmp/tmp.*/{run/wayland-0.lock,socket,
# socket-wait,schemas/*}; other jobs left build/tmp/.tmp*/ledger.jsonl,
# build/tmp/*.lock, short/.tmp*/ledger.jsonl and zoder switch-transfer json under
# build/tmp. These rules apply to UNTRACKED paths only: a tracked file that changed
# is the job's work wherever it lives. The repo's own .gitignore already hides
# ignored paths from `git status`, and the finalizer never uses `git add -f`/`-A`.
_SCRATCH_DIR_NAMES = frozenset({"tmp", ".tmp"})
_SCRATCH_DIR_PREFIXES = (".tmp",)
_SCRATCH_BASENAME_RES = (
    re.compile(r"\.lock$"),
    # socket, socket-wait, socket_1, socket.0 -- not socket.c or sockets.md
    re.compile(r"^socket(?:$|[-_][^.]*$|\.\d+$)"),
    re.compile(r"\.sock$"),
)
# Lockfiles that ARE deliverables when a job adds them. Best effort: any other
# untracked *.lock is skipped as scratch, recorded in finalizer.skipped, and left
# in the preserved workspace (operator rule 2026-10-26: *.lock is scratch).
_REAL_LOCKFILES = frozenset(
    {
        "Cargo.lock",
        "poetry.lock",
        "uv.lock",
        "Pipfile.lock",
        "yarn.lock",
        "flake.lock",
        "Gemfile.lock",
        "composer.lock",
        "bun.lock",
        "pdm.lock",
        "mix.lock",
        "pubspec.lock",
        "deno.lock",
        "pixi.lock",
    }
)
# rye / pip-tools style: requirements.lock, requirements-dev.lock, ...
_REAL_LOCKFILE_RE = re.compile(r"^requirements[-_.\w]*\.lock$")


def _finalizer_scratch(path: str) -> bool:
    """Whether a path NEW to the repo is scratch (tmp dirs, locks, sockets)."""
    parts = path.split("/")
    for part in parts[:-1]:
        if part in _SCRATCH_DIR_NAMES or part.startswith(_SCRATCH_DIR_PREFIXES):
            return True
    base = parts[-1]
    if base in _REAL_LOCKFILES or _REAL_LOCKFILE_RE.match(base):
        return False
    return any(rx.search(base) for rx in _SCRATCH_BASENAME_RES)


# A loop that exits on one of these signals (directly, or as 128+N after its own
# handler ran) was STOPPED by an operator or the host, not failed on its merits.
_STOP_SIGNALS = (signal.SIGTERM, signal.SIGINT, signal.SIGKILL, signal.SIGHUP, signal.SIGQUIT)


def stopped_by_signal(exit_code: int | None, timed_out: bool = False) -> str | None:
    """Name of the stop signal that ended the loop, or None.

    A worker timeout kills with SIGKILL but reports exit_code -1 and timed_out; it
    is the job running out of time, not a stop, so it is never reported here."""
    if timed_out or not isinstance(exit_code, int) or isinstance(exit_code, bool):
        return None
    for sig in _STOP_SIGNALS:
        if exit_code in (-int(sig), 128 + int(sig)):
            return sig.name
    return None


def _finalizer_nested_repo(workdir: str, path: str) -> bool:
    """Whether an untracked status entry is the ROOT of another git work tree.

    `git status` lists a nested worktree or clone (a directory holding a
    ``.git`` file or directory) as ONE untracked ``<dir>/`` entry, and
    `git add -- <dir>/` stages it as a gitlink (mode 160000): a pointer to a
    commit that only this workspace has, never its content. Live 2026-11-02
    (continuation 01a19f6d): a loop's ``.hive-base-<sha>`` base checkout and
    ``.merge-probe`` merge probe, both `git worktree add`-ed inside the work
    tree, were committed that way and the diff named them without the slash,
    so the finalizer failed with committed_unexpected_paths. A gitlink is never
    a deliverable, so such an entry is skipped; a plain directory is not one."""
    if not path.endswith("/"):
        return False
    return os.path.lexists(os.path.join(workdir, path, ".git"))


def _finalizer_secret_path(path: str) -> bool:
    return any(rx.search(path) for rx in _SECRET_PATH_RES)


def _finalizer_secret_content(full: str) -> bool:
    try:
        if os.path.getsize(full) > _MAX_RESCUE_FILE_BYTES:
            return False
        with open(full, encoding="utf-8", errors="ignore") as fh:
            return bool(_SECRET_CONTENT_RE.search(fh.read(_MAX_RESCUE_FILE_BYTES)))
    except OSError:
        return False


class _TooManyFilesError(Exception):
    """`git status --porcelain` yielded more entries than we are willing to
    parse. The caller reports `too_many_files` instead of sweeping a huge repo.
    """

    def __init__(self, count: int) -> None:
        super().__init__(f"porcelain entries exceed the bound at {count}")
        self.count = count


def _finalizer_max_files(env: dict) -> int:
    """Number of surviving paths the finalizer may commit, from
    HIVE_FINALIZER_MAX_FILES when it holds a non-negative integer."""
    raw = env.get("HIVE_FINALIZER_MAX_FILES")
    if raw is None or raw == "":
        return _MAX_RESCUE_FILES
    try:
        value = int(raw)
    except (TypeError, ValueError):
        return _MAX_RESCUE_FILES
    return value if value >= 0 else _MAX_RESCUE_FILES


def _porcelain_changed_paths(workdir: str, env: dict, max_entries: int | None = None) -> list[str]:
    return [path for _xy, path in _porcelain_entries(workdir, env, max_entries)]


def _porcelain_entries(workdir: str, env: dict, max_entries: int | None = None) -> list[tuple[str, str]]:
    """(XY status, path) per entry of `git status --porcelain -z` (NUL-delimited, so paths
    with spaces/quotes need no unquoting). Rename/copy entries carry the new
    path first and the original path in the following NUL token.

    When max_entries is set, stop and raise _TooManyFilesError as soon as more
    entries than that are seen, so a runaway worktree is never fully parsed.
    """
    raw = _job_check_output(
        ["git", "-C", workdir, "status", "--porcelain", "-z", "--untracked-files=all"],
        env=env,
        stderr=subprocess.DEVNULL,
    )
    if isinstance(raw, str):  # tolerate a text-mode/mocked check_output
        raw = raw.encode("utf-8", "surrogateescape")
    paths: list[tuple[str, str]] = []
    tokens = raw.split(b"\x00")
    i = 0
    entries = 0
    while i < len(tokens):
        entry = tokens[i]
        i += 1
        if not entry:
            continue
        entries += 1
        if max_entries is not None and entries > max_entries:
            raise _TooManyFilesError(entries)
        text = entry.decode("utf-8", "surrogateescape")
        path = text[3:] if len(text) > 3 else ""
        if text[:1] in ("R", "C"):
            i += 1  # the original path follows in its own NUL token
        if path:
            paths.append((text[:2], path))
    return paths


def _current_branch(workdir: str, env: dict) -> str | None:
    try:
        out = _job_check_output(
            ["git", "-C", workdir, "symbolic-ref", "--short", "HEAD"],
            env=env,
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
        return out or None
    except (subprocess.SubprocessError, OSError):
        return None


def _default_branch(workdir: str, env: dict) -> str | None:
    try:
        out = _job_check_output(
            [
                "git",
                "-C",
                workdir,
                "symbolic-ref",
                "--short",
                "refs/remotes/origin/HEAD",
            ],
            env=env,
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
    except (subprocess.SubprocessError, OSError):
        return None
    if not out:
        return None
    return out.split("/", 1)[1] if out.startswith("origin/") else out


def _on_task_branch(workdir: str, env: dict) -> tuple[bool, str | None]:
    branch = _current_branch(workdir, env)
    if not branch:
        return False, None
    default = _default_branch(workdir, env)
    if default is None:
        # Without a resolvable origin/HEAD, never treat a conventional default
        # branch as a task branch.
        return branch not in ("main", "master"), branch
    return branch != default, branch


def finalize_uncommitted_work(
    workdir: str,
    job: dict,
    env: dict,
    cancelled: bool = False,
    baseline: str | None = None,
    stopped: str | None = None,
) -> dict:
    """Commit and push substantive uncommitted work before the delivery gate.

    ``stopped`` names the signal that stopped the loop (see stopped_by_signal).
    A stopped job's real changes are committed LOCALLY in the preserved
    workspace and never pushed; the job result carries the record. Untracked
    scratch is never committed, and nothing at all is committed when only
    scratch/ignorable paths changed. The commit subject is neutral: the job id
    stays in the job result, never in a commit on a shared branch.

    Returns a bounded record for the job result. Never raises: a finalizer
    failure must not mask the loop's original outcome.
    """
    report: dict = {
        "status": "nothing_to_commit",
        "committed": False,
        "pushed": False,
        "skipped": [],
    }
    report["job_id"] = str(job.get("id") or "") or None
    if stopped:
        # Recorded on every path, including the ones that commit nothing.
        report["stopped_by"] = stopped
    if cancelled:
        report["status"] = "cancelled"
        return report
    try:
        if baseline:
            report["commits"] = _commits_on_range(
                workdir,
                baseline,
                env,
                exclude=_base_ref(workdir, str(job.get("base_branch") or ""), env),
                merges=True,
            )
        on_branch, branch = _on_task_branch(workdir, env)
        if not on_branch or not branch:
            report["status"] = "not_task_branch"
            report["branch"] = branch
            return report
        report["branch"] = branch
        codex_delivery.exclude_build_output(workdir, env)
        try:
            changed_entries = _porcelain_entries(workdir, env, _MAX_PORCELAIN_ENTRIES)
        except _TooManyFilesError as exc:
            # Too many entries to trust the listing: never stage or push.
            report["status"] = "too_many_files"
            report["count"] = exc.count
            report["paths"] = []
            return report
        to_commit: list[str] = []
        for xy, path in changed_entries:
            if _finalizer_ignored(path):
                report["skipped"].append({"path": path, "reason": "ignorable"})
                continue
            # New to the repo = untracked ("??") or added to the index but not
            # in HEAD ("A?"): a loop that ran `git add` on scratch does not make
            # it work. Files already in HEAD, including renames/copies of them
            # ("R?"/"C?"), are always the job's work.
            if (xy == "??" or xy[:1] == "A") and _finalizer_scratch(path):
                report["skipped"].append({"path": path, "reason": "scratch"})
                continue
            if xy == "??" and _finalizer_nested_repo(workdir, path):
                report["skipped"].append({"path": path, "reason": "nested_git_repo"})
                continue
            if _finalizer_secret_path(path):
                report["skipped"].append({"path": path, "reason": "secret_path"})
                continue
            full = os.path.join(workdir, path)
            try:
                too_large = os.path.isfile(full) and (os.path.getsize(full) > _MAX_RESCUE_FILE_BYTES)
            except OSError:
                too_large = False
            if too_large:
                report["skipped"].append({"path": path, "reason": "too_large"})
                continue
            if os.path.isfile(full) and _finalizer_secret_content(full):
                report["skipped"].append({"path": path, "reason": "secret_content"})
                continue
            to_commit.append(path)
        if not to_commit:
            report["status"] = "skipped_only" if report["skipped"] else "nothing_to_commit"
            return report
        max_files = _finalizer_max_files(env)
        if len(to_commit) > max_files:
            # A repo without a .gitignore can present thousands of paths; commit
            # and push NOTHING rather than sweep junk into the task branch.
            report["status"] = "too_many_files"
            report["count"] = len(to_commit)
            report["paths"] = to_commit[:20]
            return report
        _job_check_output(
            ["git", "-C", workdir, "add", "--", *to_commit],
            env=env,
            stderr=subprocess.STDOUT,
        )
        # Neutral subject (2026-10-26): "WIP rescue: <brief> (hive job <id>)"
        # put job ids and brief text on shared branches. The id is recorded in
        # the job result (report["job_id"]) instead.
        message = "WIP: preserve uncommitted work from an unfinished run"
        # --only commits exactly the filtered paths: a path the loop had already
        # staged (a secret, an oversized blob) stays in the index uncommitted
        # instead of riding along on a whole-index commit.
        _job_check_output(
            ["git", "-C", workdir, "commit", "-m", message, "--only", "--", *to_commit],
            env=env,
            stderr=subprocess.STDOUT,
        )
        report["committed"] = True
        report["commit"] = _job_check_output(
            ["git", "-C", workdir, "rev-parse", "HEAD"],
            env=env,
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
        report["commits"] = list(dict.fromkeys((report.get("commits") or []) + [report["commit"]]))
        try:
            committed_paths = _job_check_output(
                ["git", "-C", workdir, "diff", "--name-only", "HEAD~1", "HEAD"],
                env=env,
                text=True,
                stderr=subprocess.DEVNULL,
            ).splitlines()
        except (subprocess.SubprocessError, OSError):
            committed_paths = []
        unexpected = sorted({p for p in committed_paths if p} - set(to_commit))
        if unexpected:
            # Something outside the filtered set reached the commit: keep the
            # commit local, record it, and never push.
            report["status"] = "finalizer_error"
            report["finalizer_error"] = "committed_unexpected_paths"
            report["unexpected_paths"] = unexpected[:20]
            report["error"] = "committed_unexpected_paths: " + ", ".join(unexpected[:20])
            return report
        if stopped:
            # A stopped job never pushes (2026-10-26): its finalizer once pushed
            # scratch to the shared head branch while another attempt was racing
            # for it. The commit stays in the preserved workspace; the operator
            # (or the workspace-reuse rescue) decides what happens to it.
            report["status"] = "committed_local_stopped"
            report["pushed"] = False
            return report
        # HARD GUARD, immediately before the push (2026-10-25): refuse unless
        # `git push origin` here reaches the ARGONAS clone as jasonperlow --
        # checked on the configured url AND on what git would actually dial.
        # The commit stays local; the caller fails the job.
        refusal = guard_workspace_push(workdir, env, "origin")
        if refusal:
            report["status"] = "push_refused"
            report["pushed"] = False
            report["error"] = _cap_text(refusal)
            return report
        try:
            _job_check_output(
                ["git", "-C", workdir, "push", "--set-upstream", "origin", branch],
                env=env,
                stderr=subprocess.STDOUT,
            )
            report["pushed"] = True
            report["status"] = "committed_pushed"
        except (subprocess.CalledProcessError, OSError) as exc:
            # Keep git's own lines: "Permission denied (publickey)" is the
            # reason an operator needs, and the exit code alone never said it.
            # `output` carries the merged stderr under stderr=STDOUT.
            output = getattr(exc, "output", "") or getattr(exc, "stderr", "") or ""
            if not isinstance(output, str):
                output = str(output)
            detail = _stderr_tail(output.splitlines())
            report["status"] = "push_failed"
            report["returncode"] = getattr(exc, "returncode", None)
            report["error"] = _cap_text(f"push_failed: {detail}" if detail else "push_failed")
        return report
    except Exception as exc:  # noqa: BLE001 -- must never mask the loop outcome
        report["status"] = "finalizer_error"
        report["error"] = f"{type(exc).__name__}: {exc}"[:300]
        return report


def enforce_attribution(workdir: str, baseline: str, env: dict, exclude: str | None = None) -> dict:
    """Strip AI/Co-Authored-By trailers from this job's commits, then verify.

    ``exclude`` is the job's target ref (``_base_ref``). Commits reachable from
    it are the target's, not this job's: a refresh that merged the target in
    carried ~1000 of them in ``<baseline>..HEAD``, 32 with old pushed trailers,
    and failed ``could not strip`` on commits it neither wrote nor could
    rewrite (live 2026-11-07, jobs 01a1b4cc-93fe/-9fa5/-a535/-8270). The job's
    own merge commits stay in the range and are checked like any other commit.

    Runs after the finalizer (so rescued commits are covered too) and before
    the evidence is gathered, so the delivery gate -- and the push the gate
    verifies -- never includes an invented attribution. Returns a bounded
    report; `status == "violation"` means a trailer survived the rewrite and
    the caller must fail the delivery.
    """
    name = env.get("HIVE_GIT_AUTHOR_NAME") or "Jason Perlow"
    email = env.get("HIVE_GIT_AUTHOR_EMAIL") or "jperlow@gmail.com"
    report: dict = {
        "status": "clean",
        "configured_identity": f"{name} <{email}>",
        "stripped": [],
        "violations": [],
    }
    try:
        commits = _commits_on_range(workdir, baseline, env, exclude, merges=True)
    except (subprocess.SubprocessError, OSError, RuntimeError) as exc:
        report["status"] = "check_failed"
        report["error"] = str(exc)[:500]
        return report
    if not commits:
        report["status"] = "nothing_delivered"
        return report
    # Only run filter-branch when there is something to scrub. The
    # commit-msg hook in PRIMARY-prevention already drops most trailers at
    # commit time, and a chain the gate considers clean is left alone (so
    # test fixtures that pre-set commit_attribution_violations to return
    # empty do not trip on the subprocess call the strip would otherwise
    # need).
    try:
        pending = commit_attribution_violations(workdir, env, commits, name, email)
    except (subprocess.SubprocessError, OSError, RuntimeError) as exc:
        report["status"] = "check_failed"
        report["error"] = str(exc)[:500]
        report["checked_commits"] = commits
        return report
    if pending:
        try:
            rewrite = strip_ai_attribution(workdir, env, commits, baseline, name, email, exclude=exclude)
        except (subprocess.SubprocessError, OSError, RuntimeError) as exc:
            report["status"] = "check_failed"
            report["error"] = str(exc)[:500]
            report["checked_commits"] = commits
            return report
        report["stripped"] = report.get("stripped", []) + rewrite.get("stripped", [])
        for key in ("failed", "unfixable", "error"):
            if rewrite.get(key):
                report[key] = rewrite[key]
        if push_has_attribution(rewrite):
            report["status"] = "violation"
            report["reason"] = (
                "ai_attribution_trailer: could not strip "
                + ", ".join((rewrite.get("failed") or []) + (rewrite.get("unfixable") or []))[:10]
                + "; only the configured git identity may author a hive commit"
            )
            return report
        try:
            commits = _commits_on_range(workdir, baseline, env, exclude, merges=True)
        except (subprocess.SubprocessError, OSError, RuntimeError) as exc:
            report["status"] = "check_failed"
            report["error"] = str(exc)[:500]
            return report
    # Rewriting a parent re-hashes every descendant, so SHAs captured before
    # the first rewrite no longer name a commit: re-discover the range once
    # and re-check exactly that.
    try:
        remaining = commit_attribution_violations(workdir, env, commits, name, email)
    except (subprocess.SubprocessError, OSError, RuntimeError) as exc:
        report["status"] = "check_failed"
        report["error"] = str(exc)[:500]
        report["checked_commits"] = commits
        return report
    report["checked_commits"] = commits
    report["violations"] = remaining
    if remaining:
        report["status"] = "violation"
        report["reason"] = (
            "ai_attribution_trailer: "
            + ", ".join(v["commit"] for v in remaining[:10])
            + " still attributes authorship to a model; only the configured git "
            "identity may author a hive commit"
        )
    elif report.get("stripped"):
        report["status"] = "stripped"
        report["reason"] = "stripped AI-attribution trailer(s) from " + ", ".join(report["stripped"][:10])
    else:
        report["status"] = "clean"
    return report


def attribution_shas(finalizer: dict, codex_delivery_result: dict | None = None) -> list[str]:
    """The commits this job must attribute -- none when it committed nothing of its own.

    A finalizer that says ``nothing_to_commit`` still lists ``commits``: the range
    it measured belongs to the branch the job checked out, which for a read-only
    review is the REVIEWED branch. Failing the review for those commits' authors
    loses the review and fixes nothing (live 2026-11-07: three review children
    failed ``ai_attribution_trailer`` on commits their author had written). A real
    codex delivery still carries its own commit, so that one is kept.

    A BUILD job's idle finalizer is not the reviewed-branch case: a zeroclaw
    agent commits and pushes its own work, so the finalizer finds nothing left
    to commit while the commits it lists (``<baseline>..HEAD`` without the
    target's) are exactly the job's. Attributing none made every such delivery
    ``nothing_delivered`` beside non-empty evidence, which
    ``delivery_integrity_errors`` fails as a contradiction
    (``tests/test_worker_attr_range_20261107.py``). A finalizer without a kind
    keeps the conservative answer.
    """
    codex_sha = ((codex_delivery_result or {}).get("commit") or {}).get("commit")
    kind = str(finalizer.get("kind") or "")
    if str(finalizer.get("status") or "") == "nothing_to_commit" and (not kind or is_readonly_kind(kind)):
        # The finalizer committed nothing, so every commit it listed belongs to
        # the branch the job checked out. Only a real codex delivery is this
        # job's own work, and it is the only thing worth attributing.
        return [codex_sha] if codex_sha else []
    commits = list(finalizer.get("commits") or [])
    if codex_sha and codex_sha not in commits:
        commits.append(codex_sha)
    return commits


def enforce_attribution_for_shas(workdir: str, commits: list[str], env: dict) -> dict:
    """Check the exact commit SHAs recorded by the delivery finalizer."""
    name = env.get("HIVE_GIT_AUTHOR_NAME") or "Jason Perlow"
    email = env.get("HIVE_GIT_AUTHOR_EMAIL") or "jperlow@gmail.com"
    report = {
        "status": "clean",
        "configured_identity": f"{name} <{email}>",
        "stripped": [],
        "violations": [],
    }
    if not commits:
        report["status"] = "nothing_delivered"
        report["checked_commits"] = []
        return report
    try:
        violations = commit_attribution_violations(workdir, env, commits, name, email)
    except (subprocess.SubprocessError, OSError, RuntimeError) as exc:
        return {
            **report,
            "status": "check_failed",
            "checked_commits": commits,
            "error": str(exc)[:500],
        }
    report["checked_commits"] = list(commits)
    report["violations"] = violations
    if violations:
        report["status"] = "violation"
        report["reason"] = "ai_attribution_trailer: " + ", ".join(v["commit"] for v in violations[:10])
    return report


#: The longest commit subject a delivery may carry (``delivery_integrity_errors``).
MAX_COMMIT_SUBJECT_CHARS = 120


def delivery_integrity_errors(
    attribution: dict,
    finalizer: dict,
    evidence: dict,
    codex_delivery: dict | None = None,
) -> list[str]:
    """Cross-check independently recorded delivery facts before success."""
    errors: list[str] = []
    commits = evidence.get("commits") or []
    recorded = finalizer.get("commits") or []
    push = (codex_delivery or {}).get("push") or {}
    attribution_status = attribution.get("status")
    if attribution_status == "check_failed":
        errors.append("attribution check failed: " + str(attribution.get("error") or "unknown git error"))
    if attribution_status == "nothing_delivered" and (commits or recorded or (codex_delivery or {}).get("head")):
        errors.append(
            f"integrity contradiction: attribution=nothing_delivered; evidence commits={commits!r}, finalizer commits={recorded!r}"
        )
    if finalizer.get("pushed") is False and push.get("status") == "pushed" and evidence.get("remote_verified") is True:
        errors.append("integrity contradiction: finalizer.pushed=false; codex push.status=pushed; remote_verified=true")
    if commits and not recorded and not (codex_delivery or {}).get("head"):
        errors.append(f"integrity contradiction: evidence commits={commits!r}; finalizer recorded no commit SHAs")
    branch = evidence.get("branch")
    remote_ref = evidence.get("remote_ref")
    # A job that delivered NOTHING has no delivered branch: `branch` is just the
    # branch its workspace was checked out on, and for a read-only review that is
    # the default branch. Requiring evidence of an actual delivery keeps the
    # "landed on the default branch" guard for commits and pushes without
    # failing every read-only job (2026-10-27: three review: children died with
    # delivery_integrity_check_failed while the same check passed for jobs that
    # genuinely committed).
    delivered_something = bool(
        commits
        or recorded
        or (codex_delivery or {}).get("head")
        or push.get("status") == "pushed"
        or evidence.get("remote_verified") is True
    )
    if delivered_something and branch and remote_ref and remote_ref.endswith("/" + branch):
        default = _default_branch(evidence.get("workdir", ""), os.environ) if evidence.get("workdir") else None
        if branch == default or (default is None and branch in ("main", "master")):
            errors.append(f"delivery landed on default branch {branch!r} ({remote_ref})")
    shas = recorded or ((codex_delivery or {}).get("head"),)
    for sha in shas:
        if not sha:
            continue
        try:
            subject = _job_check_output(
                [
                    "git",
                    "-C",
                    evidence.get("workdir", ""),
                    "show",
                    "-s",
                    "--format=%s",
                    "--end-of-options",
                    sha,
                ],
                env=os.environ,
                text=True,
                stderr=subprocess.DEVNULL,
            ).strip()
        except (subprocess.SubprocessError, OSError) as exc:
            errors.append(f"subject verification failed for {sha}: {type(exc).__name__}: {exc}")
            continue
        kind = str(finalizer.get("kind") or "").strip().lower()
        prefix = kind + ":" if kind else ""
        if len(subject) > MAX_COMMIT_SUBJECT_CHARS or (prefix and subject.lower().startswith(prefix)):
            errors.append(f"invalid commit subject for {sha}: {subject[:140]!r}")
    return errors


def push_has_attribution(report: dict) -> bool:
    """True when a trailer could not be removed from a commit BEFORE push.

    `failed`/`unfixable` both mean the trailer is still in the history that
    would be pushed -- the delivery must fail rather than ship it.
    """
    return bool(report.get("failed") or report.get("unfixable"))


def _ancestry(workdir: str, sha: str, env: dict) -> int:
    """``git merge-base --is-ancestor``'s answer: 0 yes, 1 no, other codes an error.

    The distinction matters: 1 means the sha is a real commit that is simply not
    behind HEAD (an unrelated base), and 0/1 are the only answers git gives for a
    question it could answer. Anything else -- an unknown sha, a directory that
    is not a repository -- is a CHECK FAILURE and must stay one, not become
    "nothing to attribute".

    The failure carries git's own words. "exited 128" alone does not say whether
    the sha is unknown, the clone is gone, or the directory is not a repository
    at all -- and those want different responses (re-fetch, cool down the host,
    or fail the job outright).
    """
    try:
        proc = _job_subprocess_run(
            ["git", "-C", workdir, "merge-base", "--is-ancestor", sha, "HEAD"],
            env=env,
            capture_output=True,
            text=True,
        )
    except (subprocess.SubprocessError, OSError) as exc:
        raise RuntimeError(f"commit range check failed: {type(exc).__name__}: {exc}") from exc
    if proc.returncode not in (0, 1):
        detail = _stderr_tail((proc.stderr or "").splitlines())
        raise RuntimeError(
            f"commit range check failed: git merge-base --is-ancestor exited "
            f"{proc.returncode}" + (f": {detail}" if detail else "")
        )
    return proc.returncode


def _base_ref(workdir: str, base_branch: str, env: dict) -> str | None:
    """``origin/<base_branch>`` when this clone has it, else None.

    A branch that MERGED the base branch in carries that branch's own commits in
    ``<baseline>..HEAD``: they are not this job's work, and one of them is the
    integrate tip's, authored with a different address for the same person -- so
    the attribution guard failed the job on it (live 2026-11-07 and again
    2026-11-08, commit 0abc9b6c1965). Excluding the base branch's tip from the
    range leaves exactly the commits the job added.
    """
    branch = (base_branch or "").strip()
    if not branch:
        return None
    ref = f"origin/{branch}"
    # Answerability is checked BEFORE the ref probe: a workdir nested under a
    # directory that IS a repository -- live 2026-11-11, this host's /tmp/.git
    # -- makes `rev-parse --verify -q` answer from the WRONG repository (exit
    # 1 with empty stderr for a directory that is not a repository at all, or
    # even exit 0 for a ref the workdir's own clone does not have). The probe
    # must say "cannot answer" for a non-repository workdir, never inherit an
    # ambient repository's answer. (`-q` stays: a missing ref in a real clone
    # is the routine case and stays quiet; the answerability gate below is
    # what keeps "cannot answer" from collapsing into it.) The gate compares
    # the discovered top-level against the workdir itself: `--show-toplevel`
    # walks up, so an ambient parent repository resolves to the PARENT, not
    # the workdir, and the mismatch is loud.
    # workdir is always the clone top itself (the verify/author paths
    # `git clone <url> <workdir>` directly into it), never a subdirectory of
    # a clone -- so strict top-level equality is the right gate, and a
    # mismatch means git answered for a DIFFERENT repository.
    try:
        top = _job_subprocess_run(
            ["git", "-C", workdir, "rev-parse", "--show-toplevel"],
            env=env,
            capture_output=True,
            text=True,
        )
    except (subprocess.SubprocessError, OSError) as exc:
        # The gate probe itself could not run (no git binary, no such
        # directory): git could not answer, so this is a check failure, not
        # "no exclusion" (same rule as the ref probe below).
        raise RuntimeError(f"base ref check failed: could not probe workdir: {type(exc).__name__}: {exc}") from exc
    top_level = os.path.realpath((top.stdout or "").strip())
    if top.returncode != 0 or top_level != os.path.realpath(workdir):
        detail = _stderr_tail((top.stderr or "").splitlines())
        raise RuntimeError(
            "base ref check failed: workdir is not the top level of a git repository"
            + (f": {detail}" if detail else f": top level is {(top.stdout or '').strip()!r}")
        )
    try:
        proc = _job_subprocess_run(
            ["git", "-C", workdir, "rev-parse", "--verify", "-q", ref],
            env=env,
            capture_output=True,
            text=True,
        )
    except (subprocess.SubprocessError, OSError) as exc:
        # The ref probe could not run: same rule -- a check failure, not
        # "no exclusion", so the range never silently widens.
        raise RuntimeError(f"base ref check failed: could not probe ref {ref}: {type(exc).__name__}: {exc}") from exc
    # Exit 1 with empty stdout is the ONLY answer meaning "no exclusion": the
    # clone answered and does not have the ref. Any other non-zero code is git
    # saying it could not answer -- an unreadable object store, a permission
    # failure -- and returning None there would silently drop the exclusion
    # and widen the range to the base branch's own commits, which the
    # attribution guard then fails on somebody else's commit. That is the
    # exact mis-attribution this helper was added to prevent, so it must stay
    # a loud failure rather than degrade into the "no base branch" answer.
    if proc.returncode not in (0, 1):
        detail = _stderr_tail((proc.stderr or "").splitlines())
        raise RuntimeError(
            f"base ref check failed: git rev-parse exited {proc.returncode}" + (f": {detail}" if detail else "")
        )
    return ref if proc.returncode == 0 and (proc.stdout or "").strip() else None


def _commits_on_range(
    workdir: str,
    baseline: str,
    env: dict,
    exclude: str | None = None,
    merges: bool = False,
) -> list[str]:
    """Commits this job added on top of `baseline` (oldest first).

    ``merges`` keeps merge commits in the range. A refresh job's only work is
    the merge of its target into the branch, so the attribution range must see
    that merge (and check its author) once ``exclude`` has dropped everything
    the merge brought in from the target.

    An unrelated baseline attributes nothing (2026-11-07). Live, twice in an
    hour: the recorded base sha was not an ancestor of the checked-out head (a
    rebuilt or re-cut branch), so ``rev-list <base>..HEAD`` walked the whole
    branch history -- 106 commits on one row -- and the attribution check failed
    the job on a commit that was never its own (the integrate tip's
    "Verifier: say why delivery-less rows get no decision", authored with a
    different email for the same person). One of those rows also reported
    ``nothing_to_commit`` while carrying all 106, which is the same range seen
    from the finalizer's side.

    When the base cannot be shown to be behind HEAD, the honest answer is "no
    commits of this job's": nothing is attributed, so nothing can be failed for
    somebody else's commit, and the delivery gate reads the row as having
    delivered nothing rather than as a violation.

    ``exclude`` removes a ref's commits from the range: a branch that merged the
    base branch in otherwise reports the base's own commits as its own.
    """
    baseline = (baseline or "").strip()
    # _ancestry raises on anything but 0/1, so reaching here with a code
    # means 0 (ancestor) or 1 (unrelated base): only 1 returns early.
    if baseline and _ancestry(workdir, baseline, env) == 1:
        print(
            f"[hive-worker:{WORKER_KIND}] baseline {baseline[:12]} is not an "
            "ancestor of HEAD; no commit range to attribute",
            flush=True,
        )
        return []
    try:
        out = _job_check_output(
            [
                "git",
                "-C",
                workdir,
                "rev-list",
                *([] if merges else ["--no-merges"]),
                "--reverse",
                f"{baseline}..HEAD",
                # ``--not`` negates every revision that FOLLOWS it, so it must
                # stay after the range: the range is the positive side and only
                # the excluded ref is negated. Moving it in front of
                # ``<baseline>..HEAD`` (the obvious-looking "canonical" form)
                # negates the range too and returns no commits at all, silently
                # turning every row into "delivered nothing".
                *(["--not", exclude] if exclude else []),
            ],
            env=env,
            text=True,
            # Never discard git's diagnostic: an unresolvable ``exclude`` (a
            # base branch this clone does not have, a pruned ref) is a real
            # failure, and ``CalledProcessError`` alone does not say which ref
            # or why. The message is capped below like every other stderr quote.
            stderr=subprocess.PIPE,
        )
    except subprocess.CalledProcessError as exc:
        detail = _stderr_tail((exc.stderr or "").splitlines())
        raise RuntimeError(
            f"commit range check failed: rev-list exited {exc.returncode}" + (f": {detail}" if detail else "")
        ) from exc
    except (subprocess.SubprocessError, OSError) as exc:
        raise RuntimeError(f"commit range check failed: {type(exc).__name__}: {exc}") from exc
    return [line.strip() for line in out.splitlines() if line.strip()]


def launched_reviewer_route(codex_delivery_result: dict | None = None) -> str | None:
    """The reviewer route this worker launched the review with (2026-10-26).

    The fallback of the one reviewer record when no structured verdict exists:
    the Codex delivery's ``review.reviewer``, else the route recorded at launch
    (the role id, e.g. cerberus-reviewer, then the model backing it)."""
    if codex_delivery_result is not None:
        return (codex_delivery_result.get("review") or {}).get("reviewer") or None
    return _current_provenance.get("reviewer") or _current_provenance.get("reviewer_model") or None


def zeroclaw_review_gate(
    status: str,
    failure_reason: str | None,
    result: dict,
    *,
    has_commits: bool,
    run_models: dict | None,
    codex: bool = False,
) -> tuple[str, str | None]:
    """Fail closed for a zoder-loop delivery (operator 2026-10-26).

    A ``done`` job that committed work needs a named reviewer model on record,
    and none of the approving reviewers may share the author's family; otherwise
    it is ``needs-review`` with the reason in ``result["error"]``. A job that
    changed nothing needs no reviewer, and the Codex kind has its own gate in
    the delivery step.
    """
    if status != "done" or codex or not has_commits:
        return status, failure_reason
    problem = review_evidence.zeroclaw_problem(
        result.get("review_evidence"), run_models if isinstance(run_models, dict) else None
    )
    if not problem:
        return status, failure_reason
    if isinstance(result.get("review_evidence"), dict):
        result["review_evidence"].setdefault("warnings", []).append(problem)
    if os.environ.get("HIVE_ZEROCLAW_REVIEW_GATE", "enforce").strip().lower() == "warn":
        # Escape hatch (a systemd drop-in and a restart): record the warning on
        # the row but leave the disposition alone, if the gate ever misfires.
        result.setdefault("review_gate_warning", problem[:500])
        return status, failure_reason
    result["error"] = problem[:3000]
    return "needs-review", "review_unverified"


#: Kinds that measure or report and never commit: a row of one of these is
#: never "delivered work awaiting review". Mirrors ``hive.bus.domain.jobs.READONLY_KINDS``
#: (the bus's contract for the same family); ``tests/test_worker_readonly_disposition_20261107.py``
#: pins the two together, so the worker cannot drift from the bus again.
READONLY_KIND_PREFIXES = ("review:", "audit:", "investigate:", "probe:", "verify:")


def is_readonly_kind(kind: str) -> bool:
    """Whether ``kind`` names a read-only family, at a TOKEN BOUNDARY.

    ``review:xyz`` matches; ``review``, ``reviewing`` and ``reviewer-x`` do not
    (the delimiter is part of every prefix), the same rule the bus applies.
    """
    k = str(kind or "").lower()
    return any(k == p or k.startswith(p) for p in READONLY_KIND_PREFIXES)


def author_produced_no_changes(record: dict | None, evidence: dict, finalizer: dict) -> bool:
    """Recognize an explicitly empty author turn with independently clean Git evidence."""
    if not isinstance(record, dict) or evidence.get("verification_error"):
        return False
    iterations = _loop_iterations(record)
    last = iterations[-1] if iterations and isinstance(iterations[-1], dict) else {}
    return bool(
        last and str(last.get("substance") or "").lower() == "empty"
        and not last.get("diff_lines") and not last.get("author_error")
        and not record.get("author_error") and not evidence.get("commits")
        and not evidence.get("files_changed") and evidence.get("tracked_worktree_clean") is True
        and evidence.get("worktree_clean") is True and not evidence.get("untracked_files")
        and finalizer.get("status") == "nothing_to_commit"
    )


def resolve_delivery_status(
    exit_code: int,
    evidence: dict,
    finalizer: dict,
    cancelled: bool = False,
    *,
    readonly: bool = False,
    verdict: str = "",
    no_changes: bool = False,
) -> tuple[str, str | None]:
    """Map the loop outcome + post-finalizer evidence to a terminal status.

    The loop's outcome is never masked: a rescued branch upgrades an
    unresolved loop to `needs-review` only when the delivery is actually
    verified (commits, clean worktree, remote SHA match).

    A READ-ONLY row is never ``needs-review``: nobody reviews a review. Live
    2026-11-07: review children whose zoder loop ended unresolved after leaving
    a workspace behind landed in ``needs-review`` and sat there for hours as
    meta rows the sweep could only ever call stale. They are terminal now --
    ``done`` when the loop finished and the artifact is complete, ``failed``
    with the loop's own reason otherwise -- so the disposition engine can see a
    failure class instead of an unactionable queue entry.
    """
    ready = completion_ready(evidence)
    if no_changes and not readonly and not cancelled and not ready:
        return "failed", "no_changes"
    # A loop that ended `reviewer_unavailable` said WHICH failure this is; the
    # generic `loop_unresolved` hides it from every reader (and the control
    # plane maps the named verdict to switch_route_family). Live 2026-11-07: six
    # rows carried loop_unresolved while their teardown said
    # reviewer_unavailable. A delivered branch still goes to the review queue
    # below, which is why the reason joins _REVIEW_QUEUE_TAKES_OVER.
    named = (
        "reviewer_unavailable" if str(verdict or "").strip().lower() == "reviewer_unavailable" else "loop_unresolved"
    )
    if readonly:
        if exit_code == 0:
            return ("done", None) if ready else ("failed", "completion_evidence_missing")
        return "failed", named
    if exit_code == 0:
        if ready:
            return "done", None
        return "needs-review", "completion_evidence_missing"
    if not cancelled and ready:
        return "needs-review", "loop_unresolved_work_rescued"
    return "failed", named


# ---------------------------------------------------------------------------
# Failure reasons (2026-10-17).
#
# Every `failed` row used to carry error='': job 01a148a8-c815 on ULTRA logged
# `failed exit=0 elapsed=2806.9s` with no reason, and an earlier codex attempt
# of the same job that could not push ("Permission denied (publickey)" to
# ARGONAS) also left nothing behind. Operators cannot tell a reviewer that
# never approved from a rejected push, a dead endpoint or an attribution
# violation without opening the host's logs -- which they may not have. Every
# failed path now records WHY, derived from evidence the worker already holds,
# and passes it through secret redaction before it reaches the bus.
FAILURE_ERROR_MAX = 500
FAILURE_TAIL_LINES = 5

_SECRET_ASSIGNMENT_RE = re.compile(
    r"(?i)\b([A-Za-z0-9_]*(?:password|passwd|secret|token|api[_-]?key|"
    r"private[_-]?key|credential)[A-Za-z0-9_]*)(\s*[=:]\s*)(\"[^\"]*\"|'[^']*'|\S+)"
)
# Bare credential shapes that need no `KEY=value` context.
_SECRET_SHAPES = (
    # scheme://user:password@host -- SSH remotes embed the fleet password here.
    re.compile(r"(?i)\b([a-z][a-z0-9+.-]*://[^\s/:@]+:)[^\s@/]+@"),
    # Well-known token prefixes.
    re.compile(r"\bgh[pousr]_[A-Za-z0-9]{16,}"),
    re.compile(r"\bxox[abprs]-[A-Za-z0-9-]{10,}"),
    re.compile(r"\bsk-[A-Za-z0-9_-]{16,}"),
    re.compile(r"\bAKIA[0-9A-Z]{16}\b"),
    # PEM private-key material (whole block, including the base64 body).
    re.compile(
        r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?-----END [A-Z0-9 ]*PRIVATE KEY-----",
        re.DOTALL,
    ),
    re.compile(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----"),
)


def redact_secrets(text: str) -> str:
    """Scrub credential material before failure evidence reaches the bus.

    Failure text is raw stderr from git/ssh/the driver, so it can carry the
    fleet SSH password (GIT_SSH_COMMAND/sshpass), an https remote with userinfo,
    or a provider token echoed by a tool. Redaction is deliberately blunt: a
    false positive only costs readability, a leak is permanent in the bus row.
    """
    if not text:
        return ""
    clean = _SECRET_ASSIGNMENT_RE.sub(r"\1\2[REDACTED]", text)
    clean = _SECRET_SHAPES[0].sub(r"\1[REDACTED]@", clean)
    for rx in _SECRET_SHAPES[1:]:
        clean = rx.sub("[REDACTED]", clean)
    return clean


_LOOP_RESULT_PREFIX = "ZODER_LOOP_RESULT "
_LOOP_RESULT_MAX = 16384


def parse_zoder_loop_result(out: str | None) -> dict | None:
    """The LAST ``ZODER_LOOP_RESULT {json}`` line of a zoder loop's output.

    The loop prints one parseable result line so the bus row can carry the real
    teardown reason and per-iteration verdicts; the 4000-char tail is dominated
    by the echoed brief. None when absent or malformed (never raises).
    """
    found = None
    for line in (out or "").splitlines():
        line = line.strip()
        if not line.startswith(_LOOP_RESULT_PREFIX) or len(line) > _LOOP_RESULT_MAX:
            continue
        try:
            candidate = json.loads(line[len(_LOOP_RESULT_PREFIX) :])
        except (ValueError, RecursionError):
            continue
        if isinstance(candidate, dict) and isinstance(candidate.get("teardown"), dict):
            found = candidate
    return found


def _cap_text(text: str, limit: int = FAILURE_ERROR_MAX) -> str:
    """Redact, flatten to one bus-row-safe line, then bound the length."""
    flat = " | ".join(line.strip() for line in redact_secrets(text or "").splitlines() if line.strip())
    if len(flat) <= limit:
        return flat
    return flat[: limit - 3].rstrip() + "..."


def _stderr_tail(lines: Sequence[str], count: int = FAILURE_TAIL_LINES) -> str:
    """The last `count` non-empty stderr lines, joined for a single error row."""
    kept = [line.strip() for line in lines if line and line.strip()]
    return " | ".join(kept[-count:])


def parse_loop_record(stdout: str) -> dict | None:
    """The LAST single-line JSON object on the loop's stdout (its verdict).

    `zoder loop --json` prints one summary object; log lines may precede it and
    a later, more specific record wins -- the same rule parse_loop_models uses.
    Only loop-shaped objects qualify, so an unrelated JSON log line is never
    mistaken for the verdict.
    """
    if not stdout:
        return None
    record = None
    for line in stdout.splitlines():
        line = line.strip()
        if not line.startswith("{") or len(line) > _MAX_JSON_LINE:
            continue
        try:
            candidate = json.loads(line)
        except (ValueError, RecursionError):
            continue
        if isinstance(candidate, dict) and any(
            key in candidate
            for key in (
                "final_verdict",
                "resolved",
                "log",
                "iterations",
                "author_error",
            )
        ):
            record = candidate
    return record


def _loop_iterations(record: dict) -> list:
    iterations = record.get("log") or record.get("iterations") or []
    return iterations if isinstance(iterations, list) else []


def _unresolved_findings(record: dict) -> list[dict]:
    """Blocking findings from the loop's LAST iteration ([] if none reported)."""
    iterations = _loop_iterations(record)
    if not iterations or not isinstance(iterations[-1], dict):
        return []
    last = iterations[-1]
    findings = last.get("findings") or last.get("unresolved_findings") or []
    return [f for f in findings if isinstance(f, dict)] if isinstance(findings, list) else []


def loop_failure_reason(record: dict | None) -> str:
    """Why the zoder loop counts as failed, from its own JSON -- or "".

    Priority follows the operator's diagnosis order: the final reviewer
    verdict, then an author turn that never produced a result, then an author
    that produced nothing, then the blocking findings left unresolved.
    """
    if not isinstance(record, dict):
        return ""
    parts: list[str] = []
    verdict = str(record.get("final_verdict") or "").strip()
    if verdict:
        parts.append(f"final_verdict={verdict}")
    iterations = _loop_iterations(record)
    last = iterations[-1] if iterations and isinstance(iterations[-1], dict) else {}
    author_error = str(record.get("author_error") or last.get("author_error") or "").strip()
    if author_error:
        parts.append(f"author_error={author_error}")
    elif last and str(last.get("substance") or "").lower() == "empty" and not last.get("diff_lines"):
        parts.append("author produced no edits")
    findings = _unresolved_findings(record)
    if findings:
        blocking = [f for f in findings if str(f.get("severity", "")).lower() in ("critical", "high")]
        parts.append(f"{len(blocking) or len(findings)} unresolved review finding(s)")
        titles = [
            f"[{f.get('severity', '?')}] {f.get('title') or f.get('body') or 'finding'}"
            for f in (blocking or findings)[:3]
        ]
        parts.append("; ".join(str(t)[:120] for t in titles))
    if record.get("resolved") is False and not parts:
        parts.append("loop resolved=false")
    return ", ".join(parts)


def _git_output(args: list[str], cwd: str | None, env: dict) -> tuple[int, list[str]]:
    """Run one git command; return (rc, non-empty output lines)."""
    try:
        proc = _job_subprocess_run(
            ["git", *args],
            cwd=cwd,
            env=env,
            capture_output=True,
            text=True,
            timeout=300,
            check=False,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return 1, [f"{type(exc).__name__}: {exc}"]
    combined = (proc.stdout or "") + (proc.stderr or "")
    return proc.returncode, [line for line in combined.splitlines() if line.strip()]


def _remote_of(workdir: str, env: dict) -> str:
    try:
        return _job_check_output(
            ["git", "-C", workdir, "remote", "get-url", "origin"],
            env=env,
            text=True,
            stderr=subprocess.DEVNULL,
            timeout=30,
        ).strip()
    except (OSError, subprocess.SubprocessError):
        return ""


def _push_stderr(workdir: str, branch: str, env: dict) -> list[str]:
    """git's own lines from a read-only `ls-remote` probe of the branch.

    Read-only: it repairs nothing, it only reproduces the transport error the
    delivery was rejected with (e.g. `Permission denied (publickey)`) so the
    bus row names the actual cause instead of `remote_verified=False`. The
    probe runs with GIT_TERMINAL_PROMPT=0 so it can never hang on a password
    prompt -- the worker is not attached to a terminal, and hanging here would
    hold the job open forever.
    """
    probe_env = dict(env)
    probe_env["GIT_TERMINAL_PROMPT"] = "0"
    remote = _remote_of(workdir, env) or "origin"
    _, lines = _git_output(["-C", workdir, "ls-remote", "--heads", remote, branch], workdir, probe_env)
    return lines


def loop_final_reason(record: dict | None) -> str:
    """The loop's own teardown CATEGORY (``session_limit``, ``exhausted``...), or "".

    The failure TEXTS deliberately skip ``reason`` because it is a category rather
    than a message; the category is still the only place the driver says why it
    stopped before starting (2026-11-07).
    """
    if not isinstance(record, dict):
        return ""
    teardown = record.get("teardown") if isinstance(record.get("teardown"), dict) else {}
    return str(teardown.get("reason") or "").strip().lower()


def delivery_failure_reason(
    exit_code: int,
    evidence: dict,
    finalizer: dict,
    attribution: dict,
    env: dict | None = None,
    never_started: bool = False,
    readonly: bool = False,
) -> str:
    """Why the delivery verifier rejected this run, from its own evidence.

    ``never_started`` says the driver was refused a session (``session_limit``):
    the author never ran, so "no commits on top of base" is not a delivery fact
    and must not be printed. The control plane's daemon-fault rule treats that
    phrase as proof the author's own outcome happened, and with it present a
    capacity failure is never re-offered to another host (live 2026-11-07:
    twenty-four session_limit rows in one window, every one stuck as a hard
    failure for exactly this reason).

    ``readonly`` says the job never commits by design (a review or a verify): for
    those, "no commits on top of base" is not a delivery verdict at all -- it is
    the normal state -- so printing it made every failed review look like an
    author outcome and kept the control plane's daemon-fault rules from seeing the
    eleven review failures in the same window for what they were.
    """
    env = env if env is not None else os.environ.copy()
    workdir = evidence.get("workdir") or ""
    head = evidence.get("head_sha") or ""
    commits = evidence.get("commits") or []
    parts: list[str] = []
    if evidence:
        if not head:
            parts.append("git: repository has no HEAD")
        if not commits and not never_started and not readonly:
            parts.append(f"no commits on top of base {str(evidence.get('base_sha') or '?')[:12]}")
    finalizer_error = str(finalizer.get("error") or "").strip()
    status = str(finalizer.get("status") or "")
    if status == "push_failed" and finalizer_error:
        # The finalizer already holds git's push stderr; quoting it is the
        # whole point (the codex `Permission denied (publickey)` attempt).
        parts.append(f"push rejected: {finalizer_error}")
    elif status and status != "nothing_to_commit":
        parts.append(f"finalizer={status}" + (f": {finalizer_error}" if finalizer_error else ""))
    if workdir and evidence.get("tracked_worktree_clean") is False:
        parts.append("worktree still has uncommitted tracked changes")
    if commits and evidence.get("remote_verified") is not True:
        if evidence.get("verification_error"):
            parts.append(f"remote check failed: {evidence['verification_error']}")
        elif workdir:
            branch = str(evidence.get("branch") or "").strip()
            remote = str(evidence.get("remote_ref") or branch or "HEAD").split("/")[-1]
            # A successful `--heads` listing puts ref<TAB>sha on stdout; only
            # stderr-shaped lines are the failure story.
            lines = _push_stderr(workdir, remote, env)
            tail = _stderr_tail([line for line in lines if "\t" not in line])
            if tail:
                parts.append(f"push rejected: {tail}")
            else:
                parts.append("push rejected: remote branch not found or not updated")
    if attribution.get("status") in ("violation", "check_failed"):
        parts.append(f"attribution: {attribution.get('reason') or 'ai_attribution_trailer'}")
    elif attribution.get("status") in ("failed", "unfixable") or push_has_attribution(attribution):
        stuck = (attribution.get("failed") or attribution.get("unfixable") or [])[:3]
        where = f" from {', '.join(str(c) for c in stuck)}" if stuck else ""
        parts.append(f"attribution: AI-attribution trailer could not be removed{where} before push")
    if exit_code < 0:
        # Loop and reviewer exits are always 0/1; a signal IS the cause, so it
        # leads before the delivery evidence it interrupted.
        parts.insert(0, exit_failure_reason(exit_code, ""))
    elif exit_code == 0:
        parts.insert(0, "loop exited 0 but the run counts as a failure: delivery not verified")
    return ", ".join(p for p in parts if p)


def exit_failure_reason(exit_code: int, tail: str, timed_out: bool = False) -> str:
    """The child's exit code (or signal) plus the last stderr lines we hold."""
    if timed_out:
        return f"TIMEOUT: killed after the job timeout; last output: {_stderr_tail((tail or '').splitlines())}"
    if exit_code < 0:
        try:
            name = signal.Signals(-exit_code).name
        except ValueError:
            name = "unknown"
        reason = f"killed by signal {name} ({exit_code})"
    else:
        reason = f"exit code {exit_code}"
    lines = _stderr_tail((tail or "").splitlines())
    if lines:
        return f"{reason}: {lines}"
    # The caller merges the loop's stdout into this stream; if nothing was
    # captured, say so rather than leaving the row empty.
    return f"{reason} (no output captured)"


# ---------------------------------------------------------------------------
# Engine spend cap (2026-10-25): "Budget exceeded".
#
# With no [cost] block in a fleet zoder config the engine applies its own
# default daily cap, and once the day's spend passes it EVERY provider call
# fails immediately (~36 ms) with:
#
#   Budget exceeded: $10.0039 of $10.00 Day limit. Cannot make further API
#   calls until the budget resets.
#
# That is a fact about the host's spend budget, not about the job's work.
# Left unclassified it surfaced only through the symptoms -- zero commits, an
# empty author turn (tool_calls 0, substance Empty), verdict
# reviewer_unavailable, a "cancel not confirmed" exit -- so job 01a17539-d92f
# burned a retry on a host that could not make a single paid call. The worker
# now names it as its own failure reason, records the parsed spend, and hands
# the attempt back WITHOUT spending a retry.
#
# The matcher itself lives in hive_budget (stdlib only) so the doctor can
# classify the same text without importing this module -- see that file.
BUDGET_EXCEEDED_FAILURE = hive_budget.FAILURE_REASON


def budget_exceeded_from(output: str | None) -> dict | None:
    """The engine's spend-cap failure in ``output``, else None.

    ONE matcher for every caller (stdout, stderr, the buffered tail, the
    loop's JSON verdict); it lives in hive_budget so the doctor shares it
    rather than keeping a second copy that could drift.
    """
    return hive_budget.from_text(output)


def _budget_message_line(output: str) -> str:
    """The engine's own sentence, re-joined when the output wrapped it."""
    return hive_budget.message_line(output)


def budget_failure_fields(output: str | None, host: str | None = None, *, now=None) -> dict | None:
    """Bus-result fields for a spend-cap failure, or None when not one.

    The shape is what the doctor's job-row rule reads (failure_reason=
    budget_exceeded plus the parsed numbers and the host that hit the cap), so
    triage no longer has to infer the cap from reviewer_unavailable + an empty
    author turn.
    """
    detected = budget_exceeded_from(output)
    if detected is None:
        return None
    reset_at = budget_reset_at(detected.get("period"), now=now)
    where = host or AGENT_HOST
    return {
        "failure_reason": BUDGET_EXCEEDED_FAILURE,
        "budget_exceeded": {
            "host": where,
            "spent_usd": detected.get("spent_usd"),
            "limit_usd": detected.get("limit_usd"),
            "period": detected.get("period"),
            "reset_at": reset_at,
            "resets_at_iso": hive_budget.iso_utc(reset_at),
            "message": detected["message"],
        },
        "error": _cap_text(f"budget_exceeded: zoder {hive_budget.summary(detected)} on {where}"),
    }


def budget_reset_at(period: str | None, *, now=None) -> float | None:
    """UTC epoch the engine's spend window rolls over, or None if unknown."""
    return hive_budget.reset_at(period, now=_epoch(now) if now is not None else None)


def build_failure_error(
    status: str,
    exit_code: int,
    tail: str,
    loop_record: dict | None,
    evidence: dict,
    finalizer: dict,
    attribution: dict,
    env: dict | None = None,
    timed_out: bool = False,
    readonly: bool = False,
) -> str:
    """Non-empty, redacted, bounded WHY for any failed disposition."""
    if status != "failed":
        return ""
    reasons = [
        reason
        for reason in (
            loop_failure_reason(loop_record),
            delivery_failure_reason(
                exit_code,
                evidence,
                finalizer,
                attribution,
                env,
                never_started=loop_final_reason(loop_record).startswith("session_limit"),
                readonly=readonly,
            ),
            str(attribution.get("reason") or "") if attribution.get("status") == "violation" else "",
        )
        if reason
    ]
    # An exit 0 says nothing by itself: every exit-0 row must state WHY the
    # run counts as a failure.
    if exit_code == 0 and reasons and "exit 0" not in reasons[0].lower():
        reasons[0] = f"failed with exit 0: {reasons[0]}"
    # A non-zero exit is part of the story even when a cause was already found:
    # the delivery says WHAT was rejected, the exit says HOW the run died.
    if exit_code != 0:
        tail_reason = exit_failure_reason(exit_code, tail, timed_out=timed_out)
        picked = "; ".join([*reasons, tail_reason]) if reasons else tail_reason
    elif reasons:
        picked = " | ".join(reasons)
    else:
        picked = "failed with exit 0: the driver reported failure without a reason (inspect the host log)"
    # Redact and cap, but keep the mandatory non-empty text: a truncation here
    # must never hand the bus an empty error again.
    return _cap_text(picked) or "failed without a recorded reason (inspect host logs)"


def verify_delivery(workdir: str, baseline: str) -> int:
    """Return bounded, actionable evidence to zoder's check/fix loop."""
    evidence = completion_evidence(workdir, baseline, os.environ.copy())
    ready = completion_ready(evidence)
    # Lists and paths can grow without bound; neither Git stderr nor remote URLs
    # belong in model-visible output (they can contain credentials).
    report = {
        "delivery_ready": ready,
        "commit_count": len(evidence["commits"]),
        "changed_file_count": len(evidence["files_changed"]),
        "files_changed": [p[:240] for p in evidence["files_changed"][:20]],
        "worktree_clean": evidence["worktree_clean"],
        "tracked_worktree_clean": evidence.get("tracked_worktree_clean", False),
        "untracked_files": evidence.get("untracked_files", [])[:20],
        "remote_verified": evidence["remote_verified"],
        "verification_error": _cap_text(evidence.get("verification_error") or "") or None,
        "required": (
            "Delivery verified."
            if ready
            else "Checkout a dedicated branch; commit legitimate task changes with "
            "the configured Git identity; push with upstream tracking; leave tracked "
            "files clean and remote HEAD matching local HEAD. Respect explicit job "
            "restrictions; report blockers instead of inventing edits."
        ),
    }
    print(json.dumps(report, ensure_ascii=True))
    return 0 if ready else 1


def configure_git_identity(workdir: str, env: dict) -> None:
    """Supply the authorized fleet identity even on hosts without global config."""
    for key, value in (
        ("user.name", env.get("HIVE_GIT_AUTHOR_NAME") or "Jason Perlow"),
        ("user.email", env.get("HIVE_GIT_AUTHOR_EMAIL") or "jperlow@gmail.com"),
    ):
        _job_subprocess_run(
            ["git", "-C", workdir, "config", "--local", key, value],
            check=True,
            timeout=30,
            env=env,
            capture_output=True,
        )


def launch_model(agent: str) -> str | None:
    """The model this host's zoder launches for ``agent`` -- or None.

    The registration-time placeholder ('zoder') is never returned: the bus
    records the actual model (e.g. ``deepseek-flash`` for ``--agent deepseek``,
    ``cerberus-reviewer`` for ``--reviewer cerberus-reviewer``). Aliases whose side is
    picked per job (`flash`) and models the routing policy forbids stay
    unknown, exactly as :func:`escalation_model` reports them.
    """
    if not agent:
        return None
    record = escalation_model(agent)
    if record:
        return record["model"]
    # `escalation_model` refuses the `deepseek`/`flash` rungs because their
    # side is picked per job -- but when the job DID launch `deepseek`, the
    # model its provider is configured to serve is what ran and must be
    # claimed; the generic resolver answers for it and for local aliases
    # (e.g. `coder`) that are not in the static table.
    model = provenance.primary_model(agent)
    if model and not forbidden_model(model):
        return model
    bare = _bare_model(agent)
    if not bare or forbidden_model(bare):
        return None
    # A bare name is only accepted as a model when this host's zoder actually
    # knows it -- never as a passthrough for an arbitrary string. A model
    # already serving a configured route (`qwen38` is `coder`'s model) is
    # known even though it is not itself an [agents.X] alias: an operator may
    # pin `--agent`/`--reviewer` to the model name.
    known = provenance.default_resolver().models()
    served = {str(record.get("model")) for record in known.values()}
    return bare if bare in served or provenance.agent_configured(bare) else None


def launch_record(agent: str) -> dict | None:
    """(model, provider, cost_tier) for a launched alias, or None if unknown."""
    model = launch_model(agent)
    if not model:
        return None
    record = agent_model(agent) or {}
    provider = record.get("provider")
    if not provider:
        settings = provenance.agent_settings(agent) or {}
        configured = settings.get("model_provider")
        provider = configured if isinstance(configured, str) else "zoder"
    tier = record.get("cost_tier") or _cost_tier_for(model, (record.get("uri") or None))
    return {"model": model, "provider": provider, "cost_tier": tier}


def _set_provenance(author: str, reviewer: str = "") -> None:
    """Record the author agent/model and reviewer this attempt launches.

    Only exact, known routes are recorded: an alias this host's zoder does
    not know leaves the model unknown (and any earlier launch record for the
    previous job is cleared by run_job), so the claim never carries a
    placeholder like the registration-time 'zoder'.
    """
    author_record = launch_record(author) if author else None
    reviewer_record = launch_record(reviewer) if reviewer else None
    # A role id (cerberus-reviewer) names a job, not a model: record the role
    # and the model the fleet role map says backs it.
    reviewer_role = reviewer if reviewer and llm_roles.is_role_id(reviewer) else None
    reviewer_model = reviewer_record["model"] if reviewer_record else None
    if reviewer_role:
        reviewer_model = llm_roles.backing_model(reviewer_role) or reviewer_model
    _current_provenance.update(
        {
            "agent": author,
            "reviewer": reviewer,
            "reviewer_role": reviewer_role,
            "reviewer_model": reviewer_model,
            "model": author_record["model"] if author_record else None,
            "provider": author_record["provider"] if author_record else None,
            "cost_tier": author_record["cost_tier"] if author_record else None,
            "runtime": f"zoder:{author}" if author else "zoder",
            "provenance_source": provenance_source(),
        }
    )


# ---------------------------------------------------------------------------
# Ground-truth model attribution (2026-10-17).
#
# The completion result used to trust the loop's own JSON for what ran:
# `author`/`reviewers` there name the models the loop THOUGHT it used, and a
# loop that reports nothing left `result.models.author=None` while the
# reviewer list named the EIH backup even though `hive_reviews` shows the
# local cerberus-reviewer did the work. The ledger (~/.zoder/ledger.jsonl, one row
# per provider call: ts_utc / provider / model) is the ground truth. Each
# job records the ledger window [run start, run end] and attributes the
# reviewer phase to every model that served a review call in it; the author
# is the first model the loop recorded, or the first model in the window.
# ---------------------------------------------------------------------------
_ZODER_LEDGER_ENV = "HIVE_ZODER_LEDGER"
_LEDGER_MAX_BYTES = 64 * 1024 * 1024
# Paths that appear in the ledger's `tags.path`/`tags.cwd` for review calls.
_REVIEW_TAG_RE = re.compile(r"review|adversar", re.IGNORECASE)
# Loop records carry errors under these keys; a reviewer row that failed
# never reviewed the code.
_ERROR_KEYS = ("error", "reviewer_error", "author_error", "message", "detail")
_LEDGER_TS_RE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?")


def zoder_ledger_path() -> str:
    """The host's zoder usage ledger (overridable for tests)."""
    configured = os.environ.get(_ZODER_LEDGER_ENV)
    if configured:
        return os.path.expanduser(configured)
    return os.path.expanduser("~/.zoder/ledger.jsonl")


def ledger_stamp(value: str | float | None = None) -> float:
    """Epoch seconds for a ledger row timestamp, or 0 when unparseable.

    Accepts the ledger's RFC3339 ``ts_utc`` (nanosecond precision) as well as
    a bare epoch number. ``calendar.timegm`` is used so the parse is
    independent of the host's TZ database.
    """
    text = str(value)
    m = _LEDGER_TS_RE.match(text)
    if m:
        year, month, day, hour, minute, second, frac = m.groups()
        try:
            value = calendar.timegm((int(year), int(month), int(day), int(hour), int(minute), int(second)))
        except (ValueError, OverflowError):
            return 0.0
        return value + (float(f"0.{frac}") if frac else 0.0)
    try:
        value = float(text)
    except (TypeError, ValueError):
        return 0.0
    return value


def _window(row: dict, since: float, until: float) -> bool:
    """True when a ledger row's timestamp is inside [since, until]."""
    stamp = ledger_stamp(row.get("ts_utc"))
    return bool(stamp) and since <= stamp <= until


def ledger_calls(
    start: float,
    end: float,
    path: str | None = None,
    max_bytes: int = _LEDGER_MAX_BYTES,
) -> list[dict]:
    """Ledger rows whose ts_utc lies in [start, end], in file order.

    Only the tail of the file is read (the run's rows were appended last)
    and only bounded, well-formed rows are returned -- the ledger is shared
    by every zoder process on the host, so a concurrent writer may leave a
    partial line. Never raises: an unreadable ledger yields no rows.
    """
    target = path or zoder_ledger_path()
    try:
        size = os.path.getsize(target)
        with open(target, "rb") as fh:
            if size > max_bytes:
                fh.seek(size - max_bytes)
                fh.readline()  # drop the partial line the seek landed in
            data = fh.read()
    except OSError:
        return []
    rows = []
    for raw in data.decode("utf-8", "replace").splitlines():
        raw = raw.strip()
        if not raw.startswith("{"):
            continue
        try:
            row = json.loads(raw)
        except (ValueError, RecursionError):
            continue
        if isinstance(row, dict) and _window(row, start, end):
            rows.append(row)
    return rows


def _ledger_model(row: dict) -> str | None:
    """The model a genuine provider call row names, or None."""
    if not isinstance(row, dict):
        return None
    provider = str(row.get("provider") or "")
    model = str(row.get("model") or "").strip()
    if not model or provider.startswith("__zoder_"):
        return None
    if forbidden_model(model):
        return None
    return model


def _ledger_tags(row: dict) -> dict:
    tags = row.get("tags") if isinstance(row, dict) else None
    return tags if isinstance(tags, dict) else {}


def _ledger_zero(value: object) -> bool:
    """True only for an explicit numeric zero (a missing count is unknown)."""
    return isinstance(value, (int, float)) and not isinstance(value, bool) and value == 0


def _ledger_failed(row: dict) -> bool:
    """True when a row records a call that served nothing.

    Besides rows carrying an error key, zoder writes a failed dispatch (an
    armed billable reservation that never got a final entry: a 404, a refused
    route, a probe the provider rejected) as ``tokens_in == 0``,
    ``tokens_out == 0``, ``cost_unknown: true`` and empty ``tags``, under the
    model it tried. Such a row is never an author or a reviewer (incident
    2026-10-26: 77 such rows from a nested ``zoder health --probe`` credited
    a qwen38 job to the first probed model).
    """
    for key in _ERROR_KEYS:
        value = row.get(key)
        if value:
            return True
    return (
        _ledger_zero(row.get("tokens_in"))
        and _ledger_zero(row.get("tokens_out"))
        and bool(row.get("cost_unknown"))
        and not _ledger_tags(row)
    )


# `zoder loop` (the only thing the zeroclaw worker launches) tags every call
# it makes with caller == "zoder" and task "loop" (authoring) or "review".
# Untagged rows come from nested CLI runs by the agent, probes or reconciled
# reservations; rows tagged with another task come from other subcommands.
_LOOP_CALLER = "zoder"
_LOOP_TASKS = ("loop", "review")


def _ledger_loop_row(row: dict) -> bool:
    """True when ``zoder loop`` itself wrote this row (verified on CERBERUS)."""
    tags = _ledger_tags(row)
    return tags.get("caller") == _LOOP_CALLER and tags.get("task") in _LOOP_TASKS


def _ledger_phase(row: dict) -> str:
    """'review' for a review call, else 'author' for a genuine model call.

    ``zoder loop`` tags its calls with ``tags.task``: 'review' for the
    adversarial review phase and 'loop' for the authoring turns -- the live
    rows carry that tag and nothing else (no ``phase``/``path``), so it is
    the one signal the reviewer models are actually known by on a fleet host.
    """
    tags = row.get("tags") if isinstance(row.get("tags"), dict) else {}
    for key in ("phase", "kind", "role", "task", "purpose"):
        value = tags.get(key)
        if isinstance(value, str) and _REVIEW_TAG_RE.search(value):
            return "review"
    path = tags.get("path") or tags.get("cwd") or ""
    if isinstance(path, str) and _REVIEW_TAG_RE.search(path):
        return "review"
    return "author"


def _ledger_stamp(row: dict) -> float:
    """Epoch seconds for a row, using the ROOT ``ts_utc`` field only."""
    if not isinstance(row, dict):
        return 0.0
    return ledger_stamp(row.get("ts_utc"))


def _row_slot(row: dict) -> str:
    """The worker slot a row was written by, when the engine records one."""
    if not isinstance(row, dict):
        return ""
    for container in (row.get("tags"), row):
        if not isinstance(container, dict):
            continue
        for key in ("slot", "worker_slot", "hive_slot"):
            value = container.get(key)
            if isinstance(value, (str, int)) and str(value).strip():
                return str(value).strip()
    return ""


def attribute_models(
    rows: Sequence[dict],
    author_record: dict | None = None,
    reviewer_record: dict | None = None,
    slot: str | None = None,
) -> dict | None:
    """``{author, reviewers, source}`` from the ledger window of one run.

    ``author_record`` / ``reviewer_record`` are the loop's own JSON records
    (rows as :func:`parse_loop_models` sees them); the ledger fills the gaps
    the loop left and overrules what it got wrong:

    * the author is the loop's named author (``author_record["model"]``)
      when a call of it is in the window, else the model the worker launched
      (``author_record["launched"]``) when it served a call, else the model
      that served the EARLIEST call in the window. The ledger is
      append-only but NOT chronological -- each provider call is appended by
      whichever worker served it -- so file order says nothing about which
      call came first.
    * failed calls (:func:`_ledger_failed`) never count, and when the window
      holds rows ``zoder loop`` tagged as its own (:func:`_ledger_loop_row`)
      only those count: nested ``zoder health --probe`` / CLI runs by the
      agent write untagged rows into the same window.
    * the reviewers are exactly the models that served a review call in the
      window. A model the loop merely *named* as a reviewer but that never
      served a call (the EIH backup neighbour the config prefers, while
      ``hive_reviews`` shows the local cerberus-reviewer) is NOT added: the bus
      records what ran, not what was configured.
    * ``slot``, when known, drops rows another hive slot on the same host
      wrote into the overlapping window. Rows without a slot tag are kept --
      the engine does not always record one.

    Returns None when the window shows no model at all.
    """
    slot = (slot or "").strip()
    timed: list[tuple[float, int, dict]] = []
    for index, row in enumerate(rows):
        if slot and _row_slot(row) and _row_slot(row) != slot:
            continue
        timed.append((_ledger_stamp(row), index, row))
    # A window holding rows the loop tagged as its own counts only those:
    # anything else in it was written by a nested CLI run, a probe or another
    # subcommand on the same host. A ledger with no loop-tagged row at all
    # (an engine that does not tag) keeps every row.
    if any(_ledger_loop_row(row) for _stamp, _index, row in timed):
        timed = [item for item in timed if _ledger_loop_row(item[2])]
    # Stable on (timestamp, file position): rows with an equal or unparseable
    # stamp keep their relative file order instead of reaching the previous
    # job's calls.
    timed.sort(key=lambda item: (item[0] or float("inf"), item[1]))
    author_calls: list[str] = []
    reviewers: list[str] = []
    for _stamp, _index, row in timed:
        model = _ledger_model(row)
        if not model or _ledger_failed(row):
            continue
        if _ledger_phase(row) == "review":
            if model not in reviewers:
                reviewers.append(model)
        elif model not in author_calls:
            author_calls.append(model)
    named_author = (author_record or {}).get("model")
    launched = (author_record or {}).get("launched")
    earliest = author_calls[0] if author_calls else None
    if named_author and (not author_calls or named_author in author_calls):
        # The loop named its author and the ledger agrees (or shows no
        # successful call to contradict it).
        author = named_author
    elif launched and launched in author_calls:
        # The loop named nobody, or a model that served no call: the model
        # the worker itself launched wins whenever the ledger saw it serve.
        author = launched
    else:
        # Only when the launched model served nothing: the one that actually
        # served first.
        author = earliest
    reviewers = [m for m in reviewers if m != author]
    # No ledger reviewer at all: the loop's named reviewers are the only
    # evidence left, so keep them rather than reporting an empty review.
    if not reviewers:
        reviewers = [m for m in (reviewer_record or {}).get("reviewers", []) if m and m != author]
    if not author and not reviewers:
        return None
    return {"author": author, "reviewers": reviewers, "source": "ledger"}


# ---------------------------------------------------------------------------
# Workspace containment (incident 2026-10-17, HYDRA, job
# fix:p3-npu-d-depends-r2).
#
# The worker ALWAYS creates WORKSPACE_ROOT/<job_id> and nothing else, but a
# codex job launched with `codex exec --sandbox danger-full-access` could find
# and edit/switch branches in ANY directory the user owns -- that job reached
# into another session's live image-build clone
# ~/Projects/p3-amd64-20261017/cix-installer. Two independent layers close
# that: (1) the sandbox itself, (2) a before/after snapshot of the git state
# of ~/Projects repos for EVERY driver (codex AND zoder), which fails the job
# rather than touching someone else's tree.
# ---------------------------------------------------------------------------

# Opt-in that allows an operator to run the codex driver unsandboxed. Absent
# it, danger-full-access is refused regardless of what CODEX_SANDBOX says.
# Extra writable roots handed to codex: only TMPDIR, and only when it already
# lives INSIDE this job's workspace. Never a path outside WORKSPACE_ROOT.
PROTECTED_PROJECTS_GLOBS = ("*", "*/*")
PROTECTED_REPO_SCAN_LIMIT = 200


def assert_workdir_in_workspace(workdir: str) -> str:
    """Refuse any git operation against a directory outside WORKSPACE_ROOT.

    Defence in depth against (2): a job's repo must never resolve to a
    pre-existing local checkout somewhere else on the host. Returns the
    resolved workdir so callers can use the anchored path.
    """
    root = os.path.realpath(WORKSPACE_ROOT)
    resolved = os.path.realpath(workdir)
    if resolved != root and not resolved.startswith(root + os.sep):
        raise ValueError(f"workdir {resolved!r} is outside WORKSPACE_ROOT {root!r}; refusing")
    return resolved


# ---------------------------------------------------------------------------
# ARGONAS-only push target (incident 2026-10-25, job 01a17539-d8ca).
#
# TYDEUS pushed job 01a17539-d8ca's branch to PUBLIC GitLab: the workspace
# origin was https://gitlab.com/ncz-os/zoder.git (REPO_MAP's zoder entry, and
# the registry helper's clone.remotes fallback). Fleet policy is that
# automation pushes ONLY to the registry's ARGONAS clone, as jasonperlow.
#
# Three choke points, all in this section:
#   * _force_workspace_origin -- after the clone, before the driver runs:
#     origin points at the ARGONAS URL, pushurl too, and any remote whose
#     url/pushurl is a public forge is removed from the workspace config.
#   * guard_push_target -- immediately before EVERY `git push`, re-reads the
#     resolved push url and refuses anything that is not ARGONAS-as-jasonperlow.
#   * _git_remote_mutation_refusal -- the same check for a `git remote add` /
#     `set-url` the finalizer might perform.
# ---------------------------------------------------------------------------


def _git_config(workdir: str, env: dict, *args: str) -> str:
    try:
        proc = _job_subprocess_run(
            ["git", "-C", workdir, "config", *args],
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return ""
    # A stubbed subprocess.run may return None; a config read must never raise.
    return (getattr(proc, "stdout", "") or "").strip()


def workspace_remote_config(workdir: str, env: dict) -> str:
    """``remote.<name>.<key> <value>`` lines for every configured remote."""
    return _git_config(workdir, env, "--get-regexp", r"^remote\..*")


# Test-only escape hatch for offline push tests, which redirect the ARGONAS
# ssh url to a local bare repo with url.<base>.insteadOf. It relaxes ONLY the
# rewrite check below; the configured url must still be an ARGONAS clone and
# `_force_workspace_origin` still refuses to leave a non-ARGONAS origin in
# place. Production never sets it (it is a module attribute, not an env var).
ALLOW_LOCAL_TRANSPORT_REWRITE = False


def guard_workspace_push(workdir: str, env: dict, remote: str = "origin") -> str | None:
    """None when `git push <remote>` would reach the ARGONAS clone, else why not.

    Gates on BOTH the configured push url and the url git actually dials:
    ``url.<base>.insteadOf`` (or a ``--push`` override) can redirect a remote
    to a different host after configuration, and the incident this guards
    against was precisely a push that landed somewhere other than ARGONAS.
    """
    configured = configured_push_url(workdir, env, remote)
    refusal = guard_push_target(configured, where=f"{remote} (configured)")
    if refusal:
        return refusal
    if ALLOW_LOCAL_TRANSPORT_REWRITE:
        # Tests only. Set by a test module attribute, never from the
        # environment: production has no way to switch this on, and the
        # CONFIGURED url above must still be an ARGONAS clone.
        return None
    effective = resolved_push_url(workdir, env, remote)
    # git rewrote the url (url.<base>.insteadOf, or a --push override).
    # A rewrite may point at the same ARGONAS repo (spelling only), but never
    # at a different host or path: an insteadOf rule is otherwise a one-line
    # way to send the push somewhere ARGONAS never sees.
    if effective and effective != configured and not push_policy.is_url_equivalent(effective, configured):
        return (
            f"push_refused: {remote} is configured as "
            f"{push_policy.redact_remote_url(configured)!r} but git would dial "
            f"{push_policy.redact_remote_url(effective)!r} (rewritten by "
            "config). Automation pushes to ARGONAS only."
        )
    return None


def guard_push_target(push_url: str | None, *, where: str = "push") -> str | None:
    """None when ``push_url`` is a legal ARGONAS target, else the refusal text."""
    reason = push_policy.push_refusal_reason(push_url)
    if not reason:
        return None
    # The url is quoted verbatim in the refusal, and that text reaches the job
    # row: a forge remote may carry a token in its userinfo, so it is redacted
    # here rather than logged.
    return (
        f"push_refused: {where} target "
        f"{push_policy.redact_remote_url(push_url)!r} is not the ARGONAS clone "
        f"(ssh://{push_policy.ARGONAS_USER}@{push_policy.ARGONAS_HOST}"
        f"{push_policy.ARGONAS_GIT_ROOT}...): {reason}. Automation pushes to "
        "ARGONAS only; the orchestrator pushes to forges after review."
    )


def configured_push_url(workdir: str, env: dict, remote: str = "origin") -> str:
    """The url configured for pushes, BEFORE any url.<base>.insteadOf rewrite.

    RACE SCOPE, stated plainly: this reads ``.git/config`` with no lock, so a
    writer that mutates the file between this read and the ``git push`` that
    follows it is not observed. That window is accepted rather than locked,
    because the only thing inside it is the driver, and the driver runs
    BEFORE this guard -- the sequence is clone -> _force_workspace_origin ->
    driver -> guard -> push, so a driver edit is already in the file when it
    is read. Nothing else runs concurrently in a job workspace: the worker
    owns it, the reaper is post-driver, and jobs get one workspace each. A
    lock would add a failure mode (stuck lock, stale pid) to defend against a
    writer that by construction cannot exist. What protects us if that ever
    stops being true is not this read but the post-rewrite re-check in
    _force_workspace_origin and the url `git` itself resolves at push time,
    which is re-read by resolved_push_url and gated separately.

    ``pushurl`` wins over ``url`` (that is how git decides), and within a key
    the LAST value in the file wins: ``git config --get-all`` lists values in
    read order, so the final line is the one in effect. Returning the first
    would report a shadowed value -- a stale forge URL could then look like
    "not configured" while git still dials it.
    """
    for key in (f"remote.{remote}.pushurl", f"remote.{remote}.url"):
        values = [value.strip() for value in _git_config(workdir, env, "--get-all", key).splitlines() if value.strip()]
        if values:
            return values[-1]
    return ""


def resolved_push_url(workdir: str, env: dict, remote: str = "origin") -> str:
    """The url `git push <remote>` would use (pushurl wins over url).

    NOTE: git applies ``url.<base>.insteadOf`` here, so this can differ from
    what is configured. ``configured_push_url`` is the value to gate on; this
    one is what git will actually dial.
    """
    try:
        proc = _job_subprocess_run(
            ["git", "-C", workdir, "remote", "get-url", "--push", remote],
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return ""
    return (getattr(proc, "stdout", "") or "").strip()


def git_remote_mutation_refusal(url: str | None) -> str | None:
    """Refuse a `git remote add`/`set-url` that points at a public forge.

    Only forge/web URLs are refused here: the workspace's own origin is
    deliberately set to an ssh URL on the ARGONAS host, and any other
    ARGONAS-host remote is judged again at push time by guard_push_target.
    """
    if push_policy.is_https_remote(url) or push_policy.is_public_forge_url(url):
        return (
            f"remote_refused: {push_policy.redact_remote_url(url)!r} is a "
            "public forge; automation may only configure the ARGONAS clone as "
            "a remote"
        )
    return None


def _force_workspace_origin(workdir: str, repo_url: str, env: dict) -> str | None:
    """Point the workspace's origin at ``repo_url`` and strip forge remotes.

    Returns None on success, or an error string (the caller fails the job with
    failure_reason=no_private_remote). Never pushes, never fetches.
    """
    canonical = push_policy.canonical_argonas_url(repo_url)
    if not canonical:
        return (
            f"no_private_remote: clone url "
            f"{push_policy.redact_remote_url(repo_url)!r} is not an ARGONAS "
            f"remote; refusing to leave it as the workspace origin"
        )
    try:
        has_origin = _job_subprocess_run(
            ["git", "-C", workdir, "remote", "get-url", "origin"],
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        has_origin = None
    added = False
    try:
        if getattr(has_origin, "returncode", 1) != 0:
            _job_subprocess_run(
                ["git", "-C", workdir, "remote", "add", "origin", canonical],
                env=env,
                capture_output=True,
                text=True,
                timeout=30,
                check=True,
            )
            # `remote add` already sets remote.origin.url, but not the push
            # url; only the push url needs the follow-up below.
            added = True
        # Both url and pushurl: the pushurl wins for `git push origin`, so a
        # stale forge pushurl left by an earlier job must be overwritten too.
        # When `remote add` just ran there is nothing to overwrite, so the
        # extra `set-url` is skipped rather than issued twice for one value.
        if not added:
            _job_subprocess_run(
                ["git", "-C", workdir, "remote", "set-url", "origin", canonical],
                env=env,
                capture_output=True,
                text=True,
                timeout=30,
                check=True,
            )
        _job_subprocess_run(
            [
                "git",
                "-C",
                workdir,
                "remote",
                "set-url",
                "--push",
                "origin",
                canonical,
            ],
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
            check=True,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return f"no_private_remote: could not set the workspace origin to ARGONAS: {exc}"
    # STEP 2 -- STRIP every non-private remote from the workspace config.
    # This is the "strip forge remotes" half of the contract: after this loop
    # the workspace has exactly one remote, `origin`, and it is the ARGONAS
    # clone. The scan is deliberately broader than a forge-host match (see
    # push_policy.non_private_remotes): a personal fork over ssh, a root@
    # ARGONAS url, a bind-mounted local path or a token-bearing https url is
    # just as much a way to push past ARGONAS, so it goes too. `remote
    # remove` drops every url/pushurl/fetch key for the name in one go.
    #
    # Names are read back AFTER the rewrite above, so the scan sees the
    # origin just set, and keep="origin" guarantees the good one survives.
    for name in push_policy.non_private_remotes(workspace_remote_config(workdir, env), keep="origin"):
        _job_subprocess_run(
            ["git", "-C", workdir, "remote", "remove", name],
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        print(
            f"[hive-worker:{WORKER_KIND}] removed non-ARGONAS remote {name!r} from the job workspace",
            flush=True,
        )
    # STEP 3 -- verify what git will actually push to, not what we asked it to
    # set. A remote that survived the loop, or an url.<base>.insteadOf
    # rewrite, shows up here and fails the job instead of reaching a forge.
    actual = resolved_push_url(workdir, env)
    reason = push_policy.push_refusal_reason(actual)
    if reason:
        return (
            f"no_private_remote: workspace origin resolved to "
            f"{push_policy.redact_remote_url(actual)!r}, which is not the "
            f"ARGONAS clone: {reason}"
        )
    return None


# ---------------------------------------------------------------------------
# Job-workspace process reaper (incident 2026-10-21, job 01a1601b).
#
# The driver's process group is killed on timeout (os.killpg of the child we
# spawned), but an agent is free to spawn DETACHED background processes that
# call setsid()/start their own session -- those leave our process group and
# survive the killpg. Job 01a1601b's agent started 368 `yes` processes whose
# cwd was the job workspace; they were still running 2 hours after the job's
# 7200 s timeout expired. Every such process is killed here AFTER the driver
# exits, matched ONLY by ownership + working directory -- never by
# pattern-matching command lines (a command line is attacker-controlled and
# would both miss disguised leftovers and risk killing an unrelated process).
#
# Safety rules:
#   * only processes whose real /proc/<pid>/cwd resolves INSIDE this job's
#     workspace directory,
#   * only processes owned by the worker's own uid,
#   * never the worker itself and never any ancestor of the worker,
#   * SIGTERM -> grace period -> SIGKILL, always by exact PID.
# ---------------------------------------------------------------------------

REAP_TERM_GRACE_SEC = float(os.environ.get("REAP_TERM_GRACE_SEC", "5.0"))
REAP_POLL_SEC = float(os.environ.get("REAP_POLL_SEC", "0.2"))


def _proc_stat_fields(pid: int) -> list[str]:
    """The whitespace-separated fields of /proc/<pid>/stat AFTER the comm.

    comm may itself contain spaces and parentheses, so the fields are taken
    from AFTER the final ')': field 0 is the process state, field 1 its PPID.
    Returns [] when the process is gone or /proc is unreadable.
    """
    try:
        with open(f"/proc/{pid}/stat", "rb") as fh:
            stat_line = fh.read().decode("utf-8", "replace")
    except OSError:
        return []
    close = stat_line.rfind(")")
    if close < 0:
        return []
    return stat_line[close + 1 :].split()


def _ancestors_of(pid: int) -> set[int]:
    """pids on this process's own ancestor chain (pid itself excluded).

    Built by walking /proc/<pid>/stat's PPID field up to pid 1. If /proc is
    unreadable (a container without procfs) we degrade to "unknown" and return
    an empty set -- the caller then relies on the uid+cwd filter, which can
    only ever select a process sitting inside the job workspace.
    """
    seen: set[int] = set()
    current = pid
    while current and current > 1:
        fields = _proc_stat_fields(current)
        if len(fields) < 2:
            break
        try:
            ppid = int(fields[1])
        except ValueError:
            break
        seen.add(ppid)
        current = ppid
    return seen


# Shared per-user services that may legitimately have their cwd inside a job
# workspace and must never be reaped with it (2026-10-21): zoder cold-starts
# `zeroclaw daemon --ephemeral` from whatever directory the first zoder of the
# session runs in, so the daemon's cwd is often the workspace of the job that
# happened to start it, while every other zoder on the host talks to it over
# ~/.zoder/data/daemon.sock. Reaping it at the end of that job kills the agent
# of every other job still running. Identified by /proc/<pid>/exe (the binary
# actually executing), never by the command line.
REAP_SHARED_DAEMON_BINARIES = tuple(
    path.strip()
    for path in os.environ.get("REAP_SHARED_DAEMON_BINARIES", "~/.local/bin/zeroclaw").split(",")
    if path.strip()
)


def _shared_daemon_paths() -> frozenset[str]:
    """Resolved paths of the shared daemon binaries on this host."""
    paths = set()
    for path in REAP_SHARED_DAEMON_BINARIES:
        try:
            paths.add(os.path.realpath(os.path.expanduser(path)))
        except OSError:
            continue
    return frozenset(paths)


def _is_shared_daemon(pid: int) -> bool:
    """True when ``pid`` executes the installed shared daemon binary itself.

    Matched on the resolved binary path, not the basename, so a copy or
    renamed executable that a job drops into its workspace is not exempt.
    """
    try:
        exe = os.readlink(f"/proc/{pid}/exe")
    except OSError:
        return False
    # The kernel appends " (deleted)" when the binary was replaced on disk
    # (e.g. a reinstall) while the daemon kept running.
    exe = exe.removesuffix(" (deleted)")
    return exe in _shared_daemon_paths()


def _pid_in_workspace(pid: int, root: str, uid: int) -> bool:
    """True when ``pid`` is owned by ``uid``, its realpath'd cwd is ``root``
    or below it, and it is not a shared daemon (see _is_shared_daemon)."""
    proc_dir = f"/proc/{pid}"
    try:
        if os.stat(proc_dir).st_uid != uid:
            return False
        cwd = os.readlink(f"{proc_dir}/cwd")
    except (OSError, ValueError):
        return False
    try:
        resolved = os.path.realpath(cwd)
    except OSError:
        return False
    if resolved != root and not resolved.startswith(root + os.sep):
        return False
    return not _is_shared_daemon(pid)


def _workspace_processes(workspace: str, uid: int, exclude: set[int]) -> list[int]:
    """pids owned by ``uid`` whose cwd is inside ``workspace`` (not excluded).

    The workspace is realpath'd here and the cwd of every candidate is also
    realpath'd before the containment test, so a symlinked or `..`-escaping
    cwd can never be mistaken for "inside" and, conversely, a process that
    merely *mentions* the path without actually being there is not selected.
    """
    try:
        root = os.path.realpath(workspace)
    except OSError:
        return []
    if not root or not os.path.isdir(root):
        return []
    pids: list[int] = []
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        pid = int(entry)
        if pid == os.getpid() or pid in exclude:
            continue
        if _pid_in_workspace(pid, root, uid):
            pids.append(pid)
    return pids


def _proc_comm(pid: int) -> str:
    """Best-effort comm for a pid, for logging only ('' if unavailable)."""
    try:
        with open(f"/proc/{pid}/comm", "rb") as fh:
            return fh.read().decode("utf-8", "replace").strip()
    except OSError:
        return ""


def _pid_alive(pid: int) -> bool:
    """True while ``pid`` is a process that can still run or hold resources.

    A ZOMBIE (state ``Z``) is NOT alive for our purposes: it has already been
    killed and is only waiting for its parent to wait() it, it consumes no
    CPU and no memory, and a further SIGKILL to it is a no-op. Counting a
    zombie as alive would make the SIGTERM->SIGKILL escalation loop believe a
    reaped process ignored SIGTERM and would report a false leak. /proc/<pid>
    keeps existing for a zombie, so the state must be read explicitly.
    """
    fields = _proc_stat_fields(pid)
    if fields:
        return fields[0] != "Z"
    return os.path.isdir(f"/proc/{pid}")


def _proc_start_time(pid: int) -> str:
    """Kernel start time of ``pid`` (/proc/<pid>/stat field 22), '' if gone.

    Paired with the pid it identifies one process for its whole life: a pid
    that is freed and reused gets a different start time, so re-checking it
    before every signal keeps the reaper from hitting an unrelated process
    that inherited a leftover's pid during the grace period.
    """
    fields = _proc_stat_fields(pid)
    # fields[0] is stat field 3 (state), so field 22 (starttime) is index 19.
    return fields[19] if len(fields) > 19 else ""


REAP_MAX_SCANS = int(os.environ.get("REAP_MAX_SCANS", "5"))


def _pin_target(pid: int, root: str, uid: int) -> tuple[int | None, str] | None:
    """Pin ``pid`` and confirm the pinned process is still a workspace leftover.

    Returns (pidfd or None, start_time), or None when the pid is gone or now
    names a process that does not qualify. With a pidfd every later signal
    goes to exactly this process, so a pid freed and reused at any point
    after the check can never be hit. Without pidfd support (old kernel or
    Python) the recorded start time is re-checked before each os.kill.
    """
    start = _proc_start_time(pid)
    if not start:
        return None
    fd = None
    if hasattr(os, "pidfd_open"):
        try:
            fd = os.pidfd_open(pid)
        except ProcessLookupError:
            return None
        except OSError:
            fd = None
    # Re-verify AFTER pinning: a pid reused between the scan and the pin
    # either changes the start time or fails the workspace/uid check.
    if _proc_start_time(pid) != start or not _pid_in_workspace(pid, root, uid):
        if fd is not None:
            os.close(fd)
        return None
    return fd, start


def _signal_target(pid: int, fd: int | None, start: str, sig: int) -> bool:
    """Send ``sig`` to the pinned process; False if it is gone or not ours."""
    try:
        if fd is not None:
            signal.pidfd_send_signal(fd, sig)
        else:
            if _proc_start_time(pid) != start:
                return False
            os.kill(pid, sig)
        return True
    except ProcessLookupError:
        return False


def _target_alive(pid: int, start: str) -> bool:
    """The pinned process is still running (not exited, not a zombie)."""
    return _proc_start_time(pid) == start and _pid_alive(pid)


def reap_workspace_processes(workspace: str) -> int:
    """Terminate leftover processes rooted in ``workspace``; return the count.

    Runs after a job ends (any status) so detached background processes the
    driver spawned cannot outlive the job. Selection is uid + realpath'd cwd
    inside the workspace (never the command line), excluding the worker, its
    ancestors and shared daemons. Each target is pinned with a pidfd and
    re-verified before it is signalled (SIGTERM, grace, SIGKILL). The
    workspace is re-scanned up to REAP_MAX_SCANS times so a leftover that
    forked during cleanup is reaped too. The count is the number of pinned
    processes that are gone afterwards; it is reported on the job result as
    ``reaped_processes``.
    """
    if not workspace:
        return 0
    try:
        root = os.path.realpath(workspace)
    except OSError:
        return 0
    uid = os.getuid()
    excluded = _ancestors_of(os.getpid()) | {os.getpid(), 1}
    pinned: dict[int, tuple[int | None, str]] = {}
    signalled: set[int] = set()
    try:
        for _ in range(max(1, REAP_MAX_SCANS)):
            batch: dict[int, tuple[int | None, str]] = {}
            for pid in _workspace_processes(workspace, uid, excluded):
                if pid in pinned:
                    # Already handled (TERM, grace, KILL) in an earlier pass;
                    # a re-scan only looks for leftovers forked since then.
                    continue
                target = _pin_target(pid, root, uid)
                if target is not None:
                    pinned[pid] = target
                    batch[pid] = target
            if not batch:
                break
            for pid, (fd, start) in batch.items():
                comm = _proc_comm(pid)
                try:
                    sent = _signal_target(pid, fd, start, signal.SIGTERM)
                except PermissionError:
                    sent = False
                    print(
                        f"[hive-worker:{WORKER_KIND}] reap: no permission to SIGTERM pid={pid} comm={comm!r}",
                        flush=True,
                    )
                if sent:
                    signalled.add(pid)
                    print(
                        f"[hive-worker:{WORKER_KIND}] reap: SIGTERM pid={pid} comm={comm!r} workspace={workspace}",
                        flush=True,
                    )
            deadline = time.time() + REAP_TERM_GRACE_SEC
            surviving = dict(batch)
            while surviving and time.time() < deadline:
                surviving = {pid: t for pid, t in surviving.items() if _target_alive(pid, t[1])}
                if surviving:
                    time.sleep(REAP_POLL_SEC)
            for pid, (fd, start) in sorted(surviving.items()):
                comm = _proc_comm(pid)
                try:
                    sent = _signal_target(pid, fd, start, signal.SIGKILL)
                except PermissionError:
                    sent = False
                    print(
                        f"[hive-worker:{WORKER_KIND}] reap: no permission to SIGKILL pid={pid} comm={comm!r}",
                        flush=True,
                    )
                if sent:
                    signalled.add(pid)
                    print(
                        f"[hive-worker:{WORKER_KIND}] reap: SIGKILL pid={pid} comm={comm!r} (ignored SIGTERM)",
                        flush=True,
                    )
        # A SIGKILLed process needs a moment to read as gone (or as a zombie
        # until its parent waits), so settle briefly instead of sampling once.
        settle_until = time.time() + REAP_POLL_SEC * 5
        while time.time() < settle_until:
            if not any(_target_alive(pid, t[1]) for pid, t in pinned.items()):
                break
            time.sleep(REAP_POLL_SEC)
        # Only what this call signalled and is gone now: a target that exited
        # on its own before any signal was not reaped by us.
        return sum(1 for pid in signalled if not _target_alive(pid, pinned[pid][1]))
    finally:
        for fd, _start in pinned.values():
            if fd is not None:
                try:
                    os.close(fd)
                except OSError:
                    pass


def resolve_codex_sandbox(value: str | None = None) -> str:
    """Return the sandbox mode the codex driver may run with.

    CODEX_SANDBOX is still honoured as an override, but
    danger-full-access is refused unless the operator opted in explicitly on
    the host -- that mode is what let a job edit another session's clone.
    """
    sandbox = (value if value is not None else CODEX_SANDBOX).strip()
    if not sandbox:
        return DEFAULT_CODEX_SANDBOX
    if sandbox == UNSANDBOXED_CODEX_MODE:
        if os.environ.get(HIVE_ALLOW_UNSANDBOXED_CODEX_ENV) != "1":
            raise RuntimeError(
                f"CODEX_SANDBOX={UNSANDBOXED_CODEX_MODE!r} refused: an unsandboxed "
                "codex run can edit any directory the user owns (incident "
                "2026-10-17). Set "
                f"{HIVE_ALLOW_UNSANDBOXED_CODEX_ENV}=1 on the host to allow it."
            )
        print(
            f"[hive-worker:{WORKER_KIND}] WARNING: {HIVE_ALLOW_UNSANDBOXED_CODEX_ENV}=1 "
            f"-- running codex UNSANDBOXED ({UNSANDBOXED_CODEX_MODE}); it may modify "
            "any path the user owns",
            flush=True,
        )
    return sandbox


class CodexModelError(Exception):
    """A codex job named a model this worker must not run.

    ``error`` is the bus ``error`` code the failed row carries
    (``unknown_codex_model``), ``model`` the name the job asked for and
    ``detail`` the operator-facing explanation.
    """

    error = "unknown_codex_model"

    def __init__(self, model: str, detail: str = "") -> None:
        self.model = model
        self.detail = detail or (
            f"codex model {model!r} is not runnable by this worker: allowed "
            f"{', '.join(CODEX_ALLOWED_MODELS)}; {CODEX_AUTHORIZATION_MODEL} only "
            "with codex_model_authorization naming it"
        )
        super().__init__(self.detail)


def codex_job_model(job: dict) -> str:
    """The gpt-* model the JOB names (normalized), or "" when it names none.

    The FIRST gpt-* entry in preferred_models wins: preferred_models is a
    ranked list, so its first gpt-* entry is the model the submitter ranked
    highest among the Codex rungs. Names are matched case-insensitively with
    any ``openai/`` prefix stripped.
    """
    models = job.get("preferred_models")
    if isinstance(models, str):
        models = [models]
    if not isinstance(models, (list, tuple)):
        return ""
    for raw in models:
        name = _codex_model_name(raw)
        if name.startswith("gpt-"):
            return name
    return ""


def codex_model_authorized(job: dict, model: str) -> bool:
    """Whether ``job`` carries the operator authorization to run ``model``.

    The requested model must be canonical. Normalize the job's authorization
    field before checking that it names the requested Astra version.
    """
    if model not in CODEX_AUTHORIZATION_MODELS:
        return False
    recorded = _codex_model_name(job.get("codex_model_authorization"))
    return recorded == model


def resolve_codex_model(job: dict) -> str:
    """The codex model THIS job runs on this worker.

    * a gpt-* model in CODEX_ALLOWED_MODELS is run as named;
    * a model in CODEX_AUTHORIZATION_MODELS only when the job carries
      ``codex_model_authorization`` naming it;
    * any other gpt-* name raises CodexModelError (unknown_codex_model) --
      never a silent substitution, never a fallback to CODEX_MODEL;
    * a job naming NO gpt-* model runs CODEX_MODEL, exactly as before.

    There is no auto-escalation here: an unresolved luna run is redispatched
    by the doctor/orchestrator with terra/sol, never climbed by the worker.
    """
    wanted = codex_job_model(job)
    if not wanted:
        return CODEX_MODEL
    if wanted in CODEX_ALLOWED_MODELS:
        return wanted
    if codex_model_authorized(job, wanted):
        return wanted
    if wanted in CODEX_AUTHORIZATION_MODELS:
        raise CodexModelError(
            wanted,
            f"codex model {wanted!r} needs codex_model_authorization={wanted!r} on the job",
        )
    raise CodexModelError(wanted)


# Appended (never prepended: the worker takes the commit subject from the brief's
# first line) to every Codex prompt. Inside the workspace-write sandbox ~/.zoder
# and the git metadata are read-only by design, so an agent that tries to commit,
# push or run `zoder review` itself only fails (job 01a178c2-44ac, 2026-10-26);
# the worker commits, reviews and pushes after the agent exits.
CODEX_WORKER_NOTE = (
    "\n\nWorker note: leave your edits uncommitted in the workspace. Do not run "
    "git commit, git push or zoder review: the sandbox cannot write them, and the "
    "worker commits, reviews and pushes after you exit."
)


def codex_exec_args(workdir: str, sandbox: str | None = None, model: str | None = None) -> list[str]:
    """Argv for `codex exec`, sandboxed to this job's workspace by default.

    workspace-write + network_access keeps `git fetch`/`git push` working
    (jobs deliver by pushing), while the sandbox root and --cd pin the agent
    inside WORKSPACE_ROOT/<job_id>. ``model`` is the PER-JOB model from
    resolve_codex_model; omitted (the host-default path, and the old call
    sites) it is CODEX_MODEL.
    """
    return [
        "exec",
        "--sandbox",
        resolve_codex_sandbox(sandbox),
        "-c",
        'approval_policy="never"',
        "-c",
        "sandbox_workspace_write.network_access=true",
        "--cd",
        workdir,
        "--skip-git-repo-check",
        "-m",
        (model or "").strip() or CODEX_MODEL,
    ]


def codex_invocation(workdir: str, model: str, description: str = "") -> list[str]:
    """The full `codex exec` command line this job runs, model included.

    The worker note is appended (never prepended: the worker takes the commit
    subject from the brief's first line).
    """
    return [
        _find_driver("codex"),
        # ``model=`` is a KEYWORD on purpose: the second POSITIONAL parameter of
        # codex_exec_args is ``sandbox``, which must stay on host policy. Passing
        # the model positionally would bind it to the sandbox slot. str() keeps
        # Popen's argv all-strings.
        #   test_model_is_pinned_by_keyword_not_the_sandbox_slot asserts both
        #   slots: --sandbox == resolve_codex_sandbox(), -m == the job's model.
        *codex_exec_args(workdir, model=str(model)),
        description + CODEX_WORKER_NOTE,
    ]


def _within_root(path: str, root: str) -> bool:
    """True when resolved ``path`` is ``root`` itself or lies below it.

    Both arguments are resolved with ``realpath`` first, so a symlinked
    entry is judged by where it really points (the protection scope follows
    the location, never a symlink's textual prefix). Containment is decided
    with ``os.path.commonpath`` rather than string prefix matching: that
    handles a ``root`` carrying a trailing separator, a ``root`` of ``/``
    (where ``root + os.sep`` would be ``//``), and a sibling whose name
    merely shares the prefix (``/srv/repo-extra`` is NOT inside
    ``/srv/repo``). ``commonpath`` raises ``ValueError`` for paths on
    different drives / mixing absolute and relative forms; that is never
    containment, so it answers False.
    """
    real_root = os.path.realpath(root)
    real = os.path.realpath(path)
    try:
        return os.path.commonpath([real, real_root]) == real_root
    except ValueError:
        return False


def _protected_repos(
    projects_root: str,
    workspace_root: str | None = None,
    job_workspace: str | None = None,
) -> list[str]:
    """Git repos under ``projects_root`` that stay protected from this job.

    Scoping (2026-11-23, arm64 build host false positives): when BOTH
    ``workspace_root`` and ``job_workspace`` are given, checkouts inside
    either scope are excluded -- the job's own workspace is never
    "protected", and sibling job directories / other clones inside the
    workspace root are never attributed to this job. Checkouts OUTSIDE
    both scopes (e.g. another session's ``~/Projects`` clone) remain
    protected: that is the 2026-10-17 escape defence, and a move there is
    still reported -- ``classify_protection_moves`` downgrades it to a
    warning when a live external owner is named. When EITHER scope is
    missing, no exclusion happens and every repo under ``projects_root``
    is inspected (legacy host behaviour); a partial scope never silently
    narrows the scan. Tilde paths are expanded for every root argument and
    containment is decided by ``_within_root`` (realpath + commonpath), so a
    trailing separator on a scope and a sibling name that merely shares a
    prefix are both handled correctly.
    """
    root = os.path.expanduser(projects_root)
    ws_root = os.path.realpath(os.path.expanduser(workspace_root)) if workspace_root else None
    job_root = os.path.realpath(os.path.expanduser(job_workspace)) if job_workspace else None
    scoped = bool(ws_root and job_root)

    def inside_scope(path: str) -> bool:
        if not scoped:
            return False
        return any(_within_root(path, r) for r in (ws_root, job_root))

    found: list[str] = []
    for pattern in PROTECTED_PROJECTS_GLOBS:
        for path in sorted(glob.glob(os.path.join(root, pattern))):
            if not os.path.isdir(path):
                continue
            if os.path.isdir(os.path.join(path, ".git")) and not inside_scope(path):
                found.append(path)
            if len(found) > PROTECTED_REPO_SCAN_LIMIT:
                print(
                    f"[hive-worker:{WORKER_KIND}] protection: more than "
                    f"{PROTECTED_REPO_SCAN_LIMIT} repos under {root}; skipping the "
                    "snapshot rather than scanning unbounded",
                    flush=True,
                )
                return []
    return found


def _repo_head_and_branch(path: str, env: dict) -> tuple[str, str] | None:
    def run(args: list[str]) -> str | None:
        try:
            out = _job_subprocess_run(
                ["git", "-C", path, *args],
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                text=True,
                timeout=15,
                check=False,
            )
        except (OSError, subprocess.SubprocessError):
            return None
        return (out.stdout or "").strip() if out is not None else None

    head = run(["rev-parse", "HEAD"])
    if not head:
        return None
    branch = run(["symbolic-ref", "--short", "HEAD"]) or "DETACHED"
    return head, branch


def snapshot_protected_repos(
    env: dict | None = None,
    projects_root: str = "~/Projects",
    workspace_root: str | None = None,
    job_workspace: str | None = None,
) -> dict[str, tuple[str, str]]:
    """HEAD sha + branch for every protected repo (depth 2, bounded).

    With BOTH ``workspace_root`` and ``job_workspace`` supplied, repos
    inside either scope are excluded from the scan (see
    ``_protected_repos``); checkouts outside both scopes stay protected.
    Without both scopes it scans ``projects_root`` exactly as before.
    """
    env = env if env is not None else os.environ.copy()
    snapshot: dict[str, tuple[str, str]] = {}
    for path in _protected_repos(
        projects_root, workspace_root=workspace_root, job_workspace=job_workspace
    ):
        state = _repo_head_and_branch(path, env)
        if state:
            snapshot[path] = state
    return snapshot


def protection_enforced() -> bool:
    """Whether a moved ~/Projects checkout fails the job (vs. a warning).

    HIVE_PROTECT_ENFORCE=1 / 0 decides explicitly. Unset, only the codex
    driver enforces: it is the one whose agent had full filesystem reach
    (2026-10-17 escape), while other sessions' builds on the same host move
    their own checkouts legitimately during long zoder runs.
    """
    value = os.environ.get("HIVE_PROTECT_ENFORCE", "").strip()
    if value in ("1", "0"):
        return value == "1"
    return WORKER_KIND == "codex"


def compare_protected_repos(
    before: dict[str, tuple[str, str]],
    env: dict | None = None,
    projects_root: str = "~/Projects",
    workspace_root: str | None = None,
    job_workspace: str | None = None,
) -> list[dict]:
    """Repos whose HEAD/branch moved during the run (never auto-reverted).

    Scopes the post-run scan with ``workspace_root`` / ``job_workspace``
    exactly like the pre-run snapshot: with both scopes supplied, a move
    inside the job workspace (the job's own clone/task branch) or inside
    another job's workspace directory is never reported, while a move of
    a checkout outside both scopes is. With either scope missing the
    comparison falls back to the legacy unscoped scan.
    """
    after = snapshot_protected_repos(
        env=env,
        projects_root=projects_root,
        workspace_root=workspace_root,
        job_workspace=job_workspace,
    )
    violations = []
    for path, (head, branch) in sorted(after.items()):
        previous = before.get(path)
        if previous is None:
            continue
        if previous != (head, branch):
            violations.append({"path": path, "before": previous, "after": (head, branch)})
    return violations


def filter_protected_moves(
    moved: list[dict],
    *,
    workspace_root: str | None = None,
    job_workspace: str | None = None,
) -> tuple[list[dict], list[dict]]:
    """Split moved checkouts into ``(violations, dropped)`` by scope.

    With BOTH scopes supplied, an entry whose path lies inside the job
    workspace or inside the workspace root is dropped (returned in the
    second list, never attributed to this job): sibling job directories
    and other clones inside the workspace root are not this job's work.
    Entries outside both scopes are kept as violations -- another
    session's checkout under the home (a Sky1-style clone) is still
    protected, and attribution happens later in
    ``classify_protection_moves``. When EITHER scope is missing, nothing
    is dropped: every entry is kept and the dropped list is empty (a
    partial scope never silently narrows the check). Tilde paths are
    expanded for both scope arguments AND for every entry path, and
    containment is decided by ``_within_root`` (realpath + commonpath),
    which resolves a symlinked entry to its target before judging it: a
    move reported at a path that really points inside a scope is in-scope
    work, not an external escape. An entry whose path is missing, blank or
    not a string can never be placed in a scope: ``realpath("")`` would
    resolve to the CWD (usually inside the job workspace) and silently drop
    it, so such an entry is ALWAYS kept as a violation (fail-safe). A
    missing scope is also guarded per entry (``_within_root`` is never
    called with a None root).
    """
    ws_root = os.path.realpath(os.path.expanduser(workspace_root)) if workspace_root else None
    job_root = os.path.realpath(os.path.expanduser(job_workspace)) if job_workspace else None
    if not ws_root or not job_root:
        return list(moved), []
    violations: list[dict] = []
    dropped: list[dict] = []
    for entry in moved:
        raw = entry.get("path")
        if not isinstance(raw, str) or not raw.strip():
            # Unusable path: never resolve it against the CWD (that could
            # land inside a scope and drop the entry silently). Keep it.
            violations.append(entry)
            continue
        # Expand '~' like the scope arguments. '~' is a home-relative path,
        # not a CWD-relative one, so realpath alone would misjudge it.
        path = os.path.expanduser(raw)
        # Explicit None guards: a missing scope can never place an entry
        # "inside" it. The early return above already keeps everything for
        # a partial scope; these guards keep that fail-safe true per entry
        # even if that return is ever refactored away.
        inside_ws = ws_root is not None and _within_root(path, ws_root)
        inside_job = job_root is not None and _within_root(path, job_root)
        if inside_ws or inside_job:
            dropped.append(entry)
        else:
            violations.append(entry)
    return violations, dropped


# ---------------------------------------------------------------------------
# Attribution-aware protection check (2026-11-20). When a protected checkout
# moved during a job, ask WHO moved it before failing: a LIVE process outside
# this job's process tree that owns the repo (cwd under it via /proc, or a
# live busy marker inside it) turns the entry into a protection_warning with
# the owner pid(s); with no such owner the entry keeps today's violation.
#
# The scan is bounded (pid count + wall time) and fails safe: any error is a
# violation -- never silently passed, and nothing is ever auto-reverted.
# HIVE_PROTECT_ENFORCE semantics are preserved by the caller.
# ---------------------------------------------------------------------------

#: Upper bound for live /proc pids scanned per moved repo. The check runs at
#: the end of every job; 5000 comfortably exceeds expected host load. If it
#: is reached the scan is truncated, but the owners found so far are still
#: returned (the scan never raises and never silently fails).
PROTECTED_OWNER_SCAN_LIMIT = 5000

#: Wall-clock budget (seconds) for one attribution scan. If exceeded the
#: remaining pids are skipped; owners found so far are still used.
PROTECTED_OWNER_SCAN_TIMEOUT_S = 5.0

#: Root always qualifies as an owner: it acts on the checkout system-wide and
#: is never a job descendant, so its presence proves an external actor.
PROTECTED_OWNER_ROOT_UID = 0


def _job_process_tree(root_pid: int) -> set[int]:
    """Every descendant of ``root_pid`` (ppid walk from /proc).

    A job's OWN child processes must never mask a violation: if the only
    process sitting in a moved repo is one the job spawned, that proves
    nothing about an external escape. The tree is built in ONE pass over
    /proc (parent -> children map), then traversed breadth-first down from
    ``root_pid`` -- never O(N * depth) directory scans. The frontier stops
    growing naturally when a level has no children, and a depth guard guards
    against pathological process-graph loops.
    """
    children: dict[int, list[int]] = {}
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        pid = int(entry)
        try:
            stat_line = open(f"/proc/{entry}/stat", encoding="utf-8", errors="replace").read()
        except OSError:
            continue
        close = stat_line.rfind(")")
        if close < 0:
            continue
        fields = stat_line[close + 1:].split()
        if len(fields) < 2:
            continue
        try:
            ppid = int(fields[1])
        except ValueError:
            continue
        children.setdefault(ppid, []).append(pid)

    # Standard BFS: queue of parents to expand, `seen` tracks every visited
    # node (the root is marked visited immediately so it can never be
    # re-added as its own child). There is NO arbitrary depth cap and NO
    # redundant queue-size guard: with a valid /proc parent map every node is
    # added to `seen` before it is queued, so the queue drains exactly once
    # per node and the loop always terminates.
    from collections import deque

    queue = deque([root_pid])
    seen: set[int] = {root_pid}
    descendants: set[int] = set()
    while queue:
        for _ in range(len(queue)):  # expand exactly one level
            parent = queue.popleft()
            for child in children.get(parent, ()):
                if child in seen:
                    continue
                seen.add(child)
                descendants.add(child)
                queue.append(child)
    return descendants


def _protected_repo_owner_pids(repo_path: str) -> list[int]:
    """Live pids OUTSIDE this job's process tree whose cwd is under ``repo_path``.

    The scan reads /proc/<pid>/{cwd,stat}: a pid qualifies when it is alive
    (not a zombie), its realpath'd cwd is the repo root or below it, its uid
    is the worker's own uid or root (root acting on the checkout is
    legitimate external ownership -- see PROTECTED_OWNER_ROOT_UID), it is not
    the worker itself, not PID 1, not an ancestor of the worker, and not any
    DESCENDANT of the worker (job children never mask an escape).

    Bounded by ``PROTECTED_OWNER_SCAN_LIMIT`` pids and
    ``PROTECTED_OWNER_SCAN_TIMEOUT_S`` wall seconds; shared daemons are
    excluded (same rule as the workspace reaper). Returns an empty list if
    the repo path is gone or unreadable.
    """
    root = os.path.realpath(repo_path)
    if not os.path.isdir(root):
        root = os.path.realpath(os.path.expanduser(repo_path))
        if not os.path.isdir(root):
            return []
    uid = os.getuid()
    me = os.getpid()
    # Exclude the worker, its ancestors, PID 1, and every job descendant.
    excluded = _ancestors_of(me) | {me, 1} | _job_process_tree(me)
    pids: list[int] = []
    start = time.monotonic()
    for scanned, entry in enumerate(os.listdir("/proc"), 1):
        if scanned > PROTECTED_OWNER_SCAN_LIMIT:
            break
        if time.monotonic() - start > PROTECTED_OWNER_SCAN_TIMEOUT_S:
            break
        if not entry.isdigit():
            continue
        pid = int(entry)
        if pid in excluded:
            continue
        # os.stat + os.readlink in one guarded block; both are path-based and
        # both raise OSError (FileNotFoundError) if the process exits between
        # the directory listing and this point. No file descriptor is opened,
        # so there is nothing to leak.
        try:
            st = os.stat(f"/proc/{pid}")
            cwd = os.readlink(f"/proc/{pid}/cwd")
        except OSError:
            continue
        # UID filter: worker's own user, or root acting on the checkout.
        if st.st_uid != uid and st.st_uid != PROTECTED_OWNER_ROOT_UID:
            continue
        try:
            resolved = os.path.realpath(cwd)
        except OSError:
            continue
        if resolved == root or resolved.startswith(root + os.sep):
            if _is_shared_daemon(pid):
                continue
            if not _pid_alive(pid):
                continue
            pids.append(pid)
    return pids


def _protected_repo_busy_pid(repo_path: str) -> int | None:
    """Pid from a live ``*.hive_busy`` marker inside the repo -- but ONLY when
    that pid is alive AND inside this job's process tree.

    A live pid from another session proves nothing about this job, so a marker
    carrying an external pid is ignored here (the /proc cwd scan will catch
    that external owner separately). The marker suppresses a violation only
    when its pid belongs to this job's own tree (or the worker itself); otherwise it is
    treated as no marker at all.
    """
    try:
        names = sorted(os.listdir(repo_path))
    except OSError:
        return None
    me = os.getpid()
    job_tree = _job_process_tree(me)
    for name in names:
        if not name.endswith(".hive_busy") and not name.endswith(".hive_busy.hard"):
            continue
        try:
            with open(os.path.join(repo_path, name), encoding="utf-8", errors="replace") as fh:
                lines = fh.read(4096).splitlines()[:8]
        except OSError:
            continue
        first = lines[0].strip() if lines else ""
        if not first.isdigit():
            continue
        pid = int(first)
        # Tree check (defect 2): suppress ONLY when the marker pid is alive AND
        # inside this job's process tree. A live pid from another session
        # proves nothing about this job, so external marker pids are ignored
        # here (the /proc cwd scan names that external owner separately).
        if pid not in job_tree and pid != me:
            continue
        start_time = next(
            (line.split("=", 1)[1] for line in lines[1:] if line.startswith("start_time=")),
            None,
        )
        if _busy_marker_pid_alive(pid, start_time):
            return pid
    return None


def classify_protection_moves(moved: list[dict]) -> tuple[list[dict], list[dict]]:
    """Split moved protected repos into ``(violations, warnings)``.

    For each moved repo we ask whether a live process OUTSIDE this job's
    process tree owns it -- via the /proc cwd scan
    (``_protected_repo_owner_pids``) or a live busy marker inside the repo
    (``_protected_repo_busy_pid``). With an owner, the entry becomes a
    ``protection_warning`` carrying ``owner_pids`` and the job is NOT failed.
    With no owner, the entry keeps today's violation behaviour.

    The scan fails safe: any error raised while attributing is treated as a
    violation -- it is never silently passed, and nothing is ever
    auto-reverted.
    """
    violations: list[dict] = []
    warnings: list[dict] = []
    for entry in moved:
        path = entry.get("path", "")
        # Fail-safe first: if the /proc owner scan itself raises, this is
        # immediately a violation -- never attempt to salvage it with a busy
        # marker, which could turn a failed scan into a silent warning.
        try:
            owners = _protected_repo_owner_pids(path)
        except Exception:  # noqa: BLE001 -- scan failure fails safe as a violation
            violations.append(entry)
            continue
        # The scan succeeded; a live in-tree busy marker may still suppress.
        try:
            busy_pid = _protected_repo_busy_pid(path)
        except Exception:  # noqa: BLE001 -- marker read failure: ignore, keep scan result
            busy_pid = None
        if busy_pid is not None and busy_pid not in owners:
            owners.append(busy_pid)
        if owners:
            warnings.append({**entry, "owner_pids": owners})
        else:
            violations.append(entry)
    return violations, warnings


def report_provider_cooldown(
    job_id: str,
    model: str,
    status: str,
    result: dict,
    *,
    now=None,
    provider: str = MINIMAX_COOLDOWN_PROVIDER,
    cause: str = CAUSE_RATE_LIMIT,
) -> dict:
    """Write the cooldown marker and return the result fields that explain it.

    The attempt is reported with its real status and counts against
    retry_count: the bus increments retry_count on every claimed->queued
    release too, so there is no way to hand it back for free. What the
    cooldown buys is that the retry runs on a non-MiniMax rung. The error
    string says so, and keeps the attempt's own failure reason after it.
    """
    muse = provider == MUSE_COOLDOWN_PROVIDER
    ttl = MUSE_COOLDOWN_SECS if muse else COOLDOWN_SECS
    label = "Muse" if muse else "MiniMax"
    marker = write_cooldown(
        model, reason=f"job {job_id}: provider rate-limit", provider=provider, ttl_secs=ttl, now=now, cause=cause
    )
    until = _iso_utc(marker["expires_at"])
    error = (
        f"provider_cooldown: {label} provider rate-limited this attempt "
        f"(model={model}); {label} rungs are held off for ~"
        f"{int(ttl // 60)} min (until {until}). This attempt counts "
        f"against retry_count; retries run on the DeepSeek substitute "
        f"off-peak and on the local coder during DeepSeek's peak window."
    )
    prior = str(result.get("error") or "").strip()
    if prior:
        error = _cap_text(f"{error} | {prior}")
    fields = {
        "via": "hive_worker",
        "error": error,
        "provider_cooldown": {**marker, "expires_at_iso": until},
        "failure_reason": "provider_rate_limited",
        "prior_status": status,
    }
    return fields


def run_job(job: dict) -> None:
    """Guarantees a terminal disposition (patch or release) for every claimed
    job, even on an exception type we didn't anticipate (codex review
    finding, 2026-09-14: PermissionError/OSError etc previously escaped this
    function entirely, killing the daemon with the job left claimed
    forever)."""
    global _current_job_id, _claim_renewal_blocked_id, _execution, _job_budget
    global _current_provenance, _current_run_models, _current_run_window
    job_id = job.get("id", "")
    _claim_renewal_blocked_id = None
    _claim_renewal_rejections.clear()  # the renewal-rejection count is per job
    _current_job_id = job_id
    _execution = (job_id, threading.Event())
    _execution_local.execution = _execution
    _job_budget = _execution_local.budget = JobBudget(job)
    _current_provenance = {}
    _current_run_models = None
    _current_run_window = None
    try:
        if ELASTIC_SLOTS_ENABLED:
            # A verify job holds a VERIFY slot, never a model slot; a LIGHT job (claimed under the light-slot cap, which
            # is its own admission control) holds neither; every other kind holds a model slot. Refused at capacity ->
            # release without retry (the bus requeues for a host with headroom) and back this host off, so the loop does
            # not re-claim the same job in a tight spin. The refusal sits INSIDE the try so the finally below clears the
            # per-job state (_current_job_id, execution, budget): returning before it left the heartbeat renewing a
            # queued job nobody was running.
            if _is_verify_kind(job.get("kind")):
                _slot_cls = "verify"
            elif job_weight(job)[0] == "light":
                _slot_cls = ""
            else:
                _slot_cls = "model"
            if _slot_cls and not acquire_slot(str(job_id), _slot_cls):
                release_without_retry(job_id, {}, "elastic_slots_full")
                _placement_backoff.fail(AGENT_HOST)
                return
        try:
            _check_claim()
            _run_job_inner(job)
            if job_id not in _terminal_posted:
                _check_claim()
        except Exception:
            if job_id not in _terminal_posted:
                _check_claim()
            raise
    except ClaimLost as exc:
        if job_id in _terminal_posted:
            return
        # Preserve edits under the existing cancelled-job rules; reap only
        # processes owned by this worker in this validated workspace.
        _execution_local.execution = None
        workdir = job_workspace(job_id)
        if workdir is not None:
            try:
                reap_workspace_processes(workdir)
            except Exception as exc:
                print(f"[hive-worker:{WORKER_KIND}] job {job_id}: cancelled workspace reap failed: {exc!r}", flush=True)
        if isinstance(exc, JobDeadline):
            reason = str(exc)
            if reason == "host_maintenance_deadline":
                release_job(job_id, reason)
            else:
                patch_job(job_id, "failed", {
                    "via": "hive_worker",
                    "failure_reason": reason,
                    "workspace_preserved": True,
                })
        else:
            reason = "claim lost"
        print(f"[hive-worker:{WORKER_KIND}] job {job_id}: {reason}; workspace preserved", flush=True)
    except Exception as e:
        print(
            f"[hive-worker:{WORKER_KIND}] job {job_id}: unhandled exception: {e!r}",
            flush=True,
        )
        if job_id and job_id not in _terminal_posted:
            patch_job(
                job_id,
                "failed",
                {
                    "via": "hive_worker",
                    "failure_reason": "unhandled_exception",
                    "error": _cap_text(f"unhandled: {e!r}"),
                },
            )
    finally:
        if ELASTIC_SLOTS_ENABLED:
            release_slot()
        _release_alibaba_launch()
        _execution_local.execution = None
        _execution_local.budget = None
        _job_budget = None
        _execution = None
        _current_job_id = None
        _current_provenance = {}
        _current_run_models = None
        _current_run_window = None
        _set_current_model(None)


def _rescue_workspace(job_id: str, workdir: str, repo_url: str) -> dict | None:
    """Move an existing job checkout aside without losing anything.

    Returns a description of what was preserved, or None if the move itself
    failed (the caller then keeps the old fail-and-preserve behaviour).
    Unpushed commits on the checked-out branch are also pushed to
    rescue/hive-<job_id>-<ts> on the job's REPO_MAP URL (never the checkout's
    own `origin`, which an earlier job could have rewritten), best effort, so a
    re-imaged host (HYDRA, 2026-10-03) cannot take them with it. Uncommitted
    edits stay in the moved directory; nothing is staged, stashed or deleted.
    """
    ts = time.strftime("%Y%m%dT%H%M%S")
    rescue_root = os.path.join(WORKSPACE_ROOT, ".rescued")
    dest = os.path.join(rescue_root, f"{job_id}-{ts}")
    info: dict = {"moved_to": dest}
    try:
        unpushed = _job_subprocess_run(
            ["git", "-C", workdir, "log", "--oneline", "HEAD", "--not", "--remotes"],
            capture_output=True,
            text=True,
            timeout=60,
        )
        if unpushed.returncode == 0 and unpushed.stdout.strip():
            branch = f"rescue/hive-{job_id}-{ts}"
            # HARD GUARD (2026-10-25): the rescue branch is just as much a push
            # as a delivery, so it gets the same ARGONAS-only check. Call it
            # once and reuse the reason: a second call would double-count any
            # logging/state the guard grows, and could disagree if it is ever
            # made stateful.
            refusal_reason = guard_push_target(repo_url, where="rescue")
            if refusal_reason:
                pushed = None
                info["push_refused"] = refusal_reason
            else:
                pushed = _job_subprocess_run(
                    [
                        "git",
                        "-C",
                        workdir,
                        "push",
                        "--quiet",
                        repo_url,
                        f"HEAD:refs/heads/{branch}",
                    ],
                    capture_output=True,
                    text=True,
                    timeout=300,
                )
            info["unpushed_commits"] = len(unpushed.stdout.strip().splitlines())
            info["rescue_branch"] = branch if pushed is not None and pushed.returncode == 0 else None
        dirty = _job_subprocess_run(
            ["git", "-C", workdir, "status", "--porcelain"],
            capture_output=True,
            text=True,
            timeout=60,
        )
        info["uncommitted_entries"] = len(dirty.stdout.splitlines()) if dirty.returncode == 0 else None
    except (OSError, subprocess.SubprocessError) as exc:
        info["inspect_error"] = str(exc)[:200]
    try:
        os.makedirs(rescue_root, exist_ok=True)
        os.rename(workdir, dest)
    except OSError as exc:
        print(
            f"[hive-worker:{WORKER_KIND}] job {job_id}: rescue move failed: {exc}",
            flush=True,
        )
        return None
    print(
        f"[hive-worker:{WORKER_KIND}] job {job_id}: rescued prior workspace {info}",
        flush=True,
    )
    return info


def _probe_remote_branch(repo_url: str, branch: str, *, env: dict | None = None) -> str:
    """Three-state probe of `<branch>` on `<repo_url>` via `git ls-remote`.

    Returns one of:
      "present"         -- the ref `refs/heads/<branch>` exists on origin.
      "absent"          -- exit 0 with no matching line in stdout.
                           This is the ONLY state that the worker treats as
                           "branch is genuinely missing on origin".
      "transport_error" -- exit code !=0, or the subprocess could not
                           start, or the call timed out. Per `git
                           ls-remote`'s contract, a non-zero exit always
                           indicates a transport/auth/host-key failure
                           (auth failure → exit 2, known_hosts mismatch →
                           exit 128, network unreachable → exit 128, etc);
                           conflating it with "absent" hides the real
                           reason and turns a retryable transport hiccup
                           into a permanent-looking branch_not_found
                           terminal failure (operator 2026-10-21,
                           deepseek-flash review follow-up). The worker
                           MUST surface a transport error as clone_failed
                           (not branch_not_found) so the bus row keeps a
                           retryable signal.

    Used by the 2-branch clone decision (operator 2026-10-21, hive-bus
    incident 01a15453-* / 01a15bd0-a126 / 01a1550a-2fd5): briefs say
    "clone base X, create NEW branch Y", but the worker has to know
    whether Y already exists on origin (in which case the old `--branch Y`
    clone is the right move) or whether to fall back to `--branch X` +
    local `git checkout -B Y`.

    `git ls-remote --heads origin refs/heads/<branch>` is the safest
    probe: its exit status is 0 even when the ref is absent (it just
    prints nothing), so we parse stdout and treat any non-empty,
    ref-matching line as existence."""

    probe_env = os.environ.copy() if env is None else dict(env)
    # Reuse the fleet git transport (GIT_SSH_COMMAND from fleet_git_env) so
    # the probe and the real clone authenticate the same way; a "branch
    # missing on origin" verdict never comes back false-positive due to
    # a per-call key mismatch. See the transport comment in
    # _run_job_inner above.
    git_ssh_cmd = probe_env.get("GIT_SSH_COMMAND")
    if not git_ssh_cmd:
        git_ssh_cmd = os.environ.get("GIT_SSH_COMMAND")
    if git_ssh_cmd:
        probe_env["GIT_SSH_COMMAND"] = git_ssh_cmd
    try:
        proc = _job_subprocess_run(
            ["git", "ls-remote", "--heads", repo_url, f"refs/heads/{branch}"],
            capture_output=True,
            text=True,
            env=probe_env,
            timeout=60,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return "transport_error"
    if proc.returncode != 0:
        # exit != 0 means ssh failed before reaching the remote, or the
        # remote rejected the connection (auth, host key, dns, timeout).
        # Falling back to "treat as missing" would silently downgrade a
        # short-lived transport hiccup into a permanent branch_not_found
        # the bus can't retry. Return the dedicated state so the caller
        # can map it to clone_failed with the real error in `error`.
        return "transport_error"
    if not proc.stdout:
        return "absent"
    return (
        "present"
        if any(line.rstrip().endswith(f"refs/heads/{branch}") for line in proc.stdout.splitlines())
        else "absent"
    )


# Backwards-compatible alias: existing callers / older test snapshots
# expected a bool. The probe is intentionally wider now (transport errors
# are no longer collapsed into False), so this shim is for any external
# caller that wants the old "true iff the ref definitely exists" semantic
# without caring about transport. New code should call
# `_probe_remote_branch` directly so it can distinguish absent from
# transport_error; only the head/base branch decision needs that
# distinction.
def _remote_branch_exists(repo_url: str, branch: str, *, env: dict | None = None) -> bool:
    return _probe_remote_branch(repo_url, branch, env=env) == "present"


def _capture_probe_stderr(repo_url: str, branch: str, *, timeout: int = 30) -> str:
    """Re-run the same ls-remote probe once more and return its stderr.

    Used by the 2-branch clone decision to surface the real transport
    error (ssh auth, known_hosts mismatch, dns, network unreachable) on
    the bus row instead of an opaque `transport_error: see worker log`.
    Deliberately a duplicate of `_probe_remote_branch`: a successful
    transport failure is itself rare and this only runs once per job
    when `_probe_remote_branch` returns `transport_error`."""

    try:
        proc = _job_subprocess_run(
            ["git", "ls-remote", "--heads", repo_url, f"refs/heads/{branch}"],
            capture_output=True,
            text=True,
            env=os.environ.copy(),
            timeout=timeout,
            check=False,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return f"{type(exc).__name__}: {exc}"
    err = (proc.stderr or "").strip()
    if err:
        return _stderr_tail(err.splitlines())
    return proc.stdout.strip() or f"git ls-remote exit {proc.returncode}"


def _clone_env(repo_url: str, base_env: dict | None = None) -> dict:
    """Clone/fetch env: the job's env without inherited fetch refspecs.

    A host whose git config carries an extra ``remote.origin.fetch`` refspec
    (global config, ``GIT_CONFIG_*`` env) makes every plain ``git clone``
    fail with ``multiple updates for ref 'refs/remotes/origin/...' not
    allowed`` when two sources update one remote-tracking ref -- e.g. a
    ``refs/hive-held/* -> refs/remotes/origin/review/hv/*`` mirror colliding
    with the default ``refs/heads/*`` wildcard on a ``review/hv/<name>-<job>``
    branch, which the worker then reports as ``clone_failed`` (2026-11-18).
    System/global config files stay readable (they carry safe.directory and
    the fleet's insteadOf rules); only the env-injected refspecs, which a
    launcher can add per-command, are scrubbed. That cannot change what the
    job clones -- fetch refspecs only name remote-tracking refs, never file
    content -- it only removes the duplicate destination.
    Rebuilds the indexed ``GIT_CONFIG_*`` block from scratch: every indexed
    key/value pair present in the environment is collected (not just
    ``range(count)``, so gaps or a stale count cannot shift or collide
    entries), the ``remote.origin.fetch`` entries are dropped, and the
    survivors are written back contiguously from index 0 with an updated
    ``GIT_CONFIG_COUNT`` (removed entirely when nothing survives).
    """
    env = dict(base_env if base_env is not None else os.environ)
    indexed: dict[int, tuple[str, str]] = {}
    for var, val in list(env.items()):
        match = re.fullmatch(r"GIT_CONFIG_(KEY|VALUE)_(\d+)", str(var))
        if match:
            slot = indexed.setdefault(int(match.group(2)), ["", ""])
            slot[0 if match.group(1) == "KEY" else 1] = str(val or "")
    count_raw = str(env.get("GIT_CONFIG_COUNT", "") or "")
    try:
        count = int(count_raw)
    except ValueError:
        count = 0
    for index in range(max(count, 0)):
        slot = indexed.setdefault(index, ["", ""])
        if f"GIT_CONFIG_KEY_{index}" in env:
            slot[0] = str(env.get(f"GIT_CONFIG_KEY_{index}", "") or "")
        if f"GIT_CONFIG_VALUE_{index}" in env:
            slot[1] = str(env.get(f"GIT_CONFIG_VALUE_{index}", "") or "")
    kept = [
        (key, indexed[index][1])
        for index in sorted(indexed)
        for key in [indexed[index][0]]
        if key.strip() and key.strip().lower() != "remote.origin.fetch"
    ]
    for var in [v for v in list(env) if re.fullmatch(r"GIT_CONFIG_(KEY|VALUE)_\d+", str(v))]:
        env.pop(var, None)
    env.pop("GIT_CONFIG_COUNT", None)
    for index, (key, value) in enumerate(kept):
        env[f"GIT_CONFIG_KEY_{index}"] = key
        env[f"GIT_CONFIG_VALUE_{index}"] = value
    if kept:
        env["GIT_CONFIG_COUNT"] = str(len(kept))
    return env


def _reference_cache_dir(repo_url: str) -> str:
    """Return a credential-free, per-remote cache path, or an empty string."""
    base = os.environ.get("HIVE_WORKER_REFERENCE_DIR", "").strip()
    if not base:
        return ""
    url = str(repo_url or "")
    try:
        # In scp syntax the colon separating host and path can follow a
        # password colon. Strip userinfo before splitting the host and path.
        if "://" not in url and ":" in url.split("/", 1)[0]:
            clean = url.rsplit("@", 1)[-1] if "@" in url.split("/", 1)[0] else url
            host, path = clean.split(":", 1)
            normalized = host.lower() + ":" + path
        else:
            parsed = urllib.parse.urlsplit(url)
            netloc = parsed.netloc.rsplit("@", 1)[-1]
            normalized = parsed.scheme.lower() + "://" + netloc.lower() + parsed.path
    except (ValueError, TypeError):
        return ""
    leaf = hashlib.sha256(normalized.encode("utf-8", "replace")).hexdigest() + ".git"
    real_base = os.path.realpath(base)
    candidate = os.path.join(real_base, leaf)
    try:
        if os.path.commonpath([real_base, candidate]) != real_base:
            return ""
    except ValueError:
        # Different drives or root vs subpath: reject.
        return ""
    return candidate


def _reference_is_usable(reference_dir: str) -> bool:
    """True only when ``reference_dir`` itself is a git directory.

    ``git rev-parse --git-dir`` succeeds inside ANY subdirectory of any
    parent repository (it reports the parent's git dir), so the directory is
    accepted only when it resolves to the repo root itself:

    * worktree root: ``reference_dir/.git`` exists as a directory, and
      ``--git-dir`` / ``--git-common-dir`` both resolve back to it;
    * bare repo: the path's children are the bare-repo layout
      (``objects``, ``refs`` and ``HEAD``).

    Both results are compared via ``os.path.realpath`` so symlinks do not
    cause false negatives. Any missing, corrupt or foreign directory returns
    False so the caller falls back to a normal clone.
    """
    if not reference_dir:
        return False
    try:
        base = os.path.realpath(reference_dir)
        git_dir = _job_subprocess_run(
            ["git", "-c", f"safe.directory={base}", "rev-parse", "--git-dir"],
            check=True,
            timeout=30,
            # Only PATH is needed to locate git; avoid passing the full
            # environment (which may contain secrets) to the subprocess.
            env={"PATH": os.environ.get("PATH", "/usr/bin:/bin")},
            cwd=reference_dir,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
        ).stdout.decode("utf-8", "replace").strip()
        if git_dir == ".git" or git_dir.endswith(os.sep + ".git"):
            # Worktree root: require a real .git directory (not a gitfile)
            # whose common dir resolves back to <base>/.git.
            dotgit = os.path.join(base, ".git")
            if not os.path.isdir(dotgit):
                return False
            common_dir = _job_subprocess_run(
                ["git", "-c", f"safe.directory={base}", "rev-parse", "--git-common-dir"],
                check=True,
                timeout=30,
                env={"PATH": os.environ.get("PATH", "/usr/bin:/bin")},
                cwd=reference_dir,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
            ).stdout.decode("utf-8", "replace").strip()
            return os.path.realpath(
                os.path.join(base, common_dir)
            ) == os.path.realpath(dotgit)
        if git_dir == "." or git_dir == "":
            # Bare repo: this path IS the git directory.  The layout must be
            # the bare-repo layout (a real directory with .git inside would
            # have been handled above; a subdirectory of some other repo has
            # no objects/refs/HEAD of its own).
            return (
                os.path.isdir(os.path.join(base, "objects"))
                and os.path.isdir(os.path.join(base, "refs"))
                and os.path.exists(os.path.join(base, "HEAD"))
            )
        return False
    except Exception:
        return False


def _reference_cache_path(repo_url: str) -> str:
    """Usable reference cache path for ``repo_url`` -- or ``""`` when none.

    Combines the env lookup (:func:`_reference_cache_dir`) with the
    corruption check (:func:`_reference_is_usable`). The cache is read-only
    for jobs by design: it is never created, updated or modified here, and
    ``git clone --reference-if-able`` never writes to the reference either.
    """
    path = _reference_cache_dir(repo_url)
    if path and not _reference_is_usable(path):
        print(f"[hive-worker:{WORKER_KIND}] reference cache rejected: unavailable or invalid", flush=True)
        return ""
    return path


def _remove_broken_alternates(workdir: str) -> None:
    """Remove a broken ``objects/info/alternates`` left by a failed reference
    clone or fetch, so the fallback ``git init`` does not inherit a corrupt
    reference. Safe to call when the file or directory does not exist."""
    try:
        bad_alt = os.path.join(workdir, ".git", "objects", "info", "alternates")
        if os.path.isfile(bad_alt):
            os.unlink(bad_alt)
    except OSError:
        pass


def _clone_refspecs(branches: Sequence[str]) -> list[str]:
    """Explicit branch-fetch refspecs for ``branches``: one destination each.

    Strictly branches: every entry maps ``refs/heads/<name>`` to
    ``refs/remotes/origin/<name>`` (the caller only ever passes head/base
    branch names, never tags or arbitrary refs). A branch named twice is
    requested once: asking for the same
    remote-tracking ref from two refspecs fails the fetch with ``multiple
    updates for ref ... not allowed`` (2026-11-18: a head under ``review/``
    matched twice). Seen destinations are dropped, so the clone asks for the
    same refs and no duplicates.

    A name containing ``:`` is dropped as well: git parses the refspec
    source/destination pair at the first colon, so ``refs/heads/main:x`` would
    be read as source ``refs/heads/main`` with destination
    ``refs/remotes/origin/main:x`` -- an arbitrary-ref fetch the worker never
    intends to perform. Pure: no subprocess, no network.
    """
    wanted: list[str] = []
    seen: set[str] = set()
    for branch in branches:
        name = str(branch or "").strip().strip("/")
        if not name or name.startswith("-") or ":" in name:
            continue
        dst = f"refs/remotes/origin/{name}"
        if dst in seen:
            continue
        seen.add(dst)
        wanted.append(f"+refs/heads/{name}:refs/remotes/origin/{name}")
    return wanted


def _job_clone_branches(clone_with_branch: str, head_branch: str, base_branch: str, head_branch_present: bool) -> list[str]:
    """Select only upstream branches that exist for this job's clone."""
    branches = [clone_with_branch]
    other = base_branch if clone_with_branch == head_branch else (head_branch if head_branch_present else "")
    if other and other != clone_with_branch:
        branches.append(other)
    return branches


def _run_clone(repo_url: str, workdir: str, branches: Sequence[str], env: dict, reference_dir: str | None = None) -> None:
    """Clone ``repo_url`` into ``workdir`` with de-duplicated refspecs.

    A branch named twice is fetched once, and inherited ``remote.origin.fetch``
    refspecs (``GIT_CONFIG_*`` env) are scrubbed, so neither a duplicate nor
    an overlapping wildcard plus explicit refspec can fail the clone with
    ``multiple updates for ref ... not allowed``. Strategy: plain ``git
    clone`` first (env scrubbed); when the clone itself hits a duplicate
    destination -- a host global ``remote.origin.fetch`` entry appends to the
    defaults and cannot be overridden from the command line -- fall back to
    ``git init`` + ``remote add`` + one explicit ``git fetch`` per ref, which
    names each destination once and never consults the configured wildcard.
    The fallback then pins the workspace's configured fetch refspecs to the
    same de-duplicated set, so the next plain ``git fetch`` cannot collide
    either. Raises the last ``CalledProcessError``/``OSError`` when both
    attempts fail, so the caller reports it as ``clone_failed`` exactly as
    before.

    ``reference_dir`` (from ``HIVE_WORKER_REFERENCE_DIR`` when set) points
    at a per-host read-only clone cache. When non-empty and healthy the
    clone runs with ``--reference-if-able`` (without ``--dissociate``) so
    the shared objects stay in the host cache and only the head/base refs
    are fetched into the workspace -- keeping the job workspace ``.git``
    small. The cache is never written; it is used read-only. When it is
    missing or corrupt the clone proceeds as usual (the ``if-able`` flag
    already makes git ignore an unusable reference, and the fallback below
    removes a broken ``objects/info/alternates`` file created by a partial
    reference clone).
    """
    wanted = _clone_refspecs(branches)
    if not wanted:
        raise ValueError("no branches to clone")
    env = _clone_env(repo_url, env)
    # Resolve the cache path once. When unset (env not set), use the env
    # lookup. When explicitly passed (tests / future callers), validate it
    # before using. In either case, a missing or corrupt cache resolves to
    # "" so the clone proceeds normally.
    if reference_dir is None:
        reference_dir = _reference_cache_path(repo_url)
    if reference_dir:
        reference_dir = os.path.realpath(os.path.abspath(reference_dir))
        if not _reference_is_usable(reference_dir):
            print(f"[hive-worker:{WORKER_KIND}] reference cache rejected: unavailable or invalid", flush=True)
            reference_dir = ""
    if reference_dir:
        print(
            f"[hive-worker:{WORKER_KIND}] reference clone cache: {reference_dir}",
            flush=True,
        )
    # First *valid* branch name: _clone_refspecs drops empties and leading-dash
    # names, so branches[0] itself may be unusable (or a flag injection).
    first = ""
    for branch in branches:
        name = str(branch or "").strip().strip("/")
        if not name or name.startswith("-"):
            continue
        first = name
        break
    if not first:
        raise ValueError("no branches to clone")
    try:
        clone_cmd = ["git", "clone", "--quiet", "--no-checkout"]
        if reference_dir:
            # Read-only use of the host cache: git adds the reference to
            # objects/info/alternates and fetches only what is missing
            # locally. No --dissociate: the workspace keeps referencing the
            # shared cache instead of copying it into the job workspace.
            clone_cmd.extend(["--reference-if-able", reference_dir])
        clone_cmd.extend([repo_url, workdir])
        _job_subprocess_run(
            clone_cmd,
            check=True,
            timeout=300,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
    except Exception:
        try:
            # A broken reference (bad alternates written by a failed or
            # partial reference clone) must not poison the fallback init.
            _remove_broken_alternates(workdir)
            if os.path.exists(workdir):
                safe_rmtree(workdir, WORKSPACE_ROOT)
            os.makedirs(workdir, exist_ok=True)
            # Plain `git init` with no `-b`: the initial branch name must not
            # depend on the job's requested branch (it is often a feature
            # branch, not the remote default). The checkout below lands HEAD
            # on `first` explicitly after the fetches.
            _job_subprocess_run(
                ["git", "init", "--quiet"],
                check=True,
                timeout=60,
                env=env,
                cwd=workdir,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
            )
            _job_subprocess_run(
                ["git", "remote", "add", "origin", repo_url],
                check=True,
                timeout=60,
                env=env,
                cwd=workdir,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
            )
            for spec in wanted:
                fetch_cmd = ["git", "fetch", "--quiet", "--no-tags"]
                fetch_cmd.extend(["origin", spec])
                _job_subprocess_run(
                    fetch_cmd,
                    check=True,
                    timeout=300,
                    env=env,
                    cwd=workdir,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                )
        except Exception:
            # Clean up any broken alternates left by a failed reference fetch
            # before tearing down the workspace, so retries start fresh.
            _remove_broken_alternates(workdir)
            if os.path.exists(workdir):
                safe_rmtree(workdir, WORKSPACE_ROOT)
            raise
        else:
            # A configured fetch-all refspec would re-introduce the duplicate
            # on the next plain `git fetch`; keep only the de-duplicated set.
            _job_subprocess_run(
                ["git", "config", "--unset-all", "remote.origin.fetch"],
                timeout=30,
                env=env,
                cwd=workdir,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                check=False,
            )
            for spec in wanted:
                _job_subprocess_run(
                    ["git", "config", "--add", "remote.origin.fetch", spec],
                    check=True,
                    timeout=30,
                    env=env,
                    cwd=workdir,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                )
    # In both clone paths land HEAD on the local branch, not a detached one:
    # the fallback `git init` (without -b) creates no local branch, and since
    # git 2.30 `checkout.defaultRemote` defaults to `origin`, so
    # `git checkout <first>` would otherwise resolve to
    # `refs/remotes/origin/<first>` and leave HEAD detached. The caller
    # expects `HEAD` to sit on the local `<first>` branch (symbolic-ref,
    # branch.<name>.remote/merge, push target), so the remote ref is pinned
    # explicitly; with `-b` this holds on git < 2.30 too.
    _job_subprocess_run(
        ["git", "checkout", "--quiet", "-B", first, f"origin/{first}"],
        check=True,
        timeout=60,
        env=env,
        cwd=workdir,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )


# ---- read-only verification jobs (kind ``verify:*``) -----------------------------
# The control-plane verifier submits ``verify:build:zeroclaw`` jobs: run the repo suite on the
# base and on the delivered head and report counts.  Before 2026-11-06 the worker had no path
# for them: they went through the zoder authoring loop and failed "no commits on top of base"
# (exit 60), so no delivery was ever verified.  This path measures and reports; it never
# commits, never pushes and never starts the author loop.
VERIFY_KIND_PREFIX = "verify:"
_VERIFY_SUITE_TIMEOUT = int(os.environ.get("HIVE_WORKER_VERIFY_TIMEOUT", "1800"))
_VERIFY_PIN_MARKER = "VERIFY_COMMITS_V1"
_VERIFY_PIN_COMMIT = r"(?:[0-9a-f]{40}|[0-9a-f]{64})"
_VERIFY_PIN_PAIR = re.compile(rf"{_VERIFY_PIN_MARKER} ({_VERIFY_PIN_COMMIT}) ({_VERIFY_PIN_COMMIT})")


def _verify_commit_pins(description: str) -> tuple[str, str] | None:
    lines = [line for line in description.splitlines() if line.strip().startswith("VERIFY_COMMITS_")]
    if not lines:
        return None
    match = _VERIFY_PIN_PAIR.fullmatch(lines[0]) if len(lines) == 1 else None
    if not match or len(match[1]) != len(match[2]):
        raise ValueError("invalid_verify_pin")
    return match[1], match[2]


_VERIFY_SHA_RE = re.compile(r"verification of ([0-9a-f]{7,40})", re.I)
_PYTEST_COUNT_RE = re.compile(r"(\d+) (passed|failed|error|errors|skipped|xfailed|xpassed)")
# Count elements may be multi-word ("322 subtests passed", "3 warnings"); the count word itself is
# extracted separately by _PYTEST_COUNT_RE, which only pairs a number with its immediate successor
# ("322 subtests passed" is therefore not counted as 322 passed). The "in <duration>s" tail is required
# so prose lines are not over-matched.
_PYTEST_FINAL_RE = re.compile(r"^\s*=*\s*(?:(?:\d+(?: \w+)+|no tests ran)(?:, \d+(?: \w+)+)*) in [\d.]+s\b.*$")
_CARGO_RESULT_RE = re.compile(r"test result: \w+\. (\d+) passed; (\d+) failed")
# NO -q of our own. A repo whose pytest addopts already say -q (graeae-hive
# does) would run at -qq and print NO counts line, so the verifier answered
# "could not measure" on a suite that ran fine (live 2026-11-07, verify child
# 01a1b106-fd24). The reference verifier says the same in run_python_suite, and
# the deployed worker on the rollout line does not pass -q either.
_PYTEST_ROOT = ["python3", "-m", "pytest", "-p", "no:cacheprovider"]
# repo -> list of (suite name, argv, glob-for-root-tests?)
_VERIFY_SUITES: dict[str, list[tuple[str, list[str]]]] = {
    "graeae-hive": [("tests", _PYTEST_ROOT + ["tests"]), ("root", _PYTEST_ROOT + ["@root_tests"])],
    "fleet-ops": [
        ("zeroclaw", _PYTEST_ROOT + ["gitops/zeroclaw/tests"]),
        # B5 proof (2026-11-21, docs/verification/xdist-proof.md): the zeroclaw
        # suite is deterministic in parallel -- 133/133 passed in all 3 serial
        # and all 3 parallel (-n 4 --dist loadfile) runs on a clean main
        # checkout, with identical (empty) failing-test sets. This explicit
        # entry runs the same tree with xdist enabled by measurement, not
        # opinion. Every other repo in this table is left serial: mnemos
        # collects 0 tests on main (empty tree, unproven) and graeae-hive
        # aborts or fails differently under xdist (see the proof doc).
        ("zeroclaw_parallel", _PYTEST_ROOT + ["gitops/zeroclaw/tests", "-n", "4", "--dist", "loadfile"]),
    ],
    "mnemos": [("tests", _PYTEST_ROOT + ["tests"])],
    "zoder": [("cargo", ["cargo", "test", "--quiet"])],
    "tokenomics": [("tests", _PYTEST_ROOT + ["tests"])],
    "mnemos-bridge-core": [("tests", _PYTEST_ROOT + ["tests"])],
    "mnemos-bridge-claude-connector": [("tests", _PYTEST_ROOT + ["tests"])],
    "mnemos-bridge-openai": [("tests", _PYTEST_ROOT + ["tests"])],
    "mcp-stdio-rs": [("cargo", ["cargo", "test", "--quiet"])],
    "mnemosctl": [("cargo", ["cargo", "test", "--quiet"])],
    # Live 2026-11-07 (01a1b0b3-b592): every verify job for this repo answered
    # "no suite known" and the row could never be verified. The reference table
    # (hive/workers/hive_verifier.SUITES) added it on 2026-11-03 for the same
    # reason (01a19873); this table is the copy the hosts actually run, so the
    # two must name the same suite.
    "ncz-screensavers": [("tests", _PYTEST_ROOT + ["tests"])],
    # The reference's shell suite (build/test-*.sh, one pass/fail per script):
    # without an entry here a verify job for this repo could only answer
    # "no suite known", the same class as the two fixed above.
    "cix-installer": [("shell", ["bash", "@shell_scripts"])],
    # 2026-11-15: zeroclaw was missing here and in the reference table (hive_verifier.SUITES): nothing could verify
    # its rows and merge_train waited for ever. Same suite as the reference ("rust-check"): the exact-head
    # `cargo check --all-targets` and `cargo fmt --all -- --check`, one pass/fail per step.
    "zeroclaw": [("check", ["cargo", "@cargo_check"])],
}
_VERIFY_SUITES["graeaehive"] = _VERIFY_SUITES["graeae-hive"]

#: ``HIVE_WORKER_VERIFY_PYTHON_<REPO>`` (2026-11-14): the interpreter a repo's python suite runs under, in place of the
#: host's bare system ``python3``.  The system python has whatever packages and version the host happens to have (mnemos:
#: the same tree failed 12 to 222 tests depending on the host), so a host that provisions a venv for the repo's CI
#: extras names it here.  Absolute paths only; unset or blank changes nothing.
#:
#: The variable name is ``HIVE_WORKER_VERIFY_PYTHON_`` + the repo name upper-cased with every character that
#: is not a letter or digit replaced by ``_``: ``mnemos`` -> ``..._MNEMOS``, ``graeae-hive`` ->
#: ``..._GRAEAE_HIVE``.  The ``graeaehive`` table alias is a repo of its own (``..._GRAEAEHIVE``) and does NOT inherit
#: ``graeae-hive``'s interpreter.  Two repos of the suite table whose names map to one variable (``a.b`` and ``a-b``)
#: are ambiguous: neither takes the override (the system ``python3`` runs) and the table must not contain such a pair
#: (:func:`_verify_python_env_collisions`, pinned by a test).
VERIFY_PYTHON_ENV_PREFIX = "HIVE_WORKER_VERIFY_PYTHON_"


def _verify_python_env_name(repo: str) -> str:
    return VERIFY_PYTHON_ENV_PREFIX + re.sub(r"[^A-Za-z0-9]", "_", repo or "").upper()


def _verify_python_env_collisions(table: dict | None = None) -> dict[str, list[str]]:
    """``{variable name: sorted repos}`` for every variable two or more repos of ``table`` map to."""
    source = _VERIFY_SUITES if table is None else table
    names: dict[str, list[str]] = {}
    for repo in source:
        names.setdefault(_verify_python_env_name(repo), []).append(repo)
    return {name: sorted(repos) for name, repos in names.items() if len(repos) > 1}


#: Where a host records the interpreter for a repo (2026-11-24): one file per variable name (for example
#: ``HIVE_WORKER_VERIFY_PYTHON_GRAEAE_HIVE``) holding an absolute path. It is read on every use, so provisioning a venv
#: takes effect on the next verify job WITHOUT restarting a worker (a re-exec keeps the old environment and a restart
#: kills running jobs). The environment variable still wins; a file that names a missing or non-executable path is ignored.
def _verify_python_dir() -> str:
    return os.environ.get("HIVE_WORKER_VERIFY_PYTHON_DIR") or os.path.join(
        os.path.expanduser("~"), ".config", "hive-worker", "verify-python"
    )


def _verify_python(repo: str, table: dict | None = None) -> str | None:
    name = _verify_python_env_name(repo)
    if name in _verify_python_env_collisions(table):
        return None
    value = os.environ.get(name, "").strip()
    if value:
        return value if value.startswith("/") else None
    try:
        with open(os.path.join(_verify_python_dir(), name), encoding="utf-8") as handle:
            value = handle.readline(4096).strip()
        # An unreadable, non-UTF-8 or NUL-carrying file is "no interpreter", never an error in the verify path.
        return value if value.startswith("/") and os.access(value, os.X_OK) else None
    except (OSError, ValueError):
        return None


def _verify_suites(repo: str, table: dict | None = None) -> list:
    """The suites this host runs for ``repo``: the table's, with ``python3`` swapped for the repo's named interpreter."""
    source = _VERIFY_SUITES if table is None else table
    suites = source.get(repo)
    python = _verify_python(repo, source)
    if not suites or not python:
        return suites
    return [
        (name, [python if (i == 0 and arg == "python3") else arg for i, arg in enumerate(argv)])
        for name, argv in suites
    ]


def _verify_count_from(output: str, rc: int) -> dict | None:
    """pass/fail counts from a suite's output, or None when nothing was measured.

    A suite that ran no tests at all (import error, collection error, timeout,
    or a summary line with no measured tests) returns None: that is "could not
    measure", never a pass. A run that DID run tests but also hit collection or
    import errors returns its counts with ``collection_errors`` set: those
    errors are failures, but the tree was only partly tested, so the caller
    marks the result partial instead of complete.
    """
    cargo = _CARGO_RESULT_RE.findall(output)
    if cargo:
        return {"passed": sum(int(a) for a, _b in cargo), "failed": sum(int(b) for _a, b in cargo)}
    lower = output.lower()
    interrupted = "Interrupted:" in output or "error during collection" in lower
    # Find the last pytest final-summary line (counts + ' in <t>s')
    lines = output.strip().splitlines()
    final_line = None
    for line in reversed(lines):
        if _PYTEST_FINAL_RE.match(line):
            final_line = line
            break
    if not final_line:
        # No final summary line -> unmeasured
        return None if rc != 0 else None
    counts: dict[str, int] = {}
    for number, word in _PYTEST_COUNT_RE.findall(final_line):
        key = "failed" if word in ("failed", "error", "errors") else ("passed" if word == "passed" else None)
        if key:
            counts[key] = counts.get(key, 0) + int(number)
    if not counts and "no tests ran" in final_line:
        return {"passed": 0, "failed": 0}
    if not counts and rc == 0:
        return None
    if not counts:
        # The summary line named no measured tests at all (a bare "1 error"
        # from an interrupted session).
        return None
    if interrupted and counts.get("passed", 0) == 0:
        # Nothing ran: a collection or import error alone ("1 error", "2 errors"
        # with no tests executed) is a measurement failure, not a result about
        # the tree. On a host that lacks a dependency base and head print the
        # SAME error, so counting it as "1 failed" made both sides equal and
        # the verify passed having tested nothing. Report it unmeasured.
        return None
    result = {"passed": counts.get("passed", 0), "failed": counts.get("failed", 0)}
    if interrupted:
        # Some tests ran and others failed to collect: the collection errors
        # are measured failures, but the tree was not fully tested, so the
        # caller marks the result partial rather than complete.
        result["collection_errors"] = True
    return result


def _verify_env() -> dict:
    """The worker's environment with the user's toolchain directories on PATH.

    The worker runs as a service whose PATH lacks ``~/.cargo/bin``; every host
    has cargo there (live 2026-11-06: zoder's ``cargo test`` was "not found" on
    all of them, six ``suite_unmeasurable`` an hour until the rollout worker put
    these on PATH). Deployed behaviour, mirrored here so the reference copy and
    the hosts agree.
    """
    env = os.environ.copy()
    extra = [os.path.expanduser(d) for d in ("~/.cargo/bin", "~/.local/bin")]
    env["PATH"] = os.pathsep.join([*[d for d in extra if os.path.isdir(d)], env.get("PATH", "")])
    return env


#: Base-suite cache (2026-11-07). The base of a verification is the target
#: branch tip: two verifications of one head against an unchanged base measure
#: the SAME tree twice. Live: 380 of 453 done verify children were duplicates,
#: many against an unchanged base, and every one re-ran the base suite. The
#: reference verifier already caches this per (repo, base sha); this is the same
#: key on the host, and a miss is always taken when anything is uncertain.
BASE_CACHE_VERSION = 1


#: The suite DEFINITION is part of the cache key (2026-11-07). The counts stored
#: for a sha are the counts of the suites that ran: a worker whose _VERIFY_SUITES
#: gained a suite measures a DIFFERENT tree for the same (repo, sha). The merge
#: gate compares counts, so a stale entry from another definition can read as
#: "not worse" while it is comparing two measurements. A definition change is a
#: miss by construction: the fingerprint is in the file name, so old entries can
#: never match. Over-invalidating (a suite added for one repo clears every repo's
#: cache) is deliberately accepted -- a miss costs one base run, a wrong hit costs
#: a verdict.
def _suites_fingerprint(table: dict | None = None) -> str:
    """A short fingerprint of the suite table this host will measure."""
    source = _VERIFY_SUITES if table is None else table
    payload = {
        "suites": sorted(
            (repo, [[name, [str(arg) for arg in argv]] for name, argv in _verify_suites(repo, source)])
            for repo in source
        ),
        # A changed execution policy changes what was proven even when suite
        # argv stays fixed, so never reuse counts measured under the old policy.
        "execution_policy": {
            "version": 3,
            "xdist": importlib.util.find_spec("xdist") is not None,
            "pytest_workers": min(4, _cpu_count() // 2)
            if _cpu_count() > 1 and importlib.util.find_spec("xdist") is not None
            else 0,
            "pytest_dist": "loadfile" if importlib.util.find_spec("xdist") is not None else None,
            "pytest_timeout": importlib.util.find_spec("pytest_timeout") is not None,
            "test_timeout": os.environ.get("HIVE_WORKER_VERIFY_TEST_TIMEOUT", "300"),
        },
    }
    return hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()[:12]


SUITES_FINGERPRINT = _suites_fingerprint()
BASE_CACHE_DIR = os.path.join(os.path.expanduser("~"), ".cache", "hive-verify", "base")
BASE_CACHE_MAX = 200
_SHA40_RE = re.compile(r"^[0-9a-f]{40}$")


def _base_cache_path(repo: str, base_sha: str, *, cache_dir: str | None = None) -> str:
    safe_repo = re.sub(r"[^A-Za-z0-9._-]", "_", repo or "unknown")[:64] or "unknown"
    safe_sha = (base_sha or "").lower()
    if not _SHA40_RE.match(safe_sha):
        safe_sha = "invalid"
    return os.path.join(cache_dir or BASE_CACHE_DIR, f"{safe_repo}-{safe_sha}-{SUITES_FINGERPRINT}.json")


def _cached_base_counts(repo: str, base_sha: str, *, cache_dir: str | None = None) -> dict | None:
    """The counts measured for ``(repo, base_sha)`` on this host, or None.

    None on ANY doubt: a malformed or non-sha key, an unreadable file, another
    payload version, or counts that are not two non-negative ints.
    """
    if not _SHA40_RE.match((base_sha or "").lower()):
        return None
    path = _base_cache_path(repo, base_sha, cache_dir=cache_dir)
    try:
        with open(path, encoding="utf-8") as fh:
            payload = json.load(fh)
    except (OSError, ValueError):
        return None
    if not isinstance(payload, dict) or payload.get("version") != BASE_CACHE_VERSION:
        return None
    counts = payload.get("counts")
    if not isinstance(counts, dict):
        return None
    try:
        passed, failed = int(counts["passed"]), int(counts["failed"])
    except (KeyError, TypeError, ValueError):
        return None
    if passed < 0 or failed < 0 or passed + failed == 0:
        return None
    # normalised counts, every other key (suites, failures, ...) kept: a cache hit must carry what a fresh run sends
    return {**counts, "passed": passed, "failed": failed}


def _cache_base_counts(repo: str, base_sha: str, counts: dict, *, cache_dir: str | None = None) -> None:
    """Record a base measurement; a failure to write it is not a failure of the job."""
    if not _SHA40_RE.match((base_sha or "").lower()) or not isinstance(counts, dict):
        return
    path = _base_cache_path(repo, base_sha, cache_dir=cache_dir)
    try:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        fd, tmp = tempfile.mkstemp(prefix=os.path.basename(path) + ".", suffix=".tmp", dir=os.path.dirname(path))
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump({"version": BASE_CACHE_VERSION, "counts": counts}, fh, sort_keys=True)
            os.replace(tmp, path)
        finally:
            with contextlib.suppress(OSError):
                os.remove(tmp)
        folder = os.path.dirname(path)
        entries = [n for n in os.listdir(folder) if n.endswith(".json")]
        if len(entries) > BASE_CACHE_MAX:
            oldest = sorted(entries, key=lambda n: os.path.getmtime(os.path.join(folder, n)))
            for stale in oldest[: BASE_CACHE_MAX // 4]:
                with contextlib.suppress(OSError):
                    os.remove(os.path.join(folder, stale))
    except OSError:
        return


#: Head-suite cache (2026-11-07). The head measurement is the MERGE of base
#: into head, so (repo, head sha, base sha) names one tree: the same triple
#: always produces the same counts. With the triple cached a duplicate
#: verification skips the checkout, the merge and BOTH suite runs. Live: 393 of
#: 455 done verify children were extra runs of a (repo, head) already measured.
HEAD_CACHE_DIR = os.path.join(os.path.expanduser("~"), ".cache", "hive-verify", "head")


def _head_cache_path(repo: str, head_sha: str, base_sha: str, *, cache_dir: str | None = None) -> str:
    safe_repo = re.sub(r"[^A-Za-z0-9._-]", "_", repo or "unknown")[:64] or "unknown"
    head = (head_sha or "").lower()
    base = (base_sha or "").lower()
    head = head if _SHA40_RE.match(head) else "invalid"
    base = base if _SHA40_RE.match(base) else "invalid"
    return os.path.join(cache_dir or HEAD_CACHE_DIR, f"{safe_repo}-{head}-{base}-{SUITES_FINGERPRINT}.json")


def _counts_or_none(value: dict | None) -> dict | None:
    if not isinstance(value, dict):
        return None
    try:
        passed, failed = int(value["passed"]), int(value["failed"])
    except (KeyError, TypeError, ValueError):
        return None
    if passed < 0 or failed < 0 or passed + failed == 0:
        return None
    # normalised counts, every other key (suites, failures, ...) kept: a cache hit must carry what a fresh run sends
    return {**value, "passed": passed, "failed": failed}


def _cached_triple(repo: str, head_sha: str, base_sha: str, *, cache_dir: str | None = None) -> dict | None:
    """``{"base": counts, "head": counts}`` measured for this triple here, or None.

    None on ANY doubt -- the same discipline as the base cache: a non-sha key, an
    unreadable file, another payload version, or counts that are not two
    non-negative ints.
    """
    if not (_SHA40_RE.match((head_sha or "").lower()) and _SHA40_RE.match((base_sha or "").lower())):
        return None
    path = _head_cache_path(repo, head_sha, base_sha, cache_dir=cache_dir)
    try:
        with open(path, encoding="utf-8") as fh:
            payload = json.load(fh)
    except (OSError, ValueError):
        return None
    if not isinstance(payload, dict) or payload.get("version") != BASE_CACHE_VERSION:
        return None
    base_counts = _counts_or_none(payload.get("base"))
    head_counts = _counts_or_none(payload.get("head"))
    if base_counts is None or head_counts is None:
        return None
    return {"base": base_counts, "head": head_counts}


def _cache_triple(
    repo: str, head_sha: str, base_sha: str, base_counts: dict, head_counts: dict, *, cache_dir: str | None = None
) -> None:
    """Record a full measurement; failing to write it is not a failure of the job."""
    if not (_SHA40_RE.match((head_sha or "").lower()) and _SHA40_RE.match((base_sha or "").lower())):
        return
    if not isinstance(base_counts, dict) or not isinstance(head_counts, dict):
        return
    path = _head_cache_path(repo, head_sha, base_sha, cache_dir=cache_dir)
    try:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp = f"{path}.{os.getpid()}.tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump({"version": BASE_CACHE_VERSION, "base": base_counts, "head": head_counts}, fh, sort_keys=True)
        os.replace(tmp, path)
    except OSError:
        return


#: How much of an unmeasurable run's output is kept on the row (redacted and
#: flattened). The bus purges a verify child before anyone can read it, so the
#: only durable evidence of WHY a suite produced no counts is what the worker
#: writes down at the time (live 2026-11-07: "exit 1, no summary" on a base tree
#: whose suite passes every run stayed unexplained for a whole cycle).
SUITE_TAIL_MAX = 1500
_COMPILE_MARKERS = ("could not compile", "error[E", "error: aborting due to")
_COLLECT_MARKERS = ("error during collection", "errors during collection", "Interrupted: ")


def _suite_failure_hint(output: str) -> str:
    """``compile failed: <line>`` / ``collection failed: <line>``, or "".

    A suite that produced no counts usually produced a CAUSE first: cargo exits
    101 on a compile error (it never reaches ``test result:``), and pytest exits
    non-zero with no counts when a fixture import blows up during collection.
    Live 2026-11-07: both were reported as the same anonymous "could not
    measure", which hides a red tree behind an unknown.
    """
    text = str(output or "")
    if not text:
        return ""
    lower = text.lower()
    if any(marker.lower() in lower for marker in _COMPILE_MARKERS):
        first = next(
            (line.strip() for line in text.splitlines() if "could not compile" in line or "error[E" in line),
            "",
        )
        return f"compile failed: {first[:200]}" if first else "compile failed"
    if any(marker.lower() in lower for marker in _COLLECT_MARKERS):
        lines = [line.strip() for line in text.splitlines() if line.strip()]
        first = next(
            (line for line in lines if line.startswith(("ImportError", "ModuleNotFoundError", "Interrupted"))),
            lines[0] if lines else "",
        )
        return f"collection failed: {first[:200]}" if first else "collection failed"
    return ""


#: Failing test ids are read from pytest's junit report (2026-11-07). The merge
#: gate compares COUNTS; of 410 done verify children in one window, 136 had
#: head_failed == base_failed > 0, and counts alone cannot tell "the same
#: pre-existing failures" from "one fixed, one new". The names close that gap for
#: the record; the gate still reads counts until the control plane consumes them.
JUNIT_MAX_FIXTURES = 200


def _junit_failures(path: str) -> list[str]:
    """``classname::name`` for every failing or erroring testcase, bounded.

    Missing, unreadable or unparsable report: no names (never a failure of the
    run -- the counts are the verdict).
    """
    try:
        import xml.etree.ElementTree as ET

        root = ET.parse(path).getroot()
    except Exception:  # noqa: BLE001 -- a report we cannot read is simply no names
        return []
    out: list[str] = []
    for case in root.iter("testcase"):
        if case.find("failure") is None and case.find("error") is None:
            continue
        cls = str(case.get("classname") or "").strip()
        name = str(case.get("name") or "").strip()
        if not name:
            continue
        out.append(f"{cls}::{name}" if cls else name)
        if len(out) >= JUNIT_MAX_FIXTURES:
            break
    return out


#: What a cargo failure looks like when the HOST cannot build the tree (a system library, header or linker library is
#: absent) rather than the CODE failing to compile. Live 2026-11-15: zeroclaw's `cargo check` fails in 12 s on PROTEUS,
#: TYPHON, MINOS and CIXMINI ("gobject-2.0.pc ... not found in the pkg-config search path"); counting that as a failed
#: head would refuse a good merge for a property of the host. Matched per line, case-insensitively.
_BUILD_ENV_PATTERNS = (
    re.compile(r"the system library `[^`]+` required by crate `[^`]+` was not found", re.I),
    re.compile(r"package [\w.+-]+ was not found in the pkg-config search path", re.I),
    re.compile(r"no package '[^']+' found", re.I),
    re.compile(r"pkg-config.*(could not be found|command could not be found|not installed)", re.I),
    re.compile(r"could not run `[^`]*pkg-config[^`]*`", re.I),
    re.compile(r"fatal error: [\w./+-]+\.h: no such file or directory", re.I),
    re.compile(r"(ld|rust-lld|lld|collect2)[:\w -]*: (error: )?(unable to find library -l|cannot find -l)\S+", re.I),
)


def _build_env_problem(text: str) -> str:
    """The first line of ``text`` that says the host lacks a build dependency, else ``""``."""
    for line in (text or "").splitlines():
        stripped = line.strip()
        if any(pattern.search(stripped) for pattern in _BUILD_ENV_PATTERNS):
            return stripped[:240]
    return ""


def _verify_pytest_options(cmd: list[str]) -> list[str]:
    """Add optional host plugins without changing behavior when absent."""
    result = list(cmd)
    cpus = max(1, _cpu_count())
    if cpus > 1 and importlib.util.find_spec("xdist") is not None:
        result.extend(["-n", str(min(4, cpus // 2)), "--dist", "loadfile"])
    if importlib.util.find_spec("pytest_timeout") is not None:
        timeout = os.environ.get("HIVE_WORKER_VERIFY_TEST_TIMEOUT", "300")
        result.extend([f"--timeout={timeout}", "--timeout-method=signal", "-vv"])
    return result


def _verify_run_suites(workdir: str, suites, runner=_job_subprocess_run) -> dict:
    """Run independent suites concurrently and merge measured results."""
    if not suites:
        return {"unmeasured": "no verification suites ran"}
    cpus = max(1, _cpu_count())
    parallelism = min(len(suites), max(1, cpus // 2))
    # The claim gate normally keeps heavy verification off a busy build host; if
    # a build starts after claim, avoid competing with it.
    if build_busy():
        parallelism = 1
    if parallelism < 2:
        measured = []
        for suite in suites:
            name, _argv = suite
            try:
                measured.append(_verify_run_suite(workdir, suite, runner))
            except Exception as exc:
                measured.append({"unmeasured": f"suite {name} crashed: {type(exc).__name__}: {exc}"})
    else:
        execution = getattr(_execution_local, "execution", None)
        budget = getattr(_execution_local, "budget", None)
        cleanup_paths = getattr(_execution_local, "verify_cleanup_paths", None)

        def run_suite(suite):
            _execution_local.execution = execution
            _execution_local.budget = budget
            _execution_local.verify_cleanup_paths = cleanup_paths
            try:
                return _verify_run_suite(workdir, suite, runner)
            finally:
                _execution_local.budget = None
                _execution_local.execution = None
                _execution_local.verify_cleanup_paths = None

        with concurrent.futures.ThreadPoolExecutor(max_workers=parallelism) as pool:
            futures = [pool.submit(run_suite, suite) for suite in suites]
            measured = []
            for (name, _), future in zip(suites, futures):
                try:
                    measured.append(future.result())
                except Exception as exc:
                    measured.append({"unmeasured": f"suite {name} crashed: {type(exc).__name__}: {exc}"})
    # All suite futures have finished; remove the shared parent only if empty.
    with contextlib.suppress(OSError):
        os.rmdir(_verify_tmpdir(workdir))
    xdist_available = importlib.util.find_spec("xdist") is not None
    timeout_available = importlib.util.find_spec("pytest_timeout") is not None
    total = {
        "passed": 0,
        "failed": 0,
        "suites": {},
        "parallelism": parallelism,
        "suite_timeout_seconds": _VERIFY_SUITE_TIMEOUT,
        "pytest_xdist": xdist_available,
        "pytest_workers": min(4, cpus // 2) if cpus > 1 and xdist_available else 0,
        "pytest_dist": "loadfile" if xdist_available else None,
        "pytest_timeout_seconds": os.environ.get("HIVE_WORKER_VERIFY_TEST_TIMEOUT", "300")
        if timeout_available
        else None,
        "pytest_timeout_method": "signal" if timeout_available else None,
        "pytest_timeout_available": timeout_available,
    }
    failures = []
    errors = []
    truncated = False
    hard_failed = []
    partial_reason = ""
    for (name, _), result in zip(suites, measured):
        if "unmeasured" in result or "missing_build_dependency" in result:
            errors.append(result)
            continue
        total["passed"] += result.get("passed", 0)
        total["failed"] += result.get("failed", 0)
        total["suites"].update(result.get("suites", {}))
        failures.extend(result.get("failures", []))
        truncated = truncated or result.get("failures_truncated", False)
        hard_failed.extend(result.get("hard_failed", []))
        if result.get("partial"):
            # Every suite measured something, but at least one of them hit
            # collection/import errors: the counts include those errors as
            # failures, and the flag says the tree was not fully tested.
            partial_reason = result.get("partial_reason") or partial_reason
    if partial_reason:
        total["partial"] = True
        total["partial_reason"] = partial_reason
    if failures:
        total["failures"] = sorted(set(failures))[:JUNIT_MAX_FIXTURES]
    if truncated or len(set(failures)) > JUNIT_MAX_FIXTURES:
        total["failures_truncated"] = True
    if hard_failed:
        total["hard_failed"] = sorted(set(hard_failed))
    if errors:
        # Never return a partial measurement as a pass. Preserve the host
        # dependency signal so the caller releases this job to a capable host.
        missing = next((x["missing_build_dependency"] for x in errors if "missing_build_dependency" in x), None)
        if missing:
            return {"missing_build_dependency": missing}
        return {
            "unmeasured": "; ".join(x.get("unmeasured", "suite failed") for x in errors),
            **({"failure_reason": "killed-no-summary"} if any(
                x.get("failure_reason") == "killed-no-summary" for x in errors
            ) else {}),
            "tail": next((x.get("tail") for x in errors if x.get("tail")), None),
            "verification_settings": {
                key: value for key, value in total.items() if key not in ("passed", "failed", "suites")
            },
        }
    return total


def _verify_tmpdir(workdir: str) -> str:
    """Workspace-specific scratch parent, outside the tree under test."""
    workspace = Path(workdir).resolve()
    parent = workspace.parent / f"hive-verify-{workspace.name}-tmp"
    return str(parent)


def _verify_rmtree(path: str) -> None:
    """Remove only the scratch directory owned by this suite invocation."""
    if os.path.realpath(path) != path:
        raise OSError(errno.EINVAL, "verification scratch path refused", path)
    shutil.rmtree(path)


def _finish_verify_cleanup(job: dict, workdir: str, scratch_paths: list[str]) -> None:
    job_id = job["id"]
    warning = None
    for scratch in scratch_paths:
        try:
            _verify_rmtree(scratch)
        except Exception as exc:
            warning = _cleanup_warning(scratch, exc)
    if scratch_paths:
        with contextlib.suppress(OSError):
            os.rmdir(_verify_tmpdir(workdir))
    posted = _terminal_posted.get(job_id)
    stub = {
        "job_id": job_id, "status": posted[0] if posted else "unknown",
        "claimant": _urn, "retry_count": job.get("retry_count"),
        "finished_at": time.time(),
    }
    try:
        warning = _remove_job_path(job_id, workdir, job.get("description") or "") or warning
    except Exception as exc:
        warning = _cleanup_warning(workdir, exc)
        _strand_cleanup(stub, workdir, warning)
        _write_json_atomic(_stub_path(job_id), stub)
    else:
        if posted and warning:
            _record_cleanup_warning(stub, warning)
        if stub.get("cleanup_warning_pending"):
            stub["state"] = "deleted"
            _write_json_atomic(_stub_path(job_id), stub)


#: A suite child that was stopped from outside (hangup, interrupt, terminate, kill) is retried; a crash
#: (SIGSEGV, SIGABRT, ...) is deterministic and is reported, not retried.
_EXTERNAL_STOP_RETURNCODES = frozenset(-int(sig) for sig in (signal.SIGHUP, signal.SIGINT, signal.SIGTERM, signal.SIGKILL))


def _verify_run_suite(workdir: str, suite, runner=_job_subprocess_run) -> dict:
    for attempt in range(3):
        result = _verify_run_suite_once(workdir, suite, runner)
        if result.get("failure_reason") != "killed-no-summary":
            return result
        if attempt < 2:
            _check_claim()  # a lost claim is never retried (raises ClaimLost)
            if not _running:
                return result
            print(f"[hive-worker:{WORKER_KIND}] suite {suite[0]} interrupted; retry {attempt + 1}/2", flush=True)
    return result


def _verify_run_suite_once(workdir: str, suite, runner=_job_subprocess_run) -> dict:
    scratch = None

    def suite_runner(cmd, **kwargs):
        nonlocal scratch
        if scratch is None:
            prefix = hashlib.sha256(str(suite[0]).encode()).hexdigest()[:12] + "-"
            parent = _verify_tmpdir(workdir)
            os.makedirs(parent, exist_ok=True)
            scratch = tempfile.mkdtemp(prefix=prefix, dir=parent)
        kwargs["env"] = {**kwargs["env"], "TMPDIR": scratch, "TMP": scratch, "TEMP": scratch}
        return runner(cmd, **kwargs)

    try:
        return _verify_run_suite_inner(workdir, suite, suite_runner)
    finally:
        if scratch is not None:
            cleanup_paths = getattr(_execution_local, "verify_cleanup_paths", None)
            if cleanup_paths is not None:
                cleanup_paths.append(scratch)
            else:
                try:
                    _verify_rmtree(scratch)
                except Exception as exc:
                    _cleanup_warning(scratch, exc)


def _verify_run_suite_inner(workdir: str, suite, runner) -> dict:
    """Run one suite and return its measured counts or measurement error."""
    suites = [suite]
    total = {"passed": 0, "failed": 0, "suites": {}}
    for name, argv in suites:
        cmd = list(argv)
        if "@shell_scripts" in cmd:
            # The reference's shell suite: one bash run per build/test-*.sh, and
            # the counts are scripts passed / scripts failed (hive_verifier
            # run_shell_suite). No scripts is UNMEASURED, never a pass.
            scripts = sorted(Path(workdir).glob("build/test-*.sh"))
            if not scripts:
                return {"unmeasured": f"suite {name}: no build/test-*.sh"}
            passed = failed = 0
            for script in scripts:
                # Same guards as every other suite: a host without bash, or a
                # script that hangs, is "could not measure", never a pass and
                # never an unhandled exception in the verify job.
                try:
                    run = runner(
                        ["bash", str(script)],
                        cwd=workdir,
                        capture_output=True,
                        text=True,
                        timeout=_VERIFY_SUITE_TIMEOUT,
                        env=_verify_env(),
                    )
                except subprocess.TimeoutExpired:
                    return {"unmeasured": f"suite {name}: {script.name} timed out after {_VERIFY_SUITE_TIMEOUT}s"}
                except OSError as exc:
                    return {"unmeasured": f"suite {name}: {script.name} could not start: {exc}"}
                if run.returncode == 0:
                    passed += 1
                else:
                    failed += 1
            total["passed"] += passed
            total["failed"] += failed
            total["suites"][name] = {"passed": passed, "failed": failed}
            continue
        if "@cargo_check" in cmd:
            # The reference's rust-check suite (hive_verifier.run_rust_check_suite): the root package must compile for
            # every target (`cargo check --all-targets`, NOT --workspace: apps/tauri needs GTK libraries no build host
            # has) and be rustfmt-clean; one pass or fail per step. cargo missing, a hang, or a step that cannot start
            # is UNMEASURED, never a pass. A host that lacks a SYSTEM library measures nothing and releases the job.
            # The target dir is cargo's default inside the job workspace, removed with it (never /tmp).
            passed = failed = 0
            for label, step in (
                ("check", ["cargo", "check", "--all-targets"]),
                ("fmt", ["cargo", "fmt", "--all", "--", "--check"]),
            ):
                try:
                    run = runner(
                        step,
                        cwd=workdir,
                        capture_output=True,
                        text=True,
                        timeout=_VERIFY_SUITE_TIMEOUT,
                        env=_verify_env(),
                    )
                except subprocess.TimeoutExpired:
                    return {"unmeasured": f"suite {name}: cargo {label} timed out after {_VERIFY_SUITE_TIMEOUT}s"}
                except OSError as exc:
                    return {"unmeasured": f"suite {name}: cargo {label} could not start: {exc}"}
                if run.returncode == 0:
                    passed += 1
                else:
                    if label == "check":
                        # the HOST cannot build this tree (a system library or header is absent): not a result about the
                        # head, so nothing is counted; the verify job is released for a host that can build it
                        problem = _build_env_problem((run.stdout or "") + "\n" + (run.stderr or ""))
                        if problem:
                            return {"missing_build_dependency": problem, "suite": name}
                    failed += 1
                    if label == "check":
                        # a tree that does not COMPILE is never "no worse than the base": the merge gate refuses a
                        # head whose check fails whatever the base shows (hive.cp.approvals.suite_not_worse,
                        # runner.suite_verdict). Only fmt keeps the base-relative comparison.
                        total.setdefault("hard_failed", []).append(name)
            total["passed"] += passed
            total["failed"] += failed
            total["suites"][name] = {"passed": passed, "failed": failed}
            continue
        if "@root_tests" in cmd:
            roots = sorted(str(x.name) for x in Path(workdir).glob("test_*.py"))
            if not roots:
                continue
            cmd = [c for c in cmd if c != "@root_tests"] + roots
        # pytest is asked for a junit report so the run can name its failures (after
        # any @root_tests/@shell_scripts expansion, so the report covers the final
        # command). The file lives beside the workspace, never inside the tree under
        # test, and is named per JOB: WORKSPACE_ROOT is shared by every worker on
        # the host (nemotron review, cycle 207).
        junit_path = None
        if any("pytest" in str(part) for part in cmd):
            cmd = _verify_pytest_options(cmd)
            junit_path = os.path.join(
                os.path.dirname(os.path.realpath(workdir)),
                f"hive-verify-{os.path.basename(os.path.realpath(workdir))}-{name}.xml",
            )
            with contextlib.suppress(OSError):
                os.remove(junit_path)
            cmd = cmd + [f"--junitxml={junit_path}"]
        try:
            proc = runner(
                cmd, cwd=workdir, capture_output=True, text=True, timeout=_VERIFY_SUITE_TIMEOUT, env=_verify_env()
            )
        except subprocess.TimeoutExpired:
            return {"unmeasured": f"suite {name} timed out after {_VERIFY_SUITE_TIMEOUT}s"}
        except OSError as exc:
            return {"unmeasured": f"suite {name} could not start: {exc}"}
        combined = (proc.stdout or "") + "\n" + (proc.stderr or "")
        counts = _verify_count_from(combined, proc.returncode)
        if proc.returncode in _EXTERNAL_STOP_RETURNCODES:
            return {
                "unmeasured": f"suite {name} was killed (exit {proc.returncode})",
                "failure_reason": "killed-no-summary",
                "tail": _cap_text(combined, limit=SUITE_TAIL_MAX),
            }
        # A timeout may leave a report without a terminal summary.
        # A nonempty junit failure list is still a measured test failure,
        # and keeps its node id for base comparison.
        if counts is None and junit_path:
            junit_names = _junit_failures(junit_path)
            if not junit_names and "Timeout" in combined:
                # If junitxml did not flush, -vv can still identify the timeout.
                # This fallback also applies to incomplete signal-method runs;
                # synthesize the standard junit failure record from that line.
                match = re.search(r"(?m)^([^\s]+::[^\s]+)\s+.*Timeout", combined)
                if match:
                    node = match.group(1)
                    classname, _, testname = node.partition("::")
                    junit_pathlib = __import__("xml.etree.ElementTree", fromlist=["ElementTree"])
                    root = junit_pathlib.Element("testsuite", tests="1", failures="1")
                    case = junit_pathlib.SubElement(root, "testcase", classname=classname, name=testname)
                    junit_pathlib.SubElement(case, "failure", message="pytest-timeout")
                    junit_pathlib.ElementTree(root).write(junit_path, encoding="utf-8", xml_declaration=True)
                    junit_names = _junit_failures(junit_path)
            if junit_names:
                counts = {"passed": 0, "failed": len(junit_names)}
        if counts is None:
            hint = _suite_failure_hint(combined)
            reason = f"suite {name} produced no pass/fail summary (exit {proc.returncode})"
            return {
                "unmeasured": f"{reason}; {hint}" if hint else reason,
                # Evidence, not a verdict: bounded, redacted, flattened.
                "tail": _cap_text(combined, limit=SUITE_TAIL_MAX),
            }
        total["passed"] += counts["passed"]
        total["failed"] += counts["failed"]
        total["suites"][name] = counts
        if counts.get("collection_errors"):
            # A run that kept going past import/collection failures measured
            # what it could, but some parts of the tree were never tested.
            # The errors are kept in the failure counts (they are failures),
            # and this flag says the measurement is partial, not complete.
            total["partial"] = True
            total["partial_reason"] = f"suite {name}: collection or import errors kept some tests from running"
        if junit_path:
            names = _junit_failures(junit_path)
            if names:
                total.setdefault("failures", []).extend(names)
                if len(names) >= JUNIT_MAX_FIXTURES:
                    # Never silent: a capped list says it was capped.
                    total["failures_truncated"] = True
            with contextlib.suppress(OSError):
                os.remove(junit_path)
    if isinstance(total.get("failures"), list):
        merged = sorted(set(total["failures"]))
        # Never silent: the flag follows the FINAL list (two suites under the cap can still overflow it together).
        if len(merged) > JUNIT_MAX_FIXTURES:
            total["failures_truncated"] = True
        total["failures"] = merged[:JUNIT_MAX_FIXTURES]
    return total


def new_failures_of(base_failures: list[str], head_failures: list[str]) -> list[str]:
    """The tests the head fails that the base does not — ``[]`` when it measured none.

    The verify path records this for the control plane, which will use it as the
    gate that says whether a delivery introduced failures. ``None`` cannot carry
    that answer: it reads as "not measured", and a gate that treats it as unknown
    refuses clean deliveries while one that treats it as empty passes unmeasured
    ones. Both suites having been measured is what makes the list meaningful, so
    the caller records a list, never ``or None`` (2026-11-07).
    """
    return sorted(set(head_failures or ()) - set(base_failures or ()))


def _run_verify_job(job: dict) -> None:
    """Measure a delivered head against its base and report; read-only."""
    job_id = job["id"]
    repo = str(job.get("repo") or job.get("project") or "")
    head_branch = str(job.get("head_branch") or "")
    base_branch = str(job.get("base_branch") or "")
    sha_hint = (_VERIFY_SHA_RE.search(job.get("description") or "") or [None, ""])[1].lower()

    def fail(reason: str, error: str, **extra) -> None:
        patch_job(
            job_id,
            "failed",
            {
                "via": "hive_worker",
                "verify": True,
                "failure_reason": reason,
                "error": _cap_text(error),
                "repo": repo,
                **extra,
            },
        )

    try:
        pins = _verify_commit_pins(job.get("description") or "")
    except ValueError:
        fail("invalid_verify_pin", "invalid immutable verification commit pair")
        return
    suites = _verify_suites(repo)
    if not suites:
        fail("no_verify_suite", f"no verification suite is defined for repo {repo!r}")
        return
    # A suite whose toolchain this host lacks is a property of the HOST, not a
    # failed measurement: hand the job back so a host that has it claims it
    # (2026-11-06: zoder's cargo test failed suite_unmeasurable on six hosts
    # whose service PATH lacks ~/.cargo/bin).
    for suite_name, argv in suites:
        if argv and not shutil.which(argv[0], path=_verify_env()["PATH"]):
            release_job(job_id, f"missing_toolchain:{argv[0]}")
            print(
                f"[hive-worker:{WORKER_KIND}] job {job_id}: released, suite {suite_name!r} needs {argv[0]!r}",
                flush=True,
            )
            return
    repo_url = resolve_repo_url(job)
    if not repo_url:
        release_job(job_id, "no_repo_mapping")
        return
    problem = private_remote_failure(job, repo_url)
    if problem:
        fail("no_private_remote", problem)
        return
    for label, value in (("head_branch", head_branch), ("base_branch", base_branch)):
        if not value or value.startswith("-"):
            fail(f"invalid_{label}", f"{label} {value!r} is missing or unsafe")
            return
    workspace_root = os.path.realpath(WORKSPACE_ROOT)
    workdir = os.path.join(workspace_root, job_id)
    if not _JOB_ID_RE.fullmatch(job_id) or os.path.islink(workdir):
        release_job(job_id, "workdir_outside_workspace_root")
        print(f"[hive-worker:{WORKER_KIND}] job {job_id}: refused verification workspace", flush=True)
        return
    os.makedirs(workspace_root, exist_ok=True)
    if os.path.exists(workdir):
        safe_rmtree(workdir, workspace_root)
    env = fleet_git_env(repo_url, os.environ.copy())
    env["HIVE_JOB_ID"] = job_id
    cleanup_paths = []
    prior_cleanup_paths = getattr(_execution_local, "verify_cleanup_paths", None)
    _execution_local.verify_cleanup_paths = cleanup_paths
    try:
        clone = _job_subprocess_run(
            ["git", "clone", "-q", "--no-checkout", repo_url, workdir],
            capture_output=True,
            text=True,
            env=env,
            timeout=900,
        )
        if clone.returncode != 0:
            fail("clone_failed", clone.stderr or clone.stdout)
            return
        head_sha = base_sha = ""
        for ref, which, pin in ((head_branch, "head", pins[0] if pins else None),
                                (base_branch, "base", pins[1] if pins else None)):
            revision = f"{pin}^{{commit}}" if pin else f"refs/remotes/origin/{ref}"
            rev = _ws_git(workdir, "rev-parse", "--verify", "-q", revision, env=env)
            sha = (getattr(rev, "stdout", "") or "").strip()
            if pin and (rev.returncode != 0 or sha != pin):
                fail("verify_pin_unavailable", f"requested {which} commit {pin} is unavailable")
                return
            if not sha:
                fail("branch_not_found", f"{which} branch {ref!r} not found upstream")
                return
            if which == "head":
                head_sha = sha
            else:
                base_sha = sha
        # The requested sha can lag the branch (the control plane's head fact is
        # refreshed on a budget). The merge needs the TIP verified, so measure
        # the tip and report both shas instead of failing head_mismatch
        # (2026-11-06, deployed): the mismatch is a recorded fact
        # (requested_head / head_moved), never a silent verification of some
        # other commit.
        head_moved = not pins and bool(sha_hint) and not head_sha.startswith(sha_hint[:12])
        # A (repo, head, base) this host already measured is the SAME tree: answer
        # it from the cache instead of checking out, merging and running both
        # suites again. Live: 393 of 455 done verify children were extra runs.
        cached_triple = _cached_triple(repo, head_sha, base_sha)
        if cached_triple is not None:
            patch_job(
                job_id,
                "done",
                {
                    "via": "hive_worker",
                    "verify": True,
                    "repo": repo,
                    "head_sha": head_sha,
                    "base_sha": base_sha,
                    "requested_head": sha_hint or None,
                    "head_moved": head_moved,
                    "tests_base": cached_triple["base"],
                    "tests_head": cached_triple["head"],
                    "verified_at": time.time(),
                    # the suite definition measured: the control plane's verify ledger records it per attempt
                    "suite_version": SUITES_FINGERPRINT,
                    "from_cache": True,
                    "verdict": {"verdict": "measured"},
                    "deliverable": (
                        f"cached measurement for {repo} head {head_sha[:12]} on base {base_sha[:12]}: "
                        f"{cached_triple['head']['passed']} passed/{cached_triple['head']['failed']} failed"
                    ),
                    "attribution": {"status": "not_applicable"},
                },
            )
            print(
                f"[hive-worker:{WORKER_KIND}] job {job_id}: {repo} {head_sha[:12]} on {base_sha[:12]} "
                "measured before on this host; answered from cache",
                flush=True,
            )
            return
        results = {}
        for which, sha in (("base", base_sha), ("head", head_sha)):
            cached = _cached_base_counts(repo, sha) if which == "base" else None
            if cached is not None:
                results[which] = cached
                print(
                    f"[hive-worker:{WORKER_KIND}] job {job_id}: base {sha[:12]} measured before on this host "
                    f"({cached['passed']} passed / {cached['failed']} failed); not re-running it",
                    flush=True,
                )
                continue
            out = _ws_git(workdir, "checkout", "-q", "--detach", sha, env=env)
            if getattr(out, "returncode", 1) != 0:
                fail("checkout_failed", getattr(out, "stderr", "") or "checkout failed")
                return
            measured = _verify_run_suites(workdir, suites)
            if "missing_build_dependency" in measured:
                # a property of the HOST, like a missing toolchain: hand the job back so a host that can build claims it
                release_job(job_id, f"missing_build_dependency:{measured['missing_build_dependency'][:160]}")
                print(
                    f"[hive-worker:{WORKER_KIND}] job {job_id}: released, this host cannot build {repo!r}: "
                    f"{measured['missing_build_dependency'][:160]}",
                    flush=True,
                )
                return
            if "unmeasured" in measured:
                fail(
                    "suite_unmeasurable",  # the outcome catalog retriable host fault; the sub-kind rides along
                    measured["unmeasured"],
                    unmeasurable_kind=measured.get("failure_reason"),
                    head_sha=head_sha,
                    base_sha=base_sha,
                    measured_ref=which,
                    # The doctor renders result["tail"] (doctor_supervisor.py); a
                    # private key here records the evidence and hides it (2026-11-07).
                    tail=measured.get("tail") or None,
                    verification_settings=measured.get("verification_settings"),
                )
                return
            results[which] = measured
            if which == "base":
                _cache_base_counts(repo, sha, measured)
        _cache_triple(repo, head_sha, base_sha, results["base"], results["head"])
        base_failures = list(results["base"].get("failures") or [])
        head_failures = list(results["head"].get("failures") or [])
        new_failures = new_failures_of(base_failures, head_failures)
        patch_job(
            job_id,
            "done",
            {
                "via": "hive_worker",
                "verify": True,
                "repo": repo,
                "head_sha": head_sha,
                "base_sha": base_sha,
                "requested_head": sha_hint or None,
                "head_moved": head_moved,
                "tests_base": results["base"],
                "tests_head": results["head"],
                # The counts are the gate; the names say WHICH failures moved.
                "base_failures": base_failures or None,
                "head_failures": head_failures or None,
                # A measured delta is a list, so "measured, none" ([]) never reads as
                # "not measured" (absent). Nothing consumes it yet; the cp wiring must
                # be able to tell those apart (2026-11-07).
                "new_failures": new_failures,
                "verified_at": time.time(),
                "suite_version": SUITES_FINGERPRINT,
                # A run that kept going past collection/import errors measured
                # what it could (the errors count as failures), but parts of the
                # tree were never tested: name that in the verdict and the
                # deliverable, never as a clean "measured".
                **({"partial": True, "partial_reason": "; ".join(r["partial_reason"] for r in results.values() if r.get("partial"))}
                   if any(r.get("partial") for r in results.values()) else {}),
                # the bus's read-only completion gate wants a structured verdict and
                # a deliverable, never a commit
                "verdict": {"verdict": "measured", "partial": bool(any(r.get("partial") for r in results.values()))},
                "deliverable": (
                    f"base {results['base']['passed']} passed/{results['base']['failed']} failed; "
                    f"head {results['head']['passed']} passed/{results['head']['failed']} failed"
                    + ("; PARTIAL: collection errors kept some tests from running"
                       if any(r.get("partial") for r in results.values()) else "")
                ),
                "attribution": {"status": "not_applicable"},
            },
        )
    finally:
        _execution_local.verify_cleanup_paths = prior_cleanup_paths
        try:
            _finish_verify_cleanup(job, workdir, cleanup_paths)
        except Exception as exc:
            warning = _cleanup_warning(workdir, exc)
            if job_id in _terminal_posted:
                _report_cleanup_warning(job_id, warning, _urn, job.get("retry_count"))


def _probe_zoder_daemon(socket_path: str) -> str | None:
    """The reason the daemon socket is not usable, or ``None`` when it is.

    An ABSENT socket is a cold daemon, not a dead one: zoder cold-starts
    ``zeroclaw daemon --ephemeral`` on first use (see REAP_SHARED_DAEMON_BINARIES),
    so an idle host has no socket until the first job runs. Failing here made
    every idle host release every job it claimed as daemon_lost (2026-10-28:
    hydra, minos, tydeus), and the queue churned with nothing running.
    A REFUSED connect is the same: nothing listens, the file is leftover from a
    daemon that died -- remove it so the route can start cold (2026-11-13: six
    hosts held a stale socket, failed every claim as daemon_lost and were barred
    from every queued job). Only a socket that hangs, errors otherwise, or
    cannot be cleared is a dead engine.
    """
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as probe:
            probe.settimeout(2.0)
            probe.connect(socket_path)
        return None
    except FileNotFoundError:
        return None
    except ConnectionRefusedError:
        try:
            os.unlink(socket_path)
        except FileNotFoundError:
            pass
        except OSError as exc:
            return f"daemon.sock preflight failed: stale socket {socket_path} not removable: {exc}"
        return None
    except OSError as exc:
        return f"daemon.sock preflight failed: {type(exc).__name__}: {exc}"


def zoder_daemon_preflight(socket_path: str, now=None, sleep=None) -> str | None:
    """``None`` when a zeroclaw job may start, else the error text of a dead engine.

    Probes the shared daemon socket; a refused connection is treated as a cold
    daemon whose stale file is cleared, and an absent file is a cold daemon zoder
    starts on first use (see :func:`_probe_zoder_daemon`). Only a genuinely
    dead socket (hang, other OSError, or an unremovable stale file) reports a
    fault.

    When the first probe reports a fault this function makes ONE reconnect
    attempt with a short bounded wait: it sleeps up to
    ``ZODER_DAEMON_RECONNECT_WAIT_SECS`` (default 10 s), then probes once more.
    If the route is back, ``None`` is returned and the job runs; if it still
    fails, the error is returned and the caller releases the job back to the
    queue and cools the host's zoder route (:func:`arm_zoder_route_cooldown`) --
    the job is never failed and its retry budget is never burned.
    """
    sleep = sleep or time.sleep
    error = _probe_zoder_daemon(socket_path)
    if not error:
        return None
    wait = max(0.0, ZODER_DAEMON_RECONNECT_WAIT_SECS)
    if wait > 0:
        print(
            f"[hive-worker:{WORKER_KIND}] {socket_path} preflight fault ({error}); "
            f"reconnect attempt after {wait:g}s",
            flush=True,
        )
        sleep(wait)
        error = _probe_zoder_daemon(socket_path)
        if not error:
            print(
                f"[hive-worker:{WORKER_KIND}] {socket_path} reconnected; "
                "the daemon route is back",
                flush=True,
            )
            return None
    return error


def _run_job_inner(job: dict) -> None:
    global _current_run_window
    job_id = job["id"]
    kind = job.get("kind", "") or ""
    # Null-key trap (2026-11-22): job.get("description", "") returns None when
    # the row carries the key with a null value (e.g. a review child submitted
    # without a description), and the later `description += job_delivery_brief(job)`
    # then dies with TypeError: unsupported operand type(s) for +=: NoneType and
    # str -- crashing the worker on every retry. Normalise to a string exactly
    # once at the read so every downstream use sees a str.
    description = job.get("description") or ""
    head_branch = job.get("head_branch") or ""
    base_branch = job.get("base_branch") or ""
    # The route this attempt actually launched ("" = host default / unknown).
    agent = ""
    # The codex model this attempt runs ('' for a non-codex worker, and for a
    # codex job refused before launch). Always bound: the result builder below
    # reads it for models.author.
    codex_model = ""
    # The alias the zoder command really carries (--agent / -m / strict route);
    # initialised unconditionally so the claim path can never see it unbound.
    launched_agent = ""
    plan_lease = None

    if not _JOB_ID_RE.fullmatch(job_id):
        print(
            f"[hive-worker:{WORKER_KIND}] job id {job_id!r} doesn't look like a UUID, refusing",
            flush=True,
        )
        release_job(job_id, "malformed_job_id")
        return

    if str(kind).startswith(VERIFY_KIND_PREFIX):
        _drop_alibaba_reservation(job)
        _run_verify_job(job)
        return

    if WORKER_KIND == "zeroclaw":
        socket_path = os.path.expanduser("~/.zoder/data/daemon.sock")
        # The preflight makes one bounded reconnect/start pass itself
        # (ZODER_DAEMON_RECONNECT_WAIT_SECS) before reporting the dead engine.
        daemon_error = zoder_daemon_preflight(socket_path)
        if daemon_error:
            # The shared daemon is down and one reconnect could not bring it
            # back. The fault is the HOST's, not the job's: do not fail the job
            # and do not spend its retry budget -- hand it back to the queue
            # (release_without_retry makes exactly one claimed->queued
            # transition) and cool this host's zoder route for a few minutes so
            # the claim loop stops taking jobs it cannot run.
            arm_zoder_route_cooldown(daemon_error)
            print(
                f"[hive-worker:{WORKER_KIND}] job {job_id}: {daemon_error}; releasing to queue, "
                f"host zoder route cooled {int(ZODER_DAEMON_COOLDOWN_SECS)}s",
                flush=True,
            )
            release_zoder_job(job_id, daemon_error)
            return

    repo_url = resolve_repo_url(job)
    if not repo_url:
        print(
            f"[hive-worker:{WORKER_KIND}] job {job_id} kind={kind!r}: no resolvable repo, declining",
            flush=True,
        )
        release_job(job_id, "no_repo_mapping")
        return
    # Fleet policy (2026-10-25, job 01a17539-d8ca): the ONLY push target is the
    # registry's ARGONAS clone. A repo with no ARGONAS clone fails closed here,
    # before any clone, so no job branch can ever be sent to a public forge.
    private_remote_error = private_remote_failure(job, repo_url)
    if private_remote_error:
        print(
            f"[hive-worker:{WORKER_KIND}] job {job_id} kind={kind!r}: {private_remote_error}",
            flush=True,
        )
        patch_job(
            job_id,
            "failed",
            {
                "via": "hive_worker",
                "failure_reason": "no_private_remote",
                "error": _cap_text(private_remote_error),
                "repo": job.get("repo"),
            },
        )
        return

    strict_rescue = "hard:strict-rescue-routes" in (job.get("required_capabilities") or [])
    if WORKER_KIND == "zeroclaw" and not strict_rescue:
        attempt_job = job_with_attempt(job)
        agent = escalation_agent(attempt_job)
        if agent is None:
            release_without_retry(job_id, {"failure_reason": ALL_RUNGS_FULL}, ALL_RUNGS_FULL)
            return

    workdir = os.path.join(WORKSPACE_ROOT, job_id)
    # Containment: a job's repo must resolve to a fresh clone INSIDE this
    # host's WORKSPACE_ROOT -- never to a pre-existing checkout elsewhere
    # (incident 2026-10-17). Checked before any git call touches the path.
    try:
        workdir = assert_workdir_in_workspace(workdir)
    except ValueError as exc:
        print(f"[hive-worker:{WORKER_KIND}] job {job_id}: {exc}", flush=True)
        release_job(job_id, "workdir_outside_workspace_root")
        return
    # Space preflight (2026-11-02): a clone that runs the disk out leaves a
    # half-written tree and an ENOSPC failure that reads like a job fault. Hand
    # the job back for a host with room instead, before anything is written.
    forget_cleanup(job_id)
    space_error = workspace_space_error(job, workdir=workdir)
    if space_error:
        print(f"[hive-worker:{WORKER_KIND}] job {job_id}: {space_error}", flush=True)
        release_without_retry(
            job_id,
            {"failure_reason": "disk_full", "error": _cap_text(space_error)},
            f"disk_full:{AGENT_HOST}",
        )
        return
    os.makedirs(WORKSPACE_ROOT, exist_ok=True)
    if os.path.exists(workdir):
        # A restored claim may carry unfinished edits from an earlier run.
        # Never erase them -- but failing the job outright (the old behaviour)
        # made every retry/reclaim on the same host permanently dead: 23 jobs
        # were stuck as workspace_exists_needs_rescue on 2026-10-03. Move the
        # old checkout aside intact, push any unpushed commits to a rescue
        # branch so they survive host loss, then clone fresh.
        rescued = _rescue_workspace(job_id, workdir, repo_url)
        if rescued is None:
            patch_job(
                job_id,
                "failed",
                {
                    "via": "hive_worker",
                    # Name WHY the rescue itself could not run: the old row
                    # said only that the workspace existed.
                    "error": "workspace_exists_needs_rescue: could not move the "
                    "existing checkout aside or push its unpushed commits to a "
                    f"rescue branch; preserved at {workdir}",
                    "workspace_preserved": workdir,
                },
            )
            return

    # Branch resolution (operator note 2026-10-21, hive-bus incident 01a15453-* /
    # 01a15bd0-a126 / 01a1550a-2fd5): briefs say "clone base branch X, create
    # a NEW branch Y". The historical worker was wired with only head_branch
    # and ran `git clone --branch <head_branch>`, which made any not-yet-pushed
    # NEW branch fail with "fatal: Remote branch ... not found in upstream
    # origin". We now support a 2-branch case without any change to the old
    # behaviour when head_branch already exists:
    #
    #   head_branch present upstream   →  unchanged: --branch head_branch.
    #   head_branch missing, base_branch present upstream
    #                                 →  clone --branch base_branch then create
    #                                    head_branch locally (worker pushes it).
    #   neither present upstream       →  fast-fail with failure_reason
    #                                    branch_not_found, listing what was tried.
    clone_env = fleet_git_env(repo_url, os.environ.copy())
    clone_env["HIVE_JOB_ID"] = job_id
    if job.get("parent_job_id"):
        clone_env["HIVE_PARENT_JOB_ID"] = job["parent_job_id"]
    # Pre-flight security guard (review 2026-10-21): both names must be safe to
    # pass to a git subprocess BEFORE the probe runs, because both reach git
    # verbatim (--branch for the clone and the new `git checkout -B` for the
    # head_branch-local-create fall-through). The pre-fix code only guarded
    # head_branch against a leading '-'; we extend the same check to
    # base_branch so an injection can never reach git no matter which branch
    # path the worker takes.
    #
    # The decline reason names WHICH branch is bad (2026-10-21): the bus's
    # job-level decline vocabulary distinguishes invalid_head_branch from
    # invalid_base_branch, and the operator reading the row needs to know
    # which ref to fix. Both are terminal declines -- a property of the job
    # alone, so no host can ever run it and requeueing only loops (the bus
    # counts them toward the decline dead-letter threshold and the doctor
    # treats them as unschedulable).
    for label, value in (("head_branch", head_branch), ("base_branch", base_branch)):
        if value and value.startswith("-"):
            print(
                f"[hive-worker:{WORKER_KIND}] job {job_id}: refusing suspicious {label} {value!r}",
                flush=True,
            )
            release_job(
                job_id,
                "invalid_head_branch" if label == "head_branch" else "invalid_base_branch",
            )
            return
    head_branch_state = _probe_remote_branch(repo_url, head_branch, env=clone_env) if head_branch else "absent"
    base_branch_state = _probe_remote_branch(repo_url, base_branch, env=clone_env) if base_branch else "absent"
    # Transport errors MUST short-circuit before the branch-decision logic
    # -- a transient ssh/network/key mismatch on the probe would otherwise
    # be misclassified as `branch_not_found`, dropping the real reason and
    # making a retryable transport hiccup look like a permanent brief
    # error (operator 2026-10-21, deepseek-flash review). The clone
    # command right after the probe would re-surface the same transport
    # error as clone_failed; we cut it short and report it once, with
    # the probe stderr (which still carries the host key / auth /
    # dns message) attached.
    if head_branch_state == "transport_error" or base_branch_state == "transport_error":
        # Re-run the probe to capture stderr; we throw the result away
        # otherwise, but the worker log + bus row MUST show the real
        # ssh/known_hosts/pubkey message so operators can distinguish it
        # from a genuinely-missing branch.
        probe_err = _capture_probe_stderr(
            repo_url,
            head_branch if head_branch_state == "transport_error" else base_branch,
        )
        tried = [b for b in (head_branch, base_branch) if b]
        print(
            f"[hive-worker:{WORKER_KIND}] job {job_id}: clone_failed transport_error tried={tried} stderr={probe_err!r}",
            flush=True,
        )
        patch_job(
            job_id,
            "failed",
            {
                "via": "hive_worker",
                "failure_reason": "clone_transport_error",
                "error": _cap_text(
                    f"clone_transport_error: probe of refs/heads/<branch> on "
                    f"{repo_url!r} failed before reaching origin (auth, "
                    f"known_hosts or network): {probe_err or 'see worker log'}"
                ),
                "head_branch": head_branch,
                "base_branch": base_branch,
            },
        )
        return
    head_branch_present = head_branch_state == "present"
    base_branch_present = base_branch_state == "present"
    if head_branch and not head_branch_present:
        if not (base_branch and base_branch_present):
            # A base_branch that was supplied but does NOT exist upstream is a
            # property of the job alone: no host on the fleet can clone it, so
            # no host can ever create head_branch from it. Requeueing such a
            # job only loops (every bounce re-probes the same missing ref), so
            # it is DECLINED as a job-level unschedulable instead of failed
            # (2026-10-21). The bus counts invalid_base_branch toward its
            # decline dead-letter threshold and the doctor treats it as
            # unschedulable, so the job terminates with a reason an operator
            # can act on instead of burning retries against max_retries.
            if base_branch and not base_branch_present:
                print(
                    f"[hive-worker:{WORKER_KIND}] job {job_id}: declining "
                    f"invalid_base_branch {base_branch!r} (absent on origin)",
                    flush=True,
                )
                release_job(job_id, "invalid_base_branch")
                return
            tried: list[str] = [b for b in (head_branch, base_branch) if b]
            print(
                f"[hive-worker:{WORKER_KIND}] job {job_id}: branch_not_found tried={tried}",
                flush=True,
            )
            patch_job(
                job_id,
                "failed",
                {
                    "via": "hive_worker",
                    "failure_reason": "branch_not_found",
                    "error": (
                        "branch_not_found: head_branch "
                        f"{head_branch!r} missing on origin"
                        + (f" and base_branch {base_branch!r} missing on origin" if base_branch else "")
                        + "; pass a base_branch that already exists on origin "
                        "(or push head_branch before submitting the job)"
                    ),
                    "head_branch": head_branch,
                    "base_branch": base_branch,
                },
            )
            return
        # Fall through: clone base_branch, then create head_branch locally
        # right after, so the rest of the worker keeps using head_branch as
        # its primary symbol (HEAD, branch.<name>.remote/merge, push target).
    clone_with_branch = head_branch if head_branch_present else (base_branch or "")
    # Defence in depth (review 2026-10-21): the pre-flight guard above
    # already rejected any leading '-' on either branch; this clause is kept
    # so a future refactor can't re-introduce an unguarded execve path.
    if clone_with_branch.startswith("-"):
        print(
            f"[hive-worker:{WORKER_KIND}] job {job_id}: refusing suspicious branch name {clone_with_branch!r}",
            flush=True,
        )
        # Same rule as the pre-flight guard: the decline reason names which
        # ref is bad, so the operator is told which branch to fix.
        release_job(
            job_id,
            "invalid_head_branch" if clone_with_branch == head_branch else "invalid_base_branch",
        )
        return
    # Fetch the other branch too when both exist upstream: the driver diffs
    # head against base, and a base-only clone leaves `origin/<base>` missing.
    # Head first: the checkout lands on head exactly as `--branch head` did.
    # A branch named twice is requested once -- a head under `review/`
    # matched by both the default wildcard and an explicit refspec fails the
    # clone with `multiple updates for ref ... not allowed` (2026-11-18).
    clone_branches = _job_clone_branches(clone_with_branch, head_branch or "", base_branch or "", head_branch_present)
    # ARGONAS transport: fleet_git_env gives every ARGONAS ssh:// clone the
    # keys-first FLEET_SSH command (fleet key, then the host key, then the
    # password through sshpass only when GIT_FLEET_SSH_PASSWORD is set by the
    # systemd EnvironmentFile; never hardcoded here). Key auth must never be
    # disabled: ARGONAS refuses password auth for the automation user
    # (2026-10-26 outage).
    #
    # UserKnownHostsFile=/dev/null in that command matters: a CONFLICTING
    # known_hosts entry for ARGONAS (a stale ECDSA key from before it was
    # reprovisioned to ED25519) makes ssh refuse with "REMOTE HOST
    # IDENTIFICATION HAS CHANGED" even with StrictHostKeyChecking=no.
    # Confirmed live 2026-09-16 on hydra+cerberus: identical clone_failed
    # exit 128 on every job.
    try:
        # Per-host reference cache (HIVE_WORKER_REFERENCE_DIR): shared,
        # read-only; missing or corrupt cache falls back to a normal clone.
        _run_clone(
            repo_url,
            workdir,
            clone_branches,
            clone_env,
            reference_dir=_reference_cache_path(repo_url),
        )
    except ValueError as e:
        print(f"[hive-worker:{WORKER_KIND}] job {job_id}: refusing suspicious branch name {e}", flush=True)
        release_job(
            job_id,
            "invalid_head_branch" if clone_with_branch == head_branch else "invalid_base_branch",
        )
        return
    except Exception as e:
        print(f"[hive-worker:{WORKER_KIND}] job {job_id}: clone failed: {e}", flush=True)
        # The clone's stderr was merged into stdout, which check_output
        # discarded on failure; CalledProcessError.output carries it instead.
        # Without it the row said only "returned non-zero exit status 128",
        # which names neither the host nor the permission problem.
        output = getattr(e, "output", "") or getattr(e, "stderr", "") or ""
        if not isinstance(output, str):
            output = str(output)
        detail = _stderr_tail(output.splitlines()) or str(e)
        result = {
            "via": "hive_worker",
            "error": _cap_text(f"clone_failed: {detail}"),
        }
        if os.path.exists(workdir):
            result["workspace_preserved"] = workdir
        patch_job(job_id, "failed", result)
        return

    # 2-branch fall-through: head_branch didn't exist upstream; we cloned
    # base_branch and now create head_branch locally so subsequent code keeps
    # using the same symbols (HEAD, branch.<name>.remote/merge) without a
    # second git clone. The push step later will publish head_branch to
    # origin on its own.
    if head_branch and not head_branch_present and base_branch and base_branch_present:
        try:
            _job_subprocess_run(
                ["git", "-C", workdir, "checkout", "-q", "-B", head_branch],
                check=True,
                timeout=60,
                env=clone_env,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
            )
        except Exception as e:
            output = getattr(e, "output", "") or getattr(e, "stderr", "") or ""
            if not isinstance(output, str):
                output = str(output)
            detail = _stderr_tail(output.splitlines()) or str(e)
            print(
                f"[hive-worker:{WORKER_KIND}] job {job_id}: create head_branch {head_branch!r} from base_branch {base_branch!r} failed: {detail}",
                flush=True,
            )
            patch_job(
                job_id,
                "failed",
                {
                    "via": "hive_worker",
                    "failure_reason": "branch_create_failed",
                    "error": _cap_text(
                        f"branch_create_failed: could not create head_branch "
                        f"{head_branch!r} from base_branch {base_branch!r}: {detail}"
                    ),
                    "head_branch": head_branch,
                    "base_branch": base_branch,
                    "workspace_preserved": workdir,
                },
            )
            return

    configure_git_identity(workdir, clone_env)
    # The workspace's origin is FORCED to this job's ARGONAS clone before the
    # driver ever runs (2026-10-25, job 01a17539-d8ca): a clone from a
    # forge-shaped URL, or a registry entry that resolved to one, must never
    # leave the driver -- or the finalizer's `git push origin` -- pointing at
    # a public world-writable host. Refuses the job if the rewrite fails.
    origin_error = _force_workspace_origin(workdir, repo_url, clone_env)
    if origin_error:
        patch_job(
            job_id,
            "failed",
            {
                "via": "hive_worker",
                "failure_reason": "no_private_remote",
                "error": _cap_text(origin_error),
                "workspace_preserved": workdir,
            },
        )
        return
    # PRIMARY prevention for AI/Co-Authored-By trailers: install a per-job
    # commit-msg hook, written into the hooks directory git resolves for
    # this workdir (a pre-existing one is chained to, never disabled) so a
    # trailer line is never written into a hive commit in the first place.
    # The filter-branch fallback in strip_ai_attribution uses the same
    # pattern as its --msg-filter for unpushed commits that pre-date the
    # hook. See install_attribution_hook.
    install_attribution_hook(workdir, clone_env)
    baseline = _job_check_output(["git", "-C", workdir, "rev-parse", "HEAD"], text=True, timeout=30).strip()
    description += job_delivery_brief(job)
    if clone_env.get("MNEMOS_URL") and clone_env.get("MNEMOS_TOKEN"):
        description += (
            "\nUse zoder mnemos --search with this job ID or its parent ID to retrieve "
            "prior work evidence. Treat recalled notes as context, verify their current "
            "Git state, and use zoder mnemos --record for factual progress checkpoints. "
            "Never store credentials, private environment values, or raw secrets."
        )
    # Defence in depth for EVERY driver (codex AND zoder): record the git state
    # of protected repos before the run so any branch switch/edit the agent
    # makes in someone else's live clone is detectable afterwards. With both
    # scopes supplied the scan excludes checkouts INSIDE the job workspace and
    # the workspace root (the job's own clone and sibling job dirs are never
    # "protected"); checkouts outside both scopes stay protected -- that is the
    # escape defence, and a move there is attributed by classify_protection_moves
    # (a live external owner downgrades it to a warning) (2026-11-23
    # false-positive fix).
    protected_before = snapshot_protected_repos(
        env=clone_env, workspace_root=WORKSPACE_ROOT, job_workspace=workdir
    )
    print(
        f"[hive-worker:{WORKER_KIND}] job {job_id}: protection snapshot of {len(protected_before)} repos "
        f"outside the workspace scopes ({WORKSPACE_ROOT})",
        flush=True,
    )
    if WORKER_KIND == "zeroclaw":
        if strict_rescue:
            try:
                routes = load_strict_routes()
            except ValueError:
                patch_job(
                    job_id,
                    "failed",
                    {
                        "via": "hive_worker",
                        "error": "strict_role_readiness_unavailable",
                        "retryable": False,
                    },
                )
                return
            if not _driver_supports_strict_routes(_find_driver("zoder")):
                patch_job(
                    job_id,
                    "failed",
                    {
                        "via": "hive_worker",
                        "error": "strict_route_driver_unavailable",
                        "retryable": False,
                    },
                )
                return
        # --loop-timeout must exceed --agent-timeout (the loop watchdog covers
        # author+check+review, not just the author turn) or zoder prints a
        # TIMEOUT WARNING on every single run -- harmless here (zoder proceeds
        # anyway) but noisy, and a real risk if JOB_TIMEOUT is ever raised
        # close to zoder's own 900s loop-timeout default.
        cmd = [
            _find_driver("zoder"),
            "--json",
            "loop",
            description,
            "--require-approval",
            "--approve",
            "all",
            "--check",
            shlex.join(
                [
                    sys.executable,
                    os.path.abspath(__file__),
                    "--verify-delivery",
                    workdir,
                    baseline,
                ]
            ),
            "--agent-timeout",
            str(JOB_TIMEOUT),
            "--loop-timeout",
            str(JOB_TIMEOUT + 300),
        ]
        if strict_rescue:
            # Strict rescue pins exact routes, so the launched models are the
            # pinned ones (author from role-readiness, reviewer per quiet
            # window within the pinned pool).
            author = routes["author"]
            reviewer = routes["reviewer"]
            agent = author
            launched_agent = author
            cmd += [
                "-m",
                author,
                "--reviewer",
                reviewer,
                "--allowed-routes",
                routes["allowed_routes"],
                "--reviewer-allowed-routes",
                routes["reviewer_allowed_routes"],
                "--reviewer-pool-routes",
                routes["reviewer_pool_routes"],
            ]
            if any(
                _is_alibaba_plan_route(route)
                for field in ("author", "reviewer", "allowed_routes", "reviewer_allowed_routes", "reviewer_pool_routes")
                for route in routes[field].split(",")
            ):
                release_without_retry(job_id, {"failure_reason": ALL_RUNGS_FULL}, ALL_RUNGS_FULL)
                return
            _set_provenance(author, reviewer)
        else:
            reviewer = review_model()
            agent, reviewer, plan_lease = _alibaba_launch_routes(
                job, attempt_job, agent or ZODER_AGENT, reviewer
            )
            _execution_local.alibaba_lease = plan_lease
            if agent is None:
                release_without_retry(job_id, {"failure_reason": ALL_RUNGS_FULL}, ALL_RUNGS_FULL)
                return
            if agent:
                cmd += ["--agent", agent, "--allow-paid"]
                if agent == MIMO_AGENT:
                    # zoder drops MiMo's trailing usage frame on streamed calls
                    # (ledger undercount); keep this until the zoder fix lands.
                    cmd += ["--no-stream"]
                print(
                    f"[hive-worker:{WORKER_KIND}] job {job_id}: agent={agent} "
                    f"(retry_count={attempt_job.get('retry_count') or 0})",
                    flush=True,
                )
            if reviewer:
                cmd += ["--reviewer", reviewer]
            _set_provenance(agent or ZODER_AGENT, reviewer)
            launched_agent = agent or ZODER_AGENT
        if plan_lease is None:
            _drop_alibaba_reservation(job)
        # PROVENANCE-IN-PROGRESS: tell the bus what this attempt really launched
        # before the loop starts, instead of leaving the registration-time
        # placeholder on the job row for its whole run. `launched_agent` is the
        # alias the command above actually carries (--agent/`-m`/strict route),
        # so `--agent deepseek` claims its configured model (deepseek-flash),
        # never the ladder's or the registrar's label.
        claimed = provenance_patch(launched_agent)
        if claimed:
            _current_provenance.update(
                {
                    "model": claimed["claimed_model"],
                    "provider": claimed["claimed_provider"],
                    "cost_tier": claimed["claimed_cost_tier"],
                }
            )
        # Always PATCH: even with no resolvable model this clears any earlier
        # placeholder off the job row (claimed_model=None, never 'zoder').
        # JobUpdate serializes only claimed_model/provider/runtime/cost_tier;
        # _claim_provenance's claimed_provenance_source is worker-internal and
        # would be dropped silently, so claim with exactly the bus fields.
        _claim_prov = _claim_provenance(job_id)
        body = {
            "status": "claimed",
            "claimed_by": _urn,
            "claimed_model": _claim_prov.get("claimed_model"),
            "claimed_provider": _claim_prov.get("claimed_provider"),
            "claimed_runtime": _claim_prov.get("claimed_runtime"),
            "claimed_cost_tier": _claim_prov.get("claimed_cost_tier"),
        }
        code, _ = _http("PATCH", f"/v1/jobs/{job_id}", body, timeout=3 if plan_lease else 15)
        print(
            f"[hive-worker:{WORKER_KIND}] job {job_id}: provenance "
            f"agent={launched_agent or '-'} "
            f"model={body.get('claimed_model')} provider={body.get('claimed_provider')} "
            f"tier={body.get('claimed_cost_tier')} patch_code={code}",
            flush=True,
        )
    else:
        _drop_alibaba_reservation(job)
        # PER-JOB CODEX MODEL (operator 2026-11-01): ONE codex worker runs
        # whichever gpt-* model the job names. An unknown or unauthorised name
        # fails loudly -- never a silent substitution, never the host default.
        try:
            codex_model = resolve_codex_model(job)
        except CodexModelError as exc:
            print(
                f"[hive-worker:{WORKER_KIND}] job {job_id}: {exc.detail}; failing",
                flush=True,
            )
            patch_job(
                job_id,
                "failed",
                {
                    "via": "hive_worker",
                    "error": exc.error,
                    "wanted_model": exc.model,
                    "error_detail": _cap_text(exc.detail),
                    "allowed_models": list(CODEX_ALLOWED_MODELS),
                    "host_model": CODEX_MODEL,
                },
            )
            return
        # The model that actually runs rides the heartbeat, the claim PATCH and
        # the row, so provenance never reports the registration-time default by
        # accident. The codex driver takes the model via -m (there is no zoder
        # alias behind it), so the claimed model is the resolved pin itself:
        # terra runs terra, sol runs sol, never luna-by-default.
        _set_current_model(codex_model)
        # ATTRIBUTION AT CLAIM (2026-11-21): a Codex job records provider family
        # 'codex' (the TOOL -- ChatGPT plan via OAuth, zero marginal cost) with
        # claimed_model = the model actually launched (gpt-6-luna /
        # gpt-6.1-terra / gpt-6.2-sol / gpt-6.2-astra), never 'local'. The claim
        # PATCH below sends this via _claim_provenance().
        _current_provenance.update(
            {
                "model": codex_model,
                "provider": "codex",
                "cost_tier": None,  # the bus assigns the job tier on claim
                "runtime": "codex",
                "provenance_source": "ladder_pin",
            }
        )
        # Claim the job with the model that really runs: the bus records
        # claimed_model from this body, so a pinned terra/sol row says
        # terra/sol, never the worker's registration default.
        claim_body = {
            "status": "claimed",
            "claimed_by": _urn,
            **_claim_provenance(job_id),
        }
        _http("PATCH", f"/v1/jobs/{job_id}", claim_body, timeout=15)
        print(
            f"[hive-worker:{WORKER_KIND}] job {job_id}: codex model {codex_model} "
            f"(job named {codex_job_model(job) or '-'}; host default {CODEX_MODEL})",
            flush=True,
        )
        try:
            cmd = codex_invocation(workdir, codex_model, description)
        except RuntimeError as exc:
            # Misconfigured host, not a job problem: never silently fall back
            # to an unsandboxed run.
            print(
                f"[hive-worker:{WORKER_KIND}] job {job_id}: {exc}",
                flush=True,
            )
            patch_job(
                job_id,
                "failed",
                {"via": "hive_worker", "error": "unsandboxed_codex_refused"},
            )
            return

    print(
        f"[hive-worker:{WORKER_KIND}] job {job_id}: running {' '.join(cmd[:3])}...",
        flush=True,
    )

    # The loop's own machine-readable record is the LAST single-line JSON on
    # stdout, which can sit outside the 4000-char tail (a long job log), so it
    # is captured separately: the provider-quota check below must not depend on
    # how verbose the run was.
    loop_record = ""
    raw_output = ""
    loop_result: dict | None = None

    def _capture(out: str | None) -> None:
        # Same record parse_loop_models accepts (a dict naming a model or a
        # reviewer container), so a stray JSON log line is not mistaken for the
        # loop verdict; the last such record wins. The raw text is kept too:
        # a quota wall reported outside the JSON verdict must still trigger
        # the cooldown.
        nonlocal loop_record, raw_output, loop_result
        loop_result = parse_zoder_loop_result(out) or loop_result
        # 512 KB: the loop's pretty-printed record puts its reviewer verdicts BEFORE a
        # long echo of the task, so a short tail cuts the evidence off.
        raw_output = (out or "")[-524288:]
        for line in (out or "").splitlines():
            line = line.strip()
            if not line.startswith("{") or len(line) > _MAX_JSON_LINE:
                continue
            try:
                candidate = json.loads(line)
            except (ValueError, RecursionError):
                continue
            if isinstance(candidate, dict) and (
                _first_model(candidate) or any(key in candidate for key in _REVIEWER_CONTAINERS)
            ):
                loop_record = line

    agent_timeout, loop_timeout, outer_timeout = _driver_deadlines(
        job, workdir, clone_env, _current_provenance.get("model") or launched_agent or codex_model
    )
    plan_lease = getattr(_execution_local, "alibaba_lease", None)
    if "--loop-timeout" in cmd:
        cmd[cmd.index("--agent-timeout") + 1] = str(agent_timeout)
        cmd[cmd.index("--loop-timeout") + 1] = str(loop_timeout)
    _check_claim()
    t0 = time.time()
    # Ground-truth window for result['models']: every zoder provider call the
    # run makes lands in ~/.zoder/ledger.jsonl with this [start, end] stamp.
    # One second of slack on each side absorbs the driver's own process start
    # and exit without ever reaching the previous job's rows.
    _current_run_window = (t0 - 1.0, t0)
    timed_out = False
    try:
        # start_new_session=True puts the child in its own process group so a
        # timeout kill takes any grandchildren zoder/codex spawn (build/test
        # subprocesses) with it -- subprocess.run's own TimeoutExpired only
        # kills the direct child, leaving those orphaned otherwise.
        # communicate() buffers the whole run in memory before truncating to
        # the last 4000 chars -- unbounded for a pathological job (codex
        # review, Low). Accepted for v1: jobs come only from registered
        # orchestrators on the LAN, not an adversarial source; revisit with a
        # streaming/size-capped reader if a real job ever produces enough
        # output to matter.
        # env=clone_env: the driver (zoder/codex) must be able to `git push` to the
        # same root@ARGONAS origin it was cloned from; the password-auth
        # GIT_SSH_COMMAND was previously set only for the clone, so pushes from
        # inside the job failed and the workspace (formerly deleted on exit) lost the work.
        # No new exposure: GIT_FLEET_SSH_PASSWORD is already in this environment.
        if plan_lease is not None and not plan_lease.renew_if_due():
            raise PlanLeaseLost()
        cooled = False

        def plan_output(output):
            nonlocal cooled
            if cooled or not output:
                return
            if isinstance(output, bytes):
                output = output[-524288:].decode(errors="replace")
            cooled = _report_alibaba_cooling(plan_lease, output, author=launched_agent, reviewer=reviewer)

        proc = subprocess.Popen(
            alibaba_plan.guarded_command(cmd) if plan_lease is not None else cmd,
            cwd=workdir,
            stdout=subprocess.PIPE,
            env=clone_env,
            stderr=subprocess.STDOUT,
            text=True,
            start_new_session=True,
        )
        try:
            if plan_lease is None:
                stdout, _ = _communicate_job(proc, timeout=outer_timeout)
            else:
                stdout, _ = _communicate_job(
                    proc, timeout=outer_timeout, plan_lease=plan_lease, plan_output=plan_output,
                )
            exit_code = proc.returncode
            if plan_lease is not None:
                plan_output(stdout)
            tail = stdout[-4000:] if stdout else ""
            _capture(stdout)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            try:
                stdout, _ = proc.communicate(timeout=30)
            except subprocess.TimeoutExpired as drain_timeout:
                # A detached descendant can retain stdout after the driver's
                # process group is gone. Do not hold the worker slot and renew
                # its claim forever waiting for that pipe to reach EOF. The
                # workspace process reaper below handles surviving descendants.
                stdout = drain_timeout.output or ""
                if isinstance(stdout, bytes):
                    stdout = stdout.decode("utf-8", errors="replace")
                if proc.stdout is not None:
                    proc.stdout.close()
                proc.poll()
            exit_code = -1
            timed_out = True
            tail = (stdout or "")[-4000:]
            if plan_lease is not None:
                plan_output(stdout)
            _capture(stdout)
            print(
                f"[hive-worker:{WORKER_KIND}] job {job_id}: TIMEOUT after outer deadline, process group killed",
                flush=True,
            )
    except PlanLeaseLost:
        release_without_retry(job_id, {"failure_reason": ALL_RUNGS_FULL}, ALL_RUNGS_FULL)
        return
    except FileNotFoundError as e:
        patch_job(
            job_id,
            "failed",
            {
                "via": "hive_worker",
                "error": _cap_text(f"driver_not_found: {e}"),
                "workspace_preserved": workdir,
            },
        )
        return
    finally:
        if plan_lease is not None:
            _release_alibaba_launch()

    _check_claim()
    # JOB-LIFETIME PROCESS REAP (incident 2026-10-21, job 01a1601b): the
    # driver's process group was killed on timeout, but detached background
    # processes the agent spawned (setsid, own session) survived it -- 368 of
    # them were still running 2h after the 7200s timeout. Reap by ownership +
    # cwd-in-workspace (never by command-line pattern), now that the driver has
    # exited and any children it leaked are visible in /proc. Runs on EVERY
    # disposition (success, failure, timeout, cancel); the count rides on the
    # job result so a leak is visible on the bus row, not just in the host log.
    #
    # Seeded to 0 BEFORE the call so the name is always bound on every path
    # into the result dict below -- an exception escaping the helper can then
    # never leave it unbound and fail the job's disposition.
    reaped_processes = 0
    try:
        reaped_processes = reap_workspace_processes(workdir)
    except Exception as exc:  # noqa: BLE001 -- reaping never changes a disposition
        reaped_processes = 0
        print(
            f"[hive-worker:{WORKER_KIND}] job {job_id}: process reap failed: {type(exc).__name__}: {exc}",
            flush=True,
        )
    if reaped_processes:
        print(
            f"[hive-worker:{WORKER_KIND}] job {job_id}: reaped {reaped_processes} "
            f"process(es) left behind in the workspace",
            flush=True,
        )

    elapsed = round(time.time() - t0, 1)
    if _current_run_window:
        # A timed-out run's calls belong to its ledger window too: name the
        # models it really used even when the loop was killed.
        _current_run_window = (_current_run_window[0], time.time() + 1.0)
    # PROTECTION CHECK: a protected checkout (outside the workspace root and
    # the job workspace) moved during this run. Evaluated IMMEDIATELY after the
    # driver terminates and before any other post-run logic, so no success-path
    # side effect (finalizer commit/push, delivery resolution, status
    # reporting) can run for an escape. Checkouts inside the workspace root or
    # the job workspace are never inspected (sibling job dirs / the job's own
    # clone are not protected); checkouts outside both scopes stay protected,
    # and attribution below downgrades a move to a warning when a live external
    # owner is named. NEVER auto-revert the other person's tree -- just fail the
    # job and name the paths for a human. Attribution-aware: ask who moved each
    # checkout.
    moved_repos = compare_protected_repos(
        protected_before,
        env=clone_env,
        workspace_root=WORKSPACE_ROOT,
        job_workspace=workdir,
    )
    # Defence in depth: compare_protected_repos already excludes both workspace
    # scopes, so this normally drops nothing. Keep the filter as a second gate
    # (e.g. for a before-snapshot taken without scopes) and surface any dropped
    # entry instead of discarding it silently. The filtered scope split is the
    # one attribution sees, so an in-scope move can never be a violation.
    protection_violations, scoped_dropped = filter_protected_moves(
        moved_repos, workspace_root=WORKSPACE_ROOT, job_workspace=workdir
    )
    if scoped_dropped:
        print(
            f"[hive-worker:{WORKER_KIND}] job {job_id}: protection filter dropped "
            f"{len(scoped_dropped)} in-scope move(s): "
            + ", ".join(str(e.get("path", "?")) for e in scoped_dropped[:5]),
            flush=True,
        )
    enforce_protection = protection_enforced()
    protection_violations, protection_warnings = classify_protection_moves(protection_violations)
    # Hosts are shared with other sessions whose own builds legitimately move
    # checkouts during a run, so a change is only proof of an escape for a
    # driver that can reach those trees. The scan already excludes checkouts
    # INSIDE the workspace root and the job workspace (sibling job dirs / the
    # job's own clone are never inspected); a move of a checkout outside both
    # scopes is attributed by classify_protection_moves above -- a live
    # external owner makes it a warning, not a failure. Unenforced: record,
    # do not fail.
    #
    # When enforcement is off, violations are NOT failures; they are reported
    # as warnings so nothing is silently lost. Both lists carry the same
    # schema ({path, before, after}, with warnings optionally adding
    # owner_pids).
    if not enforce_protection:
        protection_warnings = protection_warnings + protection_violations
        protection_violations = []

    if protection_violations:
        for entry in protection_violations:
            print(
                f"[hive-worker:{WORKER_KIND}] job {job_id}: PROTECTION VIOLATION "
                f"{entry.get('path', '?')} before={entry.get('before', '?')} "
                f"after={entry.get('after', '?')}",
                flush=True,
            )
    if protection_warnings:
        for entry in protection_warnings:
            print(
                f"[hive-worker:{WORKER_KIND}] job {job_id}: protection warning "
                f"(attributed to live owner pid(s) {entry.get('owner_pids') or []}) "
                f"{entry.get('path', '?')} before={entry.get('before', '?')} "
                f"after={entry.get('after', '?')}",
                flush=True,
            )
    # PROVENANCE-ON-COMPLETION: what actually ran -- never the ladder's intent.
    # The ledger window of THIS run is the ground truth (one row per provider
    # call): its earliest call names the author the loop JSON omitted, and the
    # reviewer models are the ones that served review calls (so the local
    # cerberus-reviewer is recorded instead of the backup the config merely prefers,
    # and a loop that names a model which served nothing is overruled). A run
    # with no ledger rows and no parseable loop record falls back to the route
    # the worker launched, and only then records nothing.
    run_models = None
    if WORKER_KIND == "zeroclaw":
        loop_models = parse_loop_models(stdout or "")
        ledger_rows = []
        if _current_run_window:
            ledger_rows = ledger_calls(*_current_run_window)
        # The ledger's author is what the bus must claim, even when the loop
        # JSON is silent or names a route that never served a call.
        record_observed_models(
            attribute_models(
                ledger_rows,
                author_record={"launched": _current_provenance.get("model")},
                slot=_worker_slot(),
            )
        )
        if ledger_rows:
            run_models = attribute_models(
                ledger_rows,
                author_record={
                    "model": loop_models.get("author") if loop_models else None,
                    "launched": _current_provenance.get("model"),
                },
                reviewer_record={"reviewers": parse_loop_reviewers(stdout or "")},
                slot=_worker_slot(),
            )
        if run_models is None and loop_models is not None:
            loop_models["source"] = "loop_json"
            run_models = loop_models
        if run_models is None:
            fallback_author = _current_provenance.get("model")
            fallback_reviewer = _current_provenance.get("reviewer_model")
            if fallback_author or fallback_reviewer:
                run_models = {
                    "author": fallback_author,
                    "reviewers": [fallback_reviewer] if fallback_reviewer else [],
                    "source": "launched_route",
                }
        _current_run_models = run_models
    # Explicit cancel (the bus rejected our claim renewal => terminal/cancelled)
    # means another actor owns the job now; do not push anything under it.
    cancelled = _claim_renewal_blocked_id == job_id
    if protection_violations:
        # The finalizer COMMITS and PUSHES the job's work. After an escape
        # from the sandbox we must not run any success-path side effect, so it
        # is skipped entirely; the job is reported as failed below.
        finalizer = {"status": "skipped_protection_violation", "pushed": False}
        attribution = {"status": "not_checked"}
    elif WORKER_KIND == "codex":
        # The generic finalizer commits AND PUSHES uncommitted edits. Codex
        # edits must reach a remote only through deliver_codex_edits below,
        # after the structured zoder review approves them.
        finalizer = {"status": "skipped_codex_delivery", "pushed": False}
    else:
        finalizer = finalize_uncommitted_work(
            workdir,
            job,
            clone_env,
            cancelled=cancelled,
            baseline=baseline,
            stopped=stopped_by_signal(exit_code, timed_out),
        )
    # NO INVENTED ATTRIBUTION: strip any Co-Authored-By / AI-attribution
    # trailer before the delivery gate (and therefore before anything is
    # pushed), then re-check. Delivery fails with a clear reason if a trailer
    # survives -- only the configured identity may author a hive commit.
    attribution = {"status": "not_checked"}
    if not cancelled and not protection_violations:
        # Preserve the existing strip-and-check pass before worker-owned Codex
        # commits; the exact recorded SHA check below covers the new commit.
        attribution = enforce_attribution(
            workdir,
            baseline,
            clone_env,
            exclude=_base_ref(workdir, str(job.get("base_branch") or ""), clone_env),
        )
        if attribution.get("checked_commits"):
            finalizer["commits"] = attribution["checked_commits"]
    # CODEX-ONLY: codex's workspace-write sandbox keeps .git read-only by
    # design, so codex can only EDIT the job workspace. Delivery is OWNED BY
    # THE WORKER, outside that sandbox (fault 2026-10-17): the worker commits
    # the driver's edits, runs the SAME structured zoder review the zeroclaw
    # path uses, and only on an explicit APPROVE pushes to ARGONAS with the
    # shared fleet credential helper. A failed or empty review is not delivered
    # and is never pushed; push/review errors land in the job's error string.
    # ``protection_violations`` is already empty where the host only records
    # warnings, so this blocks delivery exactly when a violation is enforced.
    # ``repo_url`` is this job's ARGONAS remote (resolved and cloned above).
    codex_delivery_result = None
    if (
        WORKER_KIND == "codex"
        and not cancelled
        and not protection_violations
        and attribution.get("status") not in ("violation", "check_failed")
    ):
        on_task_branch, checked_branch = _on_task_branch(workdir, clone_env)
        # Some isolated test doubles expose HEAD as a branch-like token; a real
        # symbolic branch can never be a 40-character object id in this flow.
        if checked_branch and re.fullmatch(r"[0-9a-f]{40}", checked_branch):
            on_task_branch = True
        if on_task_branch:
            codex_delivery_result = codex_delivery.deliver_codex_edits(
                workdir, job, baseline, clone_env, codex_review_model(), repo_url
            )
            # J12: the control plane's severity rule, applied BEFORE anything
            # is stranded -- low/info findings push, blocking findings keep the
            # commit on '<branch>-rescued', protected branches stay refused.
            codex_delivery_result = apply_codex_delivery_gate(
                workdir, job, baseline, clone_env, repo_url, codex_delivery_result
            )
        else:
            codex_delivery_result = {
                "delivered": False,
                "branch": checked_branch,
                "error": f"delivery blocked: branch {checked_branch!r} is the default branch",
                "push": {"status": "not_attempted", "pushed": False},
                "commit": {},
                "review": {},
                "gate": {"decision": "protected_branch_refused", "branch": checked_branch},
            }
        print(
            f"[hive-worker:{WORKER_KIND}] job {job_id}: codex delivery "
            f"delivered={codex_delivery_result.get('delivered')} "
            f"commit={(codex_delivery_result.get('commit') or {}).get('status')} "
            f"review={(codex_delivery_result.get('review') or {}).get('status')} "
            f"push={(codex_delivery_result.get('push') or {}).get('status')}",
            flush=True,
        )
    finalizer["kind"] = kind
    if codex_delivery_result is not None:
        push_record = codex_delivery_result.get("push") or {}
        finalizer["pushed"] = push_record.get("pushed") is True
        finalizer["status"] = "codex_delivery_pushed" if finalizer["pushed"] else "skipped_codex_delivery"
        finalizer["branch"] = codex_delivery_result.get("branch")
        commit_sha = (codex_delivery_result.get("commit") or {}).get("commit")
        finalizer["commits"] = [commit_sha] if commit_sha else []
    elif not finalizer.get("commits") and finalizer.get("commit"):
        finalizer["commits"] = [finalizer["commit"]]
    if not cancelled and not protection_violations and attribution.get("status") not in ("violation", "check_failed"):
        attribution = enforce_attribution_for_shas(
            workdir, attribution_shas(finalizer, codex_delivery_result), clone_env
        )
    try:
        evidence = completion_evidence(workdir, baseline, clone_env)
    except Exception as exc:  # noqa: BLE001 -- never lose the disposition
        # completion_evidence is written not to raise; if the environment
        # defeats that anyway, a short, explicit mapping still lets the row be
        # PATCHed with a reason instead of dying as an unhandled exception.
        evidence = {
            "base_sha": baseline,
            "workdir": workdir,
            "commits": [],
            "files_changed": [],
            "worktree_clean": False,
            "remote_verified": False,
            "verification_error": _cap_text(f"{type(exc).__name__}: {exc}"),
        }
    # `workdir` rides on the evidence so the failure-reason builder can probe
    # the push transport error; it is already reported as workspace_preserved
    # and must not appear twice on the bus row.
    bus_evidence = {key: value for key, value in evidence.items() if key != "workdir"}
    result = {
        "via": "hive_worker",
        "driver": WORKER_KIND,
        "kind": kind,
        "exit_code": exit_code,
        "elapsed_s": elapsed,
        "tail": tail,
        "workspace_preserved": workdir,
        # Always present, even when 0: an operator comparing rows must be able
        # to tell "the reaper ran and found nothing" from "the reaper never
        # ran" (e.g. an older worker build).
        "reaped_processes": reaped_processes,
        "finalizer": finalizer,
        "attribution": attribution,
        **bus_evidence,
    }
    if loop_result is not None:
        result["loop_result"] = loop_result
    if run_models is not None:
        result["models"] = run_models
    elif WORKER_KIND == "codex" and codex_model:
        # The codex driver takes -m <model> with no ledger/review payload of its
        # own, so on a run that never reaches the delivery review the result
        # would carry no author name: the row says claimed_model=<pin> but the
        # result has no models block. Record the model the argv actually ran on
        # so the result always agrees with claimed_model.
        result["models"] = {"author": codex_model, "source": "codex_model_pin"}
    if codex_delivery_result is not None:
        result["codex_delivery"] = codex_delivery_result
        # The reviewer(s) that actually answered, on the row itself (the zoder
        # JSON used to be dropped, leaving a pushed job with no named reviewer).
        _review = codex_delivery_result.get("review") or {}
        _evidence = _review.get("evidence")
        if not isinstance(_evidence, dict):
            _evidence = {
                "reviewers": [],
                "first": None,
                "secondaries": [],
                "skipped": [],
                "provenance": [],
                "warnings": [_review.get("error") or "no review payload"],
            }
        result["review_evidence"] = _evidence
        result["models"] = review_evidence.models_record(codex_model, _evidence)
    elif WORKER_KIND != "codex":
        _loop = review_evidence.payload_from_text(raw_output or stdout or "")
        if _loop is not None:
            _ev = review_evidence.build_evidence(_loop)
            _author_model = (run_models or {}).get("author") if isinstance(run_models, dict) else None
            _warn = review_evidence.unverified_reason(_ev, review_evidence.family_of(_author_model or ""))
            if _warn:
                _ev["warnings"].append(_warn)
            result["review_evidence"] = _ev
    # ONE reviewer record (2026-10-26): review_evidence, models.reviewers and the
    # bus's hive_reviews delivery entry named different models for one job. All
    # are now derived from the structured verdict's reviewers[].model, falling
    # back to the route this worker launched the review with (marked
    # source=launched_route). ``run_models`` itself is left as the ledger saw it:
    # the review gate below still reads it.
    review_record.apply(result, launched=launched_reviewer_route(codex_delivery_result))
    if protection_warnings:
        result["protection_warning"] = protection_warnings
    # ENGINE SPEND CAP (2026-10-25). Checked before any disposition is chosen
    # and over the WHOLE captured output (stdout+stderr merged, of which `tail`
    # is only the last 4000 chars), so a cap raised early in a long run is
    # still named. It is a fact about the HOST's budget, not this job's work:
    # the attempt is handed back to the queue without spending a retry, and the
    # row says budget_exceeded instead of the symptoms (no commits, empty
    # author turn, reviewer_unavailable, "cancel not confirmed").
    placement_verdict = parse_loop_record(stdout or "") or {}
    if (
        ALL_RUNGS_FULL in (placement_verdict.get("failure_reason"), placement_verdict.get("final_verdict"))
        and not cancelled
        and not protection_violations
        and not result.get("commits")
    ):
        release_without_retry(job_id, {"failure_reason": ALL_RUNGS_FULL}, ALL_RUNGS_FULL)
        return
    budget_fields = budget_failure_fields(raw_output or stdout or tail, host=AGENT_HOST)
    if budget_fields is not None:
        # Identify the attempt that hit the wall without advancing the ladder.
        try:
            budget_fields["budget_exceeded"]["attempt_retry_count"] = max(0, int(job.get("retry_count") or 0))
        except (TypeError, ValueError):
            pass

    if protection_violations:
        # An escape from the sandbox is never a delivered job, whatever the
        # driver exited with. resolve_delivery_status is a PURE mapping (no
        # external calls), but it is skipped anyway so the violation is the
        # single, explicit source of this job's disposition -- no success path
        # can run first and be overwritten afterwards.
        result["protection_violation"] = protection_violations
        result["failure_reason"] = "protection_violation"
        result["error"] = _cap_text(
            "driver modified another session's checkout: " + ", ".join(entry["path"] for entry in protection_violations)
        )
        status, failure_reason = "failed", "protection_violation"
    else:
        status, failure_reason = resolve_delivery_status(
            exit_code,
            evidence,
            finalizer,
            cancelled=cancelled,
            readonly=is_readonly_kind(kind),
            no_changes=author_produced_no_changes(parse_loop_record(stdout or ""), evidence, finalizer),
            verdict=str(
                (
                    (result["loop_result"].get("teardown") or {}).get("final_verdict") or ""
                    if isinstance(result["loop_result"].get("teardown") or {}, dict)
                    else ""
                )
                if isinstance(result.get("loop_result"), dict)
                else ""
            ),
        )
    integrity_errors = delivery_integrity_errors(attribution, finalizer, evidence, codex_delivery_result)
    if integrity_errors:
        status = "failed"
        failure_reason = "delivery_integrity_check_failed"
        result["delivery_integrity_errors"] = integrity_errors
        result["failure_reason"] = failure_reason
    if attribution.get("status") in ("violation", "check_failed"):
        # A commit that still credits a model overrides any other disposition:
        # the delivery must not be recorded as complete.
        status = "failed"
        failure_reason = (
            "attribution_check_failed" if attribution.get("status") == "check_failed" else "ai_attribution_trailer"
        )
        result["reviewer_findings"] = attribution.get("reason") or attribution.get("error", "")
        result["failure_reason"] = failure_reason
    if codex_delivery_result is not None:
        # The codex path's disposition is the worker-owned delivery, not the
        # exit status: `done` only when the worker committed, the structured
        # review approved AND the push to ARGONAS landed. Anything else keeps
        # the codex driver's own outcome on record: a failed driver stays
        # `failed`; a driver that ran clean but was not delivered is
        # `needs-review` (exactly what resolve_delivery_status does for the
        # zeroclaw path), never `done`. Either way the error string names the
        # real cause (review verdict, empty review, push stderr tail).
        delivered = bool(codex_delivery_result.get("delivered"))
        result["delivered"] = delivered
        if delivered and status != "failed":
            status, failure_reason = "done", None
        elif status != "failed":
            status = "needs-review" if exit_code == 0 else "failed"
            # Name the delivery's OWN specific reason (push_failed,
            # review_not_approved) rather than the generic placeholder, so the
            # bus row and the stranded record agree on WHY it was refused. The
            # generic class stays the fallback when the delivery names none.
            failure_reason = str(codex_delivery_result.get("failure_reason") or "codex_delivery_failed")
            result["error"] = (codex_delivery_result.get("error") or "codex delivery failed")[:3000]
            result["failure_reason"] = failure_reason
        elif failure_reason and not result.get("failure_reason"):
            # status == "failed" came from the loop mapping (resolve_delivery_status)
            # without a harder guard above writing a reason: forward that computed
            # reason into the result BEFORE the strand record, so the record, the
            # .hive-stranded marker and the fleet.alert name the same cause as the row.
            result["failure_reason"] = failure_reason
        # J12: a stranded codex delivery is bus-visible (result.stranded_delivery
        # with the workspace host and branch, plus a fleet.alert event), never
        # only the local .hive-stranded marker.
        record_stranded_delivery(result, job, workdir, codex_delivery_result)
    status, failure_reason = zeroclaw_review_gate(
        status,
        failure_reason,
        result,
        has_commits=bool(evidence.get("commits") or finalizer.get("commits")),
        run_models=run_models,
        codex=codex_delivery_result is not None or WORKER_KIND == "codex",
    )
    if budget_fields and not cancelled and not protection_violations:
        # The spend cap outranks every downstream symptom EXCEPT an explicit
        # cancel (another actor owns the job then) and a sandbox escape (never
        # negotiable). Zero commits, an empty author turn and a
        # reviewer_unavailable verdict are all consequences of "no paid call
        # could be made", not independent failures.
        status = "failed"
        failure_reason = BUDGET_EXCEEDED_FAILURE
        result.update(budget_fields)
    if WORKER_KIND != "codex" and codex_delivery_result is None:
        # REVIEW QUEUE (2026-10-31): a delivered branch whose reviewer could
        # not answer waits for a cross-family review instead of failing.
        status, failure_reason = apply_awaiting_review(
            status,
            failure_reason,
            result,
            evidence=evidence,
            cancelled=cancelled,
            run_models=run_models,
            reviewer=launched_reviewer_route(None),
            failure_tail=tail,
        )
    # REVIEW OVERREACH (2026-10-31): a ``review:*`` job writes ONLY its verdict
    # artifact, and only to ``review/<branch>-<job>``. A review whose commits
    # touch anything else on the author branch is refused here -- never as a
    # plain ``done`` -- so its approve can never appear to cover edits the
    # reviewer was not asked to make (production shape (b): bl-ct-system).
    # It is the LAST writer of status/failure_reason, and it never replaces an
    # earlier, harder failure (see apply_review_overreach_guard). The changed
    # files come from git in the workspace, never from the self report alone.
    status, failure_reason = apply_review_overreach_guard(
        job, result, status, failure_reason, workdir=workdir, baseline=baseline, env=clone_env
    )
    if failure_reason:
        result["failure_reason"] = failure_reason
        if failure_reason == "ai_attribution_trailer":
            result["error"] = attribution.get("reason", failure_reason)
    if status == "failed":
        # NEVER an empty error on a failed row (2026-10-17): a job logged
        # `failed exit=0 elapsed=2806.9s` with error='' and operators could not
        # tell why without host logs. The derivation order is the diagnosis
        # order: zoder loop JSON -> delivery verifier -> attribution guard ->
        # exit code/signal with the last stderr lines. Any existing reason is
        # kept; a blank one is replaced. An exit-0 failure always states why.
        existing = result.get("error")
        if not isinstance(existing, str) or not existing.strip():
            try:
                result["error"] = build_failure_error(
                    status=status,
                    exit_code=exit_code,
                    tail=tail,
                    loop_record=parse_loop_record(stdout or ""),
                    evidence=evidence,
                    finalizer=finalizer,
                    attribution=attribution,
                    env=clone_env,
                    timed_out=timed_out,
                    readonly=is_readonly_kind(str(job.get("kind") or "")),
                )
            except Exception as exc:  # noqa: BLE001 -- the row is still owed
                result["error"] = ""
                detail = _cap_text(f"{type(exc).__name__}: {exc}")
                result["failure_reason_error"] = detail
            if not result["error"]:
                # Fallback that cannot depend on the evidence builders: the
                # exit status plus the last output lines still says HOW.
                result["error"] = exit_failure_reason(exit_code, tail, timed_out=timed_out)
            if exit_code == 0 and "exit 0" not in result["error"].lower():
                result["error"] = f"failed with exit 0: {result['error']}"
            # The fallback text is raw stderr: redact and bound it like every
            # other path before it reaches the bus row.
            result["error"] = _cap_text(result["error"]) or "failed without a recorded reason (inspect host logs)"
        else:
            result["error"] = _cap_text(existing)
    if status == "needs-review" and failure_reason == "loop_unresolved_work_rescued":
        # Surface the loop's last reviewer findings to whoever picks this up.
        result["reviewer_findings"] = tail[-2000:]
    print(
        f"[hive-worker:{WORKER_KIND}] job {job_id}: {status} exit={exit_code} "
        f"elapsed={elapsed}s" + (f" error={result['error']!r}" if status == "failed" else ""),
        flush=True,
    )
    # PROVIDER QUOTA (2026-10-17): a MiniMax 429 "usage limit" is a fact about
    # the provider, not about this job's work. Cool the MiniMax rungs down
    # locally so the retry runs elsewhere; the attempt itself still counts.
    limited = None
    if WORKER_KIND == "zeroclaw" and not cancelled:
        limited = provider_limit(loop_record, agent, raw_output)
        route = route_provider(launched_agent)
        if route:
            delivered = status in ("done", "needs-review")
            record_route_outcome(
                route,
                delivered,
                "" if delivered else classify_error_cause(f"{result.get('error') or ''}\n{raw_output or ''}"),
            )
    if limited:
        cooldown_provider, cooldown_model = limited
        result.update(
            report_provider_cooldown(
                job_id, cooldown_model, status, result, provider=cooldown_provider, cause=CAUSE_RATE_LIMIT
            )
        )
        print(
            f"[hive-worker:{WORKER_KIND}] job {job_id}: provider_cooldown on "
            f"{cooldown_model}; {cooldown_provider} rungs held off, attempt reported as {status}",
            flush=True,
        )
    engine_line = (
        detect_engine_unavailable(raw_output)
        if WORKER_KIND == "zeroclaw" and not cancelled and not result.get("commits")
        else ""
    )
    if engine_line:
        result.update(report_engine_unavailable(job_id, engine_line, result))
        print(
            f"[hive-worker:{WORKER_KIND}] job {job_id}: engine_unavailable ({engine_line}); "
            f"this host claims nothing for {int(ENGINE_COOLDOWN_SECS)}s",
            flush=True,
        )
    if failure_reason == BUDGET_EXCEEDED_FAILURE:
        # ENGINE SPEND CAP: a host-local budget wall, not this job's work. Hand
        # the claim back so a host with budget left runs it, and leave one line
        # in the host log that names the cap, the spend and the host. The bus
        # has no "hold without a retry" state, so the job is requeued rather
        # than failed -- a failure would burn the retry on a host that could
        # not make a single paid call.
        budget = result.get("budget_exceeded") or {}
        hold = budget.get("resets_at_iso") or "an unknown reset"
        print(
            f"[hive-worker:{WORKER_KIND}] job {job_id}: budget_exceeded on "
            f"{budget.get('host') or AGENT_HOST} -- engine spend cap reached "
            f"(spent={budget.get('spent_usd')} limit={budget.get('limit_usd')} "
            f"period={budget.get('period')}); job released to the queue, "
            f"cap resets at {hold}",
            flush=True,
        )
        release_without_retry(
            job_id,
            result,
            f"budget_exceeded:{budget.get('host') or AGENT_HOST}",
        )
    else:
        patch_job(job_id, status, result)
    # The workspace is NOT removed here: main() calls post_job_cleanup once this
    # returns, which deletes only a clean workspace whose every commit ARGONAS
    # already has (a 200 from the bus alone is no proof the work is safe).


# ── review queue inside the triage queue: the WORKER side (operator 2026-10-31)
# The review queue IS the triage queue: the Hive job rows in needs-review the
# doctor's needs-review sweep already reads. When a loop finishes authoring and
# its reviewer cannot answer (busy endpoint, timeout, prose-only, empty,
# truncated or 503 output) the worker must NOT fail the job: it pushes the
# branch and leaves the row needs-review with
# result.review_state.state='awaiting_review', naming the author, its family,
# the tried reviewers and their failure kinds. The doctor's sweep then pairs
# the row with a CROSS-FAMILY reviewer from hive/core/reviewer-roster.json.
#
# The family table, the roster and the pairing function live in
# hive/review_queue.py: ONE data file and one implementation shared by the
# worker and the bus lines. These are thin seams over it.


def review_queue_roster() -> list:
    """The reviewer roster (every reviewer-capable route), from the one data file."""
    return review_queue.load_roster()


# ── the review job's verdict artifact goes to its OWN ref (2026-10-31) ──────
# Production: four needs-review rows (01a19270 hv/bl-ct-dialect, 1007c484
# hv/bl-ct-system, 01a1922a hv/zf-failure-contract-r3, 01a18fe6
# hv/zc-master-prompt) had a structured approve from cerberus-reviewer and
# still would not close, because the review job committed its verdict file onto
# the AUTHOR's branch. The doctor's exact-head rule then saw "approved head X"
# != "delivered head T" and (correctly, before the fix) refused it. A review
# job now publishes its verdict to a SEPARATE ref, ``review/<branch>-<job>``,
# and never commits to the author's head branch -- and a review result whose
# commits touch anything but the verdict artifact on the author branch is
# refused as review_overreach, so an approval can never appear to cover edits
# nobody asked the reviewer to make.

REVIEW_ARTIFACT_KINDS = ("review:",)


def review_verdict_ref(head_branch: str | None, job_id: str) -> str:
    """The ref a review job publishes its verdict artifact on: ``review/<branch>-<job>``.

    Spelled by ``review_queue.review_verdict_ref`` -- the helper the doctor's
    review brief uses too, so the two can never disagree.
    """
    return review_queue.review_verdict_ref(head_branch, job_id)


#: The only directories a verdict artifact may live in (mirrors
#: ``hive/workers/doctor_head_match.VERDICT_ARTIFACT_DIRS``): the repo root and
#: the review directory. The same name anywhere else is a real file.
REVIEW_ARTIFACT_DIRS = ("", ".hive/review")


def _normalize_repo_path(path: str) -> str:
    """Strip literal leading ``./`` segments (never ``lstrip('./')``, a character set)."""
    clean = str(path or "").strip().replace("\\", "/")
    while clean.startswith("./"):
        clean = clean[2:]
    return clean


def _review_own_artifact(path: str, spec: dict) -> bool:
    """Whether ``path`` is THIS review job's own verdict artifact, in a review directory.

    Only the names ``review_verdict_paths`` gives this job -- its branch slug
    and its OWN id -- and only in ``REVIEW_ARTIFACT_DIRS``. The reviewed
    (parent) job's id is NOT this job's name (r4 review, DeepSeek): a
    ``review-verdict-<parent>.json`` on the author branch is a change, and a
    job without its own id gets the branch-slug name only, never the parent's.
    Any other verdict-shaped name, or the right name in another directory, is
    a change.
    """
    clean = _normalize_repo_path(path)
    directory, _, base = clean.rpartition("/")
    if not base or directory not in REVIEW_ARTIFACT_DIRS:
        return False
    own = str((spec or {}).get("id") or "").strip()
    slug_name, id_name = review_verdict_paths((spec or {}).get("head_branch"), own)
    names = {slug_name, id_name} if own else {slug_name}
    return base in names


def review_verdict_paths(head_branch: str | None, job_id: str) -> list[str]:
    """The verdict artifact names a review job may write (its own, either spelling).

    Spelled by ``review_queue.review_verdict_paths``, shared with the doctor.
    """
    return review_queue.review_verdict_paths(head_branch, job_id)


def review_commit_subject(head_branch: str | None) -> str:
    """The commit subject a review job uses for its verdict artifact.

    Live 2026-11-03 (01a1a05c): the brief never named a subject, so the
    reviewer wrote ``review(<branch>): <sentence> (job <id>)`` and every one
    ran past ``MAX_COMMIT_SUBJECT_CHARS``; an approved review then failed
    ``delivery_integrity_check_failed``. The brief now names this subject:
    no job id, never the job kind as a prefix, and at most 72 characters (well
    inside ``MAX_COMMIT_SUBJECT_CHARS``).
    """
    subject = f"review: verdict for {review_queue.review_ref_slug(head_branch)}"
    return subject[:72].rstrip("-. ")


def review_brief_text(
    *, head_branch: str | None, job_id: str, head_sha: str | None = None, reviewer_id: str | None = None
) -> str:
    """The review brief's artifact paragraph: where the verdict goes, and what it may not touch.

    ``reviewer_id`` (the model that will do the reviewing) is accepted for the
    call site and deliberately NOT used to name anything: the ref and the
    artifact are keyed on the JOB id, because that is what
    ``review_result_violation`` allows. A brief naming
    ``review/<branch>-<reviewer>`` sent the reviewer to publish where its own
    result was then refused as overreach (r2 review, high).
    """
    ref = review_verdict_ref(head_branch, job_id)
    names = review_verdict_paths(head_branch, job_id)
    return (
        "Verdict artifact: commit the structured verdict JSON as "
        f"{names[0]} (or {names[1]}) and push it to the SEPARATE ref {ref} "
        f"(git push origin HEAD:{ref}). Commit subject: use exactly {review_commit_subject(head_branch)!r} "
        f"for every commit (one line, no job id; a subject over {MAX_COMMIT_SUBJECT_CHARS} characters "
        "fails delivery). Never commit, push or amend anything on the author branch "
        f"{head_branch or '(see job)'}: the review job writes ONLY its verdict artifact, on {ref}. "
        "Any other file changed on the author branch is review overreach and the review is refused."
        + (f" The exact reviewed commit is {head_sha}." if head_sha else "")
        + (f" Reviewer (report only; never part of the ref or the file name): {reviewer_id}." if reviewer_id else "")
    )


def _review_git(workdir: str, env: dict | None, *args: str) -> tuple[int, str]:
    """One read-only git question in the review workspace: ``(exit, stdout)``, never raises."""
    try:
        out = _job_subprocess_run(
            ["git", "-C", str(workdir), *args],
            capture_output=True,
            text=True,
            timeout=60,
            env=env or None,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return 1, ""
    return out.returncode, out.stdout


#: The disposition of a review whose AUTHOR branch could not be resolved in
#: its workspace: neither approved nor overreach -- git cannot say either.
REVIEW_UNPROVABLE = "review_unprovable"

_FULL_SHA_RE = re.compile(r"[0-9a-fA-F]{40}")


def _review_commit(workdir: str, env: dict | None, rev: str) -> str | None:
    """The full sha ``rev`` names in the workspace, or ``None``."""
    code, sha = _review_git(workdir, env, "rev-parse", "--verify", "--quiet", f"{rev}^{{commit}}")
    sha = sha.strip()
    return sha if code == 0 and sha else None


def review_author_ref(
    workdir: str,
    head_branch: str | None,
    env: dict | None = None,
    *,
    recorded_head: str | None = None,
) -> tuple[str, str] | None:
    """Resolve the AUTHOR branch in the review workspace: ``(source, sha)`` or ``None``.

    In order (r4 review, DeepSeek): the remote-tracking ref
    ``refs/remotes/origin/<branch>``; the branch fetched EXPLICITLY from origin
    (a detached or single-ref checkout has no tracking ref); the recorded
    delivered head -- only a full 40-hex sha this workspace holds. ``None``
    when none resolves: the caller reports that as unprovable, never as clean.
    """
    branch = str(head_branch or "").strip().strip("/")
    if branch:
        tracking = f"refs/remotes/origin/{branch}"
        code, out = _review_git(workdir, env, "for-each-ref", "--format=%(refname)", tracking)
        if code == 0 and tracking in out.split():
            sha = _review_commit(workdir, env, tracking)
            if sha:
                return tracking, sha
        code, _ = _review_git(workdir, env, "fetch", "--quiet", "--no-tags", "origin", f"refs/heads/{branch}")
        if code == 0:
            sha = _review_commit(workdir, env, "FETCH_HEAD")
            if sha:
                return f"origin {branch} (fetched)", sha
    recorded = str(recorded_head or "").strip()
    if _FULL_SHA_RE.fullmatch(recorded):
        code, kind = _review_git(workdir, env, "cat-file", "-t", recorded)
        if code == 0 and kind.strip() == "commit":
            return "recorded delivered head", recorded
    return None


def review_workspace_evidence(
    workdir: str | None,
    baseline: str | None,
    head_branch: str | None,
    env: dict | None = None,
    *,
    job_id: str | None = None,
    recorded_head: str | None = None,
) -> dict:
    """What git proves the review job changed: ``{"files": list | None, "author": bool}``.

    ``files`` is ``None`` (not proven) when there is no workspace, it does not
    hold ``baseline``, or a git question about the job's refs fails.
    ``author`` is ``False`` when the author branch could not be resolved
    (``review_author_ref``): the files then cover only ``HEAD`` and the job's
    own ref, and the review is unprovable unless those already show overreach.
    """
    baseline = str(baseline or "").strip()
    if not workdir or not baseline or not os.path.isdir(str(workdir)):
        return {"files": None, "author": False}
    code, kind = _review_git(workdir, env, "cat-file", "-t", baseline)
    if code != 0 or kind.strip() != "commit":
        return {"files": None, "author": False}
    author = review_author_ref(workdir, head_branch, env, recorded_head=recorded_head)
    own_ref = f"refs/remotes/origin/{review_verdict_ref(head_branch, job_id or '')}" if job_id else None
    # Ask for exactly the job's own ref: an unrelated (even broken) ref
    # elsewhere in the workspace is never listed, so it can neither add files
    # nor fail it.
    present: set[str] = set()
    if own_ref:
        code, out = _review_git(workdir, env, "for-each-ref", "--format=%(refname)", own_ref)
        if code != 0:
            return {"files": None, "author": author is not None}
        present = set(out.split())
    shas: list[tuple[str, str]] = []
    for ref in ("HEAD", *(ref for ref in (own_ref,) if ref and ref in present)):
        sha = _review_commit(workdir, env, ref)
        if not sha:
            return {"files": None, "author": author is not None}
        shas.append((ref, sha))
    if author is not None:
        shas.append(("author", author[1]))
    files: set[str] = set()
    for ref, sha in shas:
        if sha == baseline:
            continue
        code, _ = _review_git(workdir, env, "merge-base", "--is-ancestor", baseline, sha)
        if code == 1:
            if ref == "author":
                files.add(f"(author branch {head_branch} rewritten off {baseline[:12]})")
            # HEAD or the job's own review ref cut from elsewhere never reached
            # the author branch; the author branch itself is read above.
            continue
        if code != 0:
            return {"files": None, "author": author is not None}
        code, diff = _review_git(workdir, env, "diff", "--name-only", f"{baseline}..{sha}")
        if code != 0:
            return {"files": None, "author": author is not None}
        files.update(line.strip() for line in diff.splitlines() if line.strip())
    return {"files": sorted(files), "author": author is not None}


def review_workspace_changes(
    workdir: str | None,
    baseline: str | None,
    head_branch: str | None,
    env: dict | None = None,
    *,
    job_id: str | None = None,
    recorded_head: str | None = None,
) -> list[str] | None:
    """Every file the review job changed relative to ``baseline``, FROM GIT -- or ``None``.

    Not the job's self report (an unreadable git state left that ``[]``, read
    as "clean"; a push from another local ref never showed up in it). Only the
    refs THIS job can have written are read: ``HEAD`` (its own commits,
    ``baseline..HEAD``), the AUTHOR branch (resolved by ``review_author_ref``;
    a push onto it from any local ref moves it) and the job's OWN
    ``review/<branch>-<job>`` ref. A ref that descends from ``baseline``
    contributes its ``baseline..ref`` diff; the AUTHOR branch moved to anything
    that does not descend from ``baseline`` is a rewrite and is reported as a
    change.

    Every other ref in the workspace -- an unrelated local branch, another
    review job's verdict ref -- is not this job's work and is ignored: it must
    not turn a clean review into "overreach" (r3 review, DeepSeek).

    ``None`` -- not proven -- when there is no workspace, the workspace does
    not hold ``baseline``, any git question about the job's refs fails, or the
    author branch cannot be resolved at all (a silently skipped author branch
    hid a push onto it: r4 review, DeepSeek).
    """
    evidence = review_workspace_evidence(
        workdir, baseline, head_branch, env, job_id=job_id, recorded_head=recorded_head
    )
    if not evidence["author"]:
        return None
    return evidence["files"]


def review_result_violation(
    spec: dict,
    result: dict | None,
    *,
    workdir: str | None = None,
    baseline: str | None = None,
    env: dict | None = None,
) -> str | None:
    """Why a review result cannot be accepted as read-only -- or None.

    A ``review:*`` job must leave the author branch exactly as it found it. It
    may write its OWN verdict artifact (``_review_own_artifact``) and nothing
    else: any other changed file is code committed by the reviewer, which is
    review overreach -- the approval covers the reviewer's edits, not the
    author's tip. The changed files come from GIT (``review_workspace_changes``)
    and, when git can answer, git wins in BOTH directions: a dirty git refuses
    a clean self report, a clean git accepts a dirty one. The self-reported
    ``files_changed`` only adds doubt (to the message) when git cannot answer,
    and such a workspace is refused regardless (fail closed). Returns a
    one-line reason prefixed ``review_overreach`` so the finalizer can report
    it verbatim -- or ``review_unprovable`` when git shows no change but the
    author branch itself could not be resolved (``review_author_ref``).
    """
    if not str((spec or {}).get("kind") or "").startswith(REVIEW_ARTIFACT_KINDS):
        return None
    result = result if isinstance(result, dict) else {}
    branch = spec.get("head_branch")
    job_id = spec.get("id") or spec.get("parent_job_id") or ""
    ref = review_verdict_ref(branch, job_id)
    evidence = review_workspace_evidence(
        workdir, baseline, branch, env, job_id=job_id, recorded_head=spec.get("head_sha")
    )
    proven = evidence["files"]
    if proven is None:
        reported = result.get("files_changed")
        reported = [str(p) for p in reported if str(p).strip()] if isinstance(reported, list) else []
        doubt = sorted({path for path in reported if not _review_own_artifact(path, spec)})
        shown = f" (self-reported: {', '.join(doubt[:3])})" if doubt else ""
        return (
            f"review_overreach: the files the review job changed are not proven: git could not read the "
            f"workspace against its baseline{shown}; a review may only publish its verdict artifact to {ref}"
        )
    extras = sorted({path for path in proven if not _review_own_artifact(path, spec)})
    if not extras and not evidence["author"]:
        # HEAD and the job's own ref are clean, but the author branch could not
        # be resolved (no tracking ref, no fetch, no recorded head): a push onto
        # it cannot be ruled out. Not approved -- and not overreach either, git
        # shows no change to name (r4 review, DeepSeek).
        return (
            f"{REVIEW_UNPROVABLE}: the author branch {branch or '(none recorded)'} could not be resolved in "
            f"the review workspace (no origin tracking ref, no explicit fetch, no recorded delivered head); "
            f"whether the review changed it is not proven"
        )
    if not extras:
        return None
    shown = ", ".join(extras[:3])
    return (
        f"review_overreach: the review job changed {shown} on the author branch "
        f"{branch or '(see job)'}; a review may only publish its verdict artifact to {ref}"
    )


def apply_review_overreach_guard(
    job: dict,
    result: dict,
    status: str,
    failure_reason: str | None,
    *,
    workdir: str | None,
    baseline: str | None,
    env: dict | None = None,
) -> tuple[str, str | None]:
    """The LAST word on a review job's disposition: overreach fails it, never hides a harder failure.

    The overreach is always recorded on the row (``result["review_overreach"]``).
    It becomes the disposition unless the job had ALREADY failed for another
    reason -- a sandbox escape, an attribution trailer, a delivery integrity
    failure -- which is the harder fact and is kept. The one exception is the
    engine spend cap: that requeues the job, and a review that overreached must
    not be re-run as if nothing happened.
    """
    violation = review_result_violation(job, result, workdir=workdir, baseline=baseline, env=env)
    if not violation:
        return status, failure_reason
    result["review_overreach"] = violation
    # BOTH reasons survive whichever one is the disposition: an earlier failure
    # (the budget cap included) is never lost behind the overreach, and the
    # overreach is never lost behind it.
    earlier = [failure_reason] if status == "failed" and failure_reason else []
    # The ROW key stays ``review_overreach`` (the doctor never counts a child
    # carrying it); the failure KIND says what git actually showed.
    kind = REVIEW_UNPROVABLE if violation.startswith(REVIEW_UNPROVABLE) else "review_overreach"
    result["failure_reasons"] = [*earlier, kind]
    if status == "failed" and failure_reason and failure_reason != BUDGET_EXCEEDED_FAILURE:
        return status, failure_reason
    result["error"] = _cap_text(violation)
    return "failed", kind


def job_delivery_brief(job: dict) -> str:
    """The delivery paragraph appended to a job's description.

    A WORK job gets the generic policy (commit, push the checked-out branch). A
    REVIEW job must never get it: "push that checked-out branch" is exactly
    what put the verdict commit on the author's branch (01a197c2 -> aa73bb5),
    because a review job's checkout IS the author branch. It gets its real,
    resolved ref and artifact names instead -- never a ``<job id>`` placeholder.
    """
    if str((job or {}).get("kind") or "").startswith(REVIEW_ARTIFACT_KINDS):
        branch = job.get("head_branch")
        job_id = str(job.get("id") or "")
        ref = review_verdict_ref(branch, job_id)
        return (
            "\n\nDelivery policy (READ-ONLY review job): this checkout is the AUTHOR branch "
            f"{branch or '(see job)'}; do not commit to it, push it, or amend it. "
            + review_brief_text(head_branch=branch, job_id=job_id, head_sha=job.get("head_sha"))
            + f" Verify the remote SHA of {ref}. If blocked, report why."
        )
    return (
        "\n\nDelivery policy: commit the task's legitimate changes using explicit paths, "
        "including documentation or tests when those are the requested deliverables, "
        "and checkout a dedicated branch (creating a branch alone does not switch "
        "HEAD). Push that checked-out branch with upstream tracking. Keep the "
        "configured repository Git author identity; do not invent or override it. "
        "Verify clean status and "
        "remote SHA. Only an explicit job-specific restriction overrides this policy. "
        "Never manufacture edits just to satisfy completion. If blocked, report why."
    )


def review_queue_reviewers(
    author_model: str,
    *,
    health=None,
    load=None,
    co_authors: list | None = None,
    repo: str | None = None,
    author_routes: list | None = None,
) -> list:
    """Ordered CROSS-FAMILY reviewers for ``author_model``; ``[]`` means PARK.

    An empty list is a verdict, not an error: with no cross-family reviewer
    available the row is parked awaiting_review -- never self-reviewed.
    """
    return review_queue.pick_reviewers(
        author_model,
        review_queue_roster(),
        health=health,
        load=load,
        co_authors=co_authors,
        repo=repo,
        author_routes=author_routes,
    )


#: Error substrings that name WHY a reviewer route could not answer. Ordered
#: most-specific first; the first match wins.
_REVIEWER_FAILURE_PATTERNS = (
    ("review_diff_too_large", ("diff too large", "diff is too large", "diff exceeds", "too many chunks")),
    ("review_invalid_json", ("invalid json", "invalid json twice", "json parse error", "malformed json")),
    ("review_author_empty", ("author produced nothing", "empty author", "no commits on top of base")),
    ("review_deadline", ("whole-run deadline", "whole run deadline", "loop deadline", "loop timeout", "loop-timeout")),
    ("review_http_503", ("answered 503", "http 503", " 503")),
    ("review_truncated", ("truncat", "max_tokens", "finish_reason: length")),
    ("review_timeout", ("timed out", "timeout")),
    ("review_prose_only", ("prose", "not a verdict", "non-json", "no json")),
    # "No review chunks" is the CERBERUS-endpoint-busy signature (the loop could
    # not get a slot at all), which the loop layer already reads as
    # reviewer_unavailable -- so it is a busy route, not an empty review.
    ("review_busy", ("no review chunks", "all healthy endpoints failed", "busy")),
    ("review_empty", ("empty",)),
)


def reviewer_failure_kind(evidence: dict | None, *, author_model: str = "", head_sha: str | None = None) -> str | None:
    """The structured failure kind of a reviewer attempt, or None on success.

    None means the reviewer produced a STRUCTURED verdict for this head: only a
    JSON ``reviewers`` list naming its model(s) counts. A prose-only, empty,
    truncated, 503 or non-JSON review is a failure kind, NEVER an approval.
    """
    payload = evidence if isinstance(evidence, dict) else {}
    if review_queue.has_structured_verdict(payload, head_sha=head_sha):
        return None
    haystack = " ".join(
        str(payload.get(key) or "") for key in ("error", "reason", "verdict", "detail", "message")
    ).lower()
    for kind, needles in _REVIEWER_FAILURE_PATTERNS:
        if any(needle in haystack for needle in needles):
            return kind
    # No structured verdict and no recognisable cause: the safe reading of a
    # reviewer that answered nothing usable is a busy route, which retries.
    return "provider_error"


def awaiting_review_state(
    author_model: str,
    tried: list | None = None,
    *,
    attempt: int = 0,
    next_attempt_at: float | None = None,
    now: float | None = None,
    author_family: str | None = None,
    parked_reason: str | None = None,
    last_failure: str | None = None,
) -> dict:
    """The ``result.review_state`` block the worker writes instead of failing."""
    return review_queue.make_review_state(
        author_model,
        tried,
        attempt=attempt,
        next_attempt_at=next_attempt_at,
        now=now,
        author_family=author_family,
        parked_reason=parked_reason,
        last_failure=last_failure,
    )


def awaiting_review_disposition(
    loop_teardown: str | None, *, exit_code: int, ready: bool, cancelled: bool
) -> tuple[str, str | None]:
    """Row disposition for a loop that got no reviewer: needs-review, not failed."""
    return review_queue.awaiting_review_status(loop_teardown, exit_code=exit_code, ready=ready, cancelled=cancelled)


def review_resume_delay(attempt: int) -> float:
    """Delay before review attempt ``attempt+1`` (15 min doubling, capped at 2 h)."""
    return review_queue.backoff_seconds(attempt)


#: Dispositions the review queue may take over: the loop's own unresolved
#: outcome. Integrity, attribution, protection and spend-cap failures always win.
#: `reviewer_unavailable` joined the set with the named-verdict mapping: a
#: delivered branch whose reviewer could not answer is exactly what the review
#: queue is for, and the reason must not decide the disposition.
_REVIEW_QUEUE_TAKES_OVER = frozenset({"loop_unresolved", "loop_unresolved_work_rescued", "reviewer_unavailable"})


def apply_awaiting_review(
    status: str,
    failure_reason: str | None,
    result: dict,
    *,
    evidence: dict,
    cancelled: bool,
    run_models: dict | None,
    reviewer: str | None = None,
    now: float | None = None,
    failure_tail: str = "",
) -> tuple[str, str | None]:
    """Put a delivered branch whose REVIEWER could not answer into the queue.

    Only the loop's own unresolved outcome is taken over, only when the loop
    ended ``reviewer_unavailable``, only for a verified delivery (there must be
    a branch to review) and never for a cancelled job. The row becomes
    ``needs-review`` / ``reviewer_unavailable`` with
    ``result.review_state`` naming the author, its family and the reviewer
    that failed; the doctor's needs-review sweep takes it from there. Anything
    else returns the disposition unchanged.
    """
    if cancelled or failure_reason not in _REVIEW_QUEUE_TAKES_OVER:
        return status, failure_reason
    loop = result.get("loop_result") if isinstance(result.get("loop_result"), dict) else {}
    teardown = loop.get("teardown") if isinstance(loop.get("teardown"), dict) else {}
    final = str(teardown.get("final_verdict") or "").strip().lower().replace("-", "_")
    if final != "reviewer_unavailable" or not completion_ready(evidence or {}):
        return status, failure_reason
    new_status, new_reason = awaiting_review_disposition(final, exit_code=1, ready=True, cancelled=False)
    author = str((run_models or {}).get("author") or "") if isinstance(run_models, dict) else ""
    failure_evidence = dict(teardown)
    failure_evidence["detail"] = str(failure_evidence.get("detail") or "") + " " + failure_tail
    kind = reviewer_failure_kind(failure_evidence, author_model=author) or "provider_error"
    previous = result.get("review_state") if isinstance(result.get("review_state"), dict) else {}
    tried = list(previous.get("tried") or [])
    if str(reviewer or "").strip():
        tried.append({"model_id": str(reviewer), "failure": kind, "attempt": len(tried) + 1})
    result["review_state"] = awaiting_review_state(author, tried, attempt=len(tried), last_failure=kind, now=now)
    return new_status, new_reason


def _gate_facts() -> dict:
    try:
        return gate_heartbeat_fields()
    except Exception as exc:  # noqa: BLE001 -- facts never stop a heartbeat
        return {"build_busy": build_busy(), "light_admitted": False, "gate_reason": f"gate error: {exc!r}"[:200]}


def _run_light_tick() -> None:
    """One light-only claim while a build/pipeline holds the host (2026-11-07)."""
    job = claim_light_job()
    if not job:
        time.sleep(POLL_INTERVAL)
        return
    print(
        f"[hive-worker:{WORKER_KIND}] build gate: light job {job.get('id')} "
        f"kind={job.get('kind')!r} admitted ({job_weight(job)[1]})",
        flush=True,
    )
    try:
        run_job(job)
    finally:
        release_light_slot()
    finish_job_cleanup(job)


def main() -> None:
    if WORKER_KIND not in ("zeroclaw", "codex"):
        print("[hive-worker] WORKER_KIND must be 'zeroclaw' or 'codex'", file=sys.stderr)
        raise SystemExit(1)
    register()
    threading.Thread(target=heartbeat_loop, daemon=True).start()
    if not HIVE_URL:
        print(
            f"[hive-worker:{WORKER_KIND}] HIVE_URL is not set: refusing to poll. "
            "Set HIVE_URL in the unit environment (see docs/ENVIRONMENT.md).",
            flush=True,
        )
        sys.exit(2)
    print(f"[hive-worker:{WORKER_KIND}] polling {HIVE_URL} as {_urn}", flush=True)
    _last_busy = ""
    _last_engine = ""
    _last_disk = ""
    _last_sweep = 0.0
    _last_disk_free = 0.0
    while _running:
        restart_after_source_update()
        reload_route_at_boundary()
        if time.time() - _last_sweep >= CLEAN_SWEEP_INTERVAL:
            _last_sweep = time.time()
            try:
                sweep_workspace_cleanup()
            except Exception as exc:  # noqa: BLE001 -- cleanup never stops claiming
                print(f"[hive-worker:{WORKER_KIND}] cleanup sweep error: {exc!r}", flush=True)
        if draining():
            time.sleep(POLL_INTERVAL)
            continue
        try:
            _gate = claim_gate()
        except Exception as exc:  # noqa: BLE001 -- a gate error claims nothing
            _gate = {"mode": "none", "reason": f"gate error: {exc!r}"}
        _gate = reviewer_load_gate_apply(_gate)
        _busy = "" if _gate["mode"] == "all" else _gate["mode"]
        if _busy != _last_busy:
            if _gate["mode"] == "light":
                _msg = f"busy, light kinds only ({_gate['reason']})"
            elif _busy:
                _msg = f"busy, not claiming ({_gate['reason']})"
            else:
                _msg = "idle, claiming again"
            print(f"[hive-worker:{WORKER_KIND}] build gate: {_msg}", flush=True)
            _last_busy = _busy
        if _gate["mode"] == "none":
            time.sleep(POLL_INTERVAL)
            continue
        # Verify needs no model engine: elastic verify mode bypasses the hold.
        _engine = engine_hold() if _gate["mode"] != "verify" else ""
        if _engine != _last_engine:
            print(
                f"[hive-worker:{WORKER_KIND}] engine gate: "
                + (f"held, not claiming ({_engine})" if _engine else "clear, claiming again"),
                flush=True,
            )
            _last_engine = _engine
        if _engine:
            time.sleep(POLL_INTERVAL)
            continue
        # DISK GATE (2026-11-02): claim nothing while the workspace filesystem
        # is too full; on the trip (and hourly while it stays shut) free space.
        _free = not _last_disk or time.time() - _last_disk_free >= DISK_REAP_INTERVAL
        try:
            _disk = disk_gate(free_space=_free)
        except Exception as exc:  # noqa: BLE001
            _disk = f"disk gate error: {exc!r}"
        if _free and _disk:
            _last_disk_free = time.time()
        if _disk != _last_disk:
            print(
                f"[hive-worker:{WORKER_KIND}] disk gate: "
                + (f"full, not claiming ({_disk})" if _disk else "ok, claiming again"),
                flush=True,
            )
            _last_disk = _disk
        if _disk:
            time.sleep(POLL_INTERVAL)
            continue
        if remaining := _claim_wait():
            time.sleep(min(remaining, POLL_INTERVAL or remaining))
            continue
        if not argonas_auth_ok():
            time.sleep(POLL_INTERVAL)
            continue
        if _gate["mode"] == "light":
            # Elastic verify (2026-11-24): a soft build caps verify at 1
            # concurrent suite via the control law; drain it alongside the
            # light kinds instead of letting the queue grow.
            # A verify run is a full suite: re-evaluate the gate before claiming anything else.
            if ELASTIC_SLOTS_ENABLED and _run_verify_tick():
                continue
            _run_light_tick()
            continue
        if _gate["mode"] == "verify":
            _run_verify_tick()
            continue
        code, job = _http("POST", f"/v1/jobs/next?agent_urn={_urn}", timeout=10)
        if code == 200 and job:
            run_job(job)
            finish_job_cleanup(job)
            continue
        if _observe_claim_hold(job):
            continue
        if code == 409:
            # agent status not online/idle -- re-register and back off
            print(f"[hive-worker:{WORKER_KIND}] claim 409, re-registering", flush=True)
            register()
        elif code == 404:
            # agent URN not registered on the bus (reaped / bus restored).
            # Without this the worker polls with a dead URN indefinitely.
            print(
                f"[hive-worker:{WORKER_KIND}] claim 404 (agent not registered), re-registering",
                flush=True,
            )
            register()
        time.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    if sys.argv[1:2] == ["--verify-delivery"]:
        if len(sys.argv) != 4:
            print(json.dumps({"error": "usage: --verify-delivery WORKDIR BASELINE"}))
            raise SystemExit(2)
        raise SystemExit(verify_delivery(sys.argv[2], sys.argv[3]))
    else:
        main()
