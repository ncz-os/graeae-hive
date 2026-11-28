"""``python3 -m hive.engine selftest``: the engine image's build smoke and the worker's post-deploy check.

PRODUCT-RELEASE-PLAN-20261111 2.3: sign and validate a fixture envelope, check the tools the
pipeline shells out to, and read the verification table. Every check runs offline and writes
nothing: the signing key is ephemeral (random bytes held in memory, never a file), so the
selftest proves the signer and the verifier agree without touching the host key.

The reviewer model runs outside the engine container and reaches it over MCP, so a missing
``zoder`` is reported, never a failure; ``git`` is required (every step reads the workspace
with it).
"""

from __future__ import annotations

import copy
import importlib
import secrets
import shutil
import subprocess
from typing import Any

from hive.engine import ENGINE_VERSION
from hive.engine import envelope as env_mod

#: The engine modules a job imports; a missing one is a broken image.
MODULES = (
    "hive.engine.envelope",
    "hive.engine.gitfacts",
    "hive.engine.review",
    "hive.engine.delivery",
    "hive.engine.verdict",
    "hive.engine.outcomes",
    "hive.engine.mcp_server",
    "hive.engine.container",
)

HEAD = "0123456789abcdef0123456789abcdef01234567"


def _check(name: str, ok: bool, detail: str = "", *, required: bool = True) -> dict[str, Any]:
    return {"name": name, "ok": bool(ok), "required": required, "detail": str(detail)[:300]}


def check_imports() -> dict[str, Any]:
    missing = []
    for name in MODULES:
        try:
            importlib.import_module(name)
        except Exception as exc:  # noqa: BLE001 - every import failure is reported, not raised
            missing.append(f"{name}: {type(exc).__name__}: {exc}")
    return _check("imports", not missing, "; ".join(missing) or f"{len(MODULES)} modules")


def check_envelope() -> dict[str, Any]:
    """Sign a fixture envelope with an ephemeral key; it must validate, and every tamper must not."""
    key = secrets.token_bytes(32)
    envelope = env_mod.new_envelope(job_id="selftest", repo="selftest", host="selftest", command="selftest", key_id="")
    envelope["head_sha"] = HEAD
    env_mod.set_section(envelope, "diff_stats", {"files": 0})
    env_mod.set_outcome(envelope, "done", "selftest")
    env_mod.attach_hmac(envelope, key)
    try:
        env_mod.validate(envelope, key, expect_head=HEAD)
    except env_mod.EnvelopeError as exc:
        return _check("envelope", False, f"a fresh envelope did not validate: {exc}")
    tampers = {
        "a changed section": lambda e: e["sections"]["diff_stats"].update(files=1),
        "another key": None,
        "another head": None,
    }
    refused = []
    for what, change in tampers.items():
        forged = copy.deepcopy(envelope)
        try:
            if change is not None:
                change(forged)
                env_mod.validate(forged, key)
            elif what == "another key":
                env_mod.validate(forged, secrets.token_bytes(32))
            else:
                env_mod.validate(forged, key, expect_head="f" * 40)
        except env_mod.EnvelopeError:
            refused.append(what)
    accepted = sorted(set(tampers) - set(refused))
    if accepted:
        return _check("envelope", False, f"tampered envelopes validated: {accepted}")
    return _check("envelope", True, f"{env_mod.SCHEMA_VERSION} signed, validated, {len(refused)} tampers refused")


def check_git() -> dict[str, Any]:
    path = shutil.which("git")
    if not path:
        return _check("git", False, "git is not on PATH")
    try:
        out = subprocess.run([path, "--version"], capture_output=True, text=True, timeout=30, check=False)
    except (OSError, subprocess.SubprocessError) as exc:
        return _check("git", False, f"{type(exc).__name__}: {exc}")
    return _check("git", out.returncode == 0, (out.stdout or out.stderr).strip())


def check_verification_table() -> dict[str, Any]:
    """The verification-kind table the delivery and verify gates read (``hive/core/verification.json``)."""
    try:
        from hive.core import verification

        table = verification.load()
    except Exception as exc:  # noqa: BLE001 - an unreadable table is the failure being reported
        return _check("verification_table", False, f"{type(exc).__name__}: {exc}")
    if not isinstance(table, dict):
        return _check("verification_table", False, f"the table is a {type(table).__name__}, not a mapping")
    return _check("verification_table", True, f"{len(table)} repos declared")


def check_zoder() -> dict[str, Any]:
    path = shutil.which("zoder")
    return _check("zoder", True, path or "absent (the reviewer runs outside the container)", required=False)


def run() -> dict[str, Any]:
    checks = [check_imports(), check_envelope(), check_git(), check_verification_table(), check_zoder()]
    ok = all(c["ok"] for c in checks if c["required"])
    return {"selftest": "ok" if ok else "failed", "engine_version": ENGINE_VERSION, "checks": checks}
