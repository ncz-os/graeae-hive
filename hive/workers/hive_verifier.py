#!/usr/bin/env python3
"""GRAEAE Hive -- the deterministic verifier agent (no LLM).

The doctor's GATES (merged-tree suite + import preflight for one exact tip)
used to come from a ``verify:build:zeroclaw`` job run by an LLM agent through
the zeroclaw worker. The agent never emitted the final JSON line and the
worker never lifted it into the result, so no gate record was ever written
(live 2026-11-01: every sweep logged "gates pending"). An LLM must not be the
source of an objective gate. This agent is.

Protocol (mirrors deploy/hive_worker.py):

* ``POST /v1/agents/register`` as runtime/kind ``verifier``; the bus URN it
  returns is used for every later call. A 404 heartbeat or a 409 claim (agent
  reaped / not online) re-registers.
* ``POST /v1/agents/heartbeat`` every ``HEARTBEAT_INTERVAL`` seconds, plus a
  same-status ``PATCH /v1/jobs/{id} {status: claimed, claimed_by}`` that renews
  the running job's lease (an agent heartbeat does not).
* Claiming: ``POST /v1/jobs/next`` hands an agent ANY job it is eligible for,
  including every ``eligible_kinds: null`` / ``["*"]`` row -- the verifier
  would take (and have to release, spending retries) ordinary work. So it lists
  ``GET /v1/jobs?status=queued`` and claims, one at a time, only rows whose kind
  starts with ``verify:`` AND whose ``eligible_kinds`` names ``verifier``, with
  the targeted ``POST /v1/jobs/{id}/claim?by=<urn>`` (same eligibility checks
  as ``/v1/jobs/next``).
* Completion: ``PATCH /v1/jobs/{id} {status: done, result, claimed_by}``. A
  run that completed is ``done`` even when the tests fail (a failing suite is a
  clean verdict of "not clean", not a job failure). An infrastructure error
  (clone failed, tip mismatch, unknown repo, timeout) is also ``done``, with
  ``returncode: -1`` and a ``detail``; the doctor reads -1 as unknown, never
  clean. The bus may file the row ``needs-review`` (``completion_evidence_missing``:
  ``verify:`` is not a read-only kind); the result JSON is kept and the doctor
  reads that status too.

Env:
  HIVE_URL              required: bus base URL (no default)
  HIVE_GIT_BASE         required: git base URL; ``<base>/<repo>.git`` is cloned.
                        No default in code (hardcoded fleet addresses are
                        refused, scripts/audit_hardcoded_addresses.py); the unit's
                        EnvironmentFile sets the ARGONAS base.
  HIVE_BUS_TOKEN        optional bearer token for the bus
  AGENT_HOST            default hostname -s
  HIVE_VERIFY_ROOT      per-job workspaces, default ~/hive-verify
  HIVE_VERIFY_CACHE     venvs / cargo target dirs / base-tip results, default
                        ~/.cache/hive-verify
  HIVE_VERIFY_TIMEOUT   seconds per job, default 2400 (40 min)
  POLL_INTERVAL         seconds between queue polls, default 15
  HEARTBEAT_INTERVAL    seconds, default 20

A pytest repo's verdict is RELATIVE to its base (live 2026-11-01): mnemos has
~40 failures on its own base on the build host (no live PG/MySQL/Oracle, an mcp
version difference), so the raw suite result read "returncode 1, 47 failed" for
EVERY mnemos row and none could ever turn GREEN. Like the orchestrator's own
``verify-merge.sh``, the verifier now compares failing test NAMES: the base
tip's suite runs once per (repo, base sha) and its failing ids are cached under
``HIVE_VERIFY_CACHE`` (written atomically, reused by every later row on the
same base); the merged tree runs too, and the verdict is returncode 0 only when
the merge introduces NO failing name the base does not have AND at least one
test passed. Non-pytest suites are unchanged.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import tomllib
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable
from pathlib import Path
from typing import Any
from xml.etree import ElementTree

#: Written into every result; the doctor turns ONLY such results into gate records.
RUNNER = "hive-verifier"
#: The bus agent kind (and runtime). The doctor's verify jobs list exactly this.
AGENT_KIND = "verifier"
#: The job kinds this agent runs.
VERIFY_KIND_PREFIX = "verify:"
#: The machine-readable first description line the doctor writes.
VERIFY_SPEC_PREFIX = "VERIFY_SPEC "

DEFAULT_TIMEOUT = 40 * 60
#: Output kept from a failing step, for the human reading the result.
_TAIL = 2000

#: Per-repo suite. Anything else is ``returncode -1, "no suite known"``.
SUITES: dict[str, str] = {
    "graeae-hive": "python",
    "mnemos": "python",
    "fleet-ops": "python",
    "zoder": "rust",
    "cix-installer": "shell",
    # 2026-11-18: these repos had no verification suite, so the merge train could never mark their branches green.
    "tokenomics": "python",
    "mnemos-bridge-core": "python",
    "mnemos-bridge-claude-connector": "python",
    "mnemos-bridge-openai": "python",
    "mcp-stdio-rs": "rust",
    "mnemosctl": "rust",
    # Live 2026-11-03 (01a19873): the merge pass verifies this repo with pytest
    # (fleet-ops merge-pass.toml kind "pytest"), but it was missing here, so
    # every verify job answered "no suite known" and the row's gates could
    # never be recorded. The two tables must name the same suite.
    "ncz-screensavers": "python",
    # 2026-11-15: zeroclaw had NO entry, so the verifier answered "no verification suite is declared for this repo"
    # (verify_not_applicable) while merge_train's standing gate waited for a verification that nothing could produce:
    # 16 zeroclaw rows stuck for days. The gate lane A and lane B already run by hand for every zeroclaw merge is
    # `cargo check --all-targets` on the merged tree (plus `cargo fmt --check`), not the workspace's full test run.
    "zeroclaw": "rust-check",
}

#: Suites whose verdict is the failing-name DIFFERENCE against the base tip.
#: Every other suite reports its raw result, unchanged.
COMPARED_SUITES = ("python",)

#: The cache directory (under HIVE_VERIFY_CACHE) of base-tip failing-name sets.
BASE_CACHE_DIR = "base-failures"

#: Bumped when the cache payload's shape changes. A file stamped with another
#: version is ignored (and rebuilt) rather than trusted: a stale entry would
#: otherwise be read as truth about a base that was never measured that way.
BASE_CACHE_VERSION = 1
#: How many failing ids are named in a "new failing" summary line.
_NAME_IN_SUMMARY = 3

#: The ``outcome`` of a result that is a VERDICT ABOUT THE TIP: the branch is
#: no longer at the commit the job asked for, so nothing was run. Unlike an
#: infrastructure error (``returncode -1``, "could not verify"), this is a
#: readable answer the doctor acts on: it re-points the row at ``current_tip``.
OUTCOME_STALE_TIP = "stale_tip"

_SHA_RE = re.compile(r"^(?:[0-9a-f]{40}|[0-9a-f]{64})$")
_REPO_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$")
_BRANCH_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._/-]{0,199}$")
_JOB_ID_RE = re.compile(r"[^A-Za-z0-9-]")


class InfraError(Exception):
    """The verification could not be run: the verdict is unknown (returncode -1)."""


class StepTimeout(Exception):
    """The per-job deadline passed."""


# ── the spec ────────────────────────────────────────────────────────────────


def is_verify_job(job: Any) -> bool:
    """A job this agent may claim: ``verify:*`` AND ``verifier`` in eligible_kinds."""
    if not isinstance(job, dict):
        return False
    if not str(job.get("kind") or "").strip().startswith(VERIFY_KIND_PREFIX):
        return False
    kinds = job.get("eligible_kinds")
    return isinstance(kinds, list) and AGENT_KIND in {str(k).strip().lower() for k in kinds}


def parse_spec(job: dict[str, Any]) -> dict[str, str] | None:
    """``{repo, head_branch, base, tip}`` from the ``VERIFY_SPEC {json}`` line, or None.

    Only the FIRST description line is read (the brief below it is for
    humans). Every field must be present and well-formed, and a ``repo`` on the
    row must agree with the spec's."""
    desc = str(job.get("description") or "")
    first = desc.split("\n", 1)[0].strip()
    if not first.startswith(VERIFY_SPEC_PREFIX):
        return None
    try:
        raw = json.loads(first[len(VERIFY_SPEC_PREFIX) :])
    except ValueError:
        return None
    if not isinstance(raw, dict):
        return None
    spec = {k: str(raw.get(k) or "").strip() for k in ("repo", "head_branch", "base", "tip")}
    spec["tip"] = spec["tip"].lower()
    if not _REPO_RE.match(spec["repo"]) or not _SHA_RE.match(spec["tip"]):
        return None
    for branch in (spec["head_branch"], spec["base"]):
        if not _BRANCH_RE.match(branch) or ".." in branch:
            return None
    row_repo = str(job.get("repo") or "").strip()
    if row_repo and row_repo != spec["repo"]:
        return None
    from hive.core import verify_pins

    try:
        pins = verify_pins.parse(desc)
    except ValueError:
        return None
    if pins:
        if pins[0] != spec["tip"]:
            return None
        spec["base_sha"] = pins[1]
    return spec


# ── subprocess plumbing ─────────────────────────────────────────────────────


def _run(
    cmd: list[str], *, cwd: Path, deadline: float, env: dict[str, str] | None = None
) -> subprocess.CompletedProcess:
    """Run ``cmd`` in its own process group; kill the whole group at ``deadline``."""
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise StepTimeout(" ".join(cmd[:3]))
    proc = subprocess.Popen(
        cmd,
        cwd=str(cwd),
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        errors="replace",
        start_new_session=True,
    )
    try:
        out, _ = proc.communicate(timeout=remaining)
    except subprocess.TimeoutExpired:
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(proc.pid, signal.SIGKILL)
        proc.communicate()
        raise StepTimeout(" ".join(cmd[:3])) from None
    return subprocess.CompletedProcess(cmd, proc.returncode, out or "", "")


def _git_env() -> dict[str, str]:
    env = dict(os.environ)
    env.update(
        {
            "GIT_TERMINAL_PROMPT": "0",
            "GIT_AUTHOR_NAME": RUNNER,
            "GIT_AUTHOR_EMAIL": f"{RUNNER}@localhost",
            "GIT_COMMITTER_NAME": RUNNER,
            "GIT_COMMITTER_EMAIL": f"{RUNNER}@localhost",
        }
    )
    return env


def _git(args: list[str], *, cwd: Path, deadline: float) -> subprocess.CompletedProcess:
    return _run(["git", *args], cwd=cwd, deadline=deadline, env=_git_env())


def _tail(text: str) -> str:
    return (text or "")[-_TAIL:]


# ── import preflight ────────────────────────────────────────────────────────


def import_preflight(workdir: Path, base_ref: str, tip: str, *, deadline: float) -> dict[str, Any]:
    """Compile every ``.py`` the branch changed (``base...tip``), as merged.

    Clean iff every one compiles. No changed python file is clean with detail
    ``no python files``. A git failure is not clean."""
    diff = _git(
        ["diff", "--name-only", "--diff-filter=ACMR", f"{base_ref}...{tip}", "--", "*.py"],
        cwd=workdir,
        deadline=deadline,
    )
    if diff.returncode != 0:
        return {"clean": False, "detail": f"git diff failed: {_tail(diff.stdout)[-300:]}"}
    files = [f for f in diff.stdout.splitlines() if f.strip()]
    if not files:
        return {"clean": True, "detail": "no python files"}
    failures: list[str] = []
    compiled = 0
    for rel in files:
        path = workdir / rel
        if not path.is_file():
            continue  # deleted by the merge: nothing ships, nothing to compile
        try:
            compile(path.read_bytes(), rel, "exec", dont_inherit=True)
            compiled += 1
        except (SyntaxError, ValueError) as exc:
            line = getattr(exc, "lineno", None)
            failures.append(f"{rel}: {type(exc).__name__}" + (f" line {line}" if line else ""))
    if failures:
        return {"clean": False, "detail": "; ".join(failures)[:1000]}
    return {"clean": True, "detail": f"{compiled} file(s) compiled"}


# ── suites ──────────────────────────────────────────────────────────────────

_PYTEST_SUMMARY_RE = re.compile(
    r"\d+\s+(passed|failed|errors?|skipped|deselected|xfailed|xpassed)\b|no tests ran", re.IGNORECASE
)


# Count elements may be multi-word ("322 subtests passed", "3 warnings"); the "in <duration>s" tail is
# required so prose lines are not over-matched. Same pattern as deploy/hive_worker.py's _PYTEST_FINAL_RE.
_PYTEST_FINAL_RE = re.compile(r"^=*\s*(?:(?:\d+(?: \w+)+|no tests ran)(?:, \d+(?: \w+)+)*) in [\d.]+s\b.*$")


def pytest_summary(output: str, *, strict: bool = False) -> str:
    """pytest's final summary line (``812 passed in 41.20s``), stripped of the ``=`` rule.

    ``strict``: only a real final line (counts + ``in <t>s``), else ``""``."""
    for line in reversed((output or "").splitlines()):
        text = line.strip()
        if _PYTEST_FINAL_RE.match(text):
            return text.strip("=").strip()
    if strict:
        return ""
    for line in reversed((output or "").splitlines()):
        text = line.strip().strip("=").strip()
        if text and _PYTEST_SUMMARY_RE.search(text):
            return text
    lines = [ln.strip() for ln in (output or "").splitlines() if ln.strip()]
    return lines[-1] if lines else "no output"


_CARGO_RESULT_RE = re.compile(
    r"test result: \w+\. (\d+) passed; (\d+) failed; (\d+) ignored; (\d+) measured; (\d+) filtered out"
)


def cargo_summary(output: str) -> str:
    """Totals over every ``test result:`` line of ``cargo test``."""
    totals = [0, 0, 0]
    seen = False
    for match in _CARGO_RESULT_RE.finditer(output or ""):
        seen = True
        for i in range(3):
            totals[i] += int(match.group(i + 1))
    if not seen:
        return "no tests ran (no cargo test result)"
    passed, failed, ignored = totals
    parts = [f"{passed} passed"]
    if failed:
        parts.append(f"{failed} failed")
    if ignored:
        parts.append(f"{ignored} ignored")
    return ", ".join(parts) + " (cargo test --workspace)"


def shell_summary(passed: int, failed: int) -> str:
    """``N passed`` / ``N passed, M failed``.

    ``0 failed`` is left out on purpose: the doctor's ``suite_gate`` reads any
    ``<n> failed`` (zero included) as not clean."""
    return f"{passed} passed" + (f", {failed} failed" if failed else "")


def _python_deps(workdir: Path) -> tuple[list[str], list[Path]]:
    """(pyproject dependencies + dev extra, requirements files) the repo defines."""
    deps: list[str] = []
    pyproject = workdir / "pyproject.toml"
    if pyproject.is_file():
        try:
            project = tomllib.loads(pyproject.read_text()).get("project") or {}
        except (OSError, tomllib.TOMLDecodeError):
            project = {}
        deps.extend(str(d) for d in project.get("dependencies") or [])
        extras = project.get("optional-dependencies") or {}
        for extra in ("dev", "test", "tests"):
            deps.extend(str(d) for d in extras.get(extra) or [])
    reqs = [
        p
        for p in (workdir / n for n in ("requirements.txt", "requirements-dev.txt", "requirements-test.txt"))
        if p.is_file()
    ]
    return deps, reqs


def suite_python(repo: str, workdir: Path, *, cache: Path, deadline: float) -> str:
    """The interpreter that runs ``repo``'s suite: ``<cache>/venv-<repo>``.

    Created once; its dependencies are (re)installed only when the repo's
    declared dependency set changes (a stamp of their hash). The repo itself is
    NOT installed into the shared venv (an editable install would point at a
    workspace that is deleted after the job); the suite runs from the
    workspace with it on ``PYTHONPATH``."""
    venv = cache / f"venv-{repo}"
    python = venv / "bin" / "python"
    if not python.exists():
        venv.parent.mkdir(parents=True, exist_ok=True)
        made = _run([sys.executable, "-m", "venv", str(venv)], cwd=workdir, deadline=deadline)
        if made.returncode != 0:
            raise InfraError(f"venv creation failed: {_tail(made.stdout)[-300:]}")
    deps, reqs = _python_deps(workdir)
    digest = hashlib.sha256()
    for item in sorted(deps):
        digest.update(item.encode() + b"\n")
    for req in reqs:
        digest.update(req.name.encode() + b"\0" + req.read_bytes())
    stamp = venv / ".hive-verify-deps"
    want = digest.hexdigest()
    if not stamp.is_file() or stamp.read_text().strip() != want:
        cmd = [str(python), "-m", "pip", "install", "-q", "--disable-pip-version-check", "pytest", *deps]
        for req in reqs:
            cmd += ["-r", str(req)]
        got = _run(cmd, cwd=workdir, deadline=deadline)
        if got.returncode != 0:
            raise InfraError(f"dependency install failed: {_tail(got.stdout)[-300:]}")
        stamp.write_text(want + "\n")
    return str(python)


def junit_summary(path: Path) -> str | None:
    """A pytest-style summary from a junit XML report, or None when unreadable."""
    root = _junit_root(path)
    if root is None:
        return None
    suites = [root] if root.tag == "testsuite" else list(root.iter("testsuite"))
    if not suites:
        return None
    totals = dict.fromkeys(("tests", "failures", "errors", "skipped"), 0)
    seconds = 0.0
    try:
        for suite in suites:
            for key in totals:
                totals[key] += int(suite.get(key) or 0)
            seconds += float(suite.get("time") or 0)
    except ValueError:
        return None
    if totals["tests"] == 0:
        return "no tests ran"
    passed = totals["tests"] - totals["failures"] - totals["errors"] - totals["skipped"]
    parts = [f"{totals['failures']} failed"] if totals["failures"] else []
    parts.append(f"{passed} passed")
    if totals["skipped"]:
        parts.append(f"{totals['skipped']} skipped")
    if totals["errors"]:
        parts.append(f"{totals['errors']} errors")
    return ", ".join(parts) + f" in {seconds:.2f}s"


def _junit_root(path: Path) -> ElementTree.Element | None:
    """The parsed junit report, or None when it is absent or unreadable."""
    try:
        parser = ElementTree.XMLParser(target=_JunitTreeBuilder())
        return ElementTree.parse(path, parser=parser).getroot()
    except (OSError, ElementTree.ParseError):
        return None


class _JunitTreeBuilder(ElementTree.TreeBuilder):
    """Build report elements while rejecting document type declarations."""

    def doctype(self, name: str, pubid: str | None, system: str | None) -> None:
        raise ElementTree.ParseError("document type declarations are not supported")


def junit_counts(root: ElementTree.Element | None) -> tuple[int, int]:
    """``(passed, failed)`` over every ``<testcase>``: a failure or an error fails.

    Unlike :func:`junit_summary` this counts the individual cases, so a suite
    whose own ``tests=/failures=`` attributes disagree with its cases still
    reports what pytest printed. ``skipped``/``xfailed`` cases are not failures
    (and not passes) -- the doctor's ``suite_gate`` judges those words in the
    summary line, which is built from these counts."""
    if root is None:
        return 0, 0
    passed = failed = 0
    for case in root.iter("testcase"):
        outcome = {child.tag for child in case}
        if outcome & {"failure", "error"}:
            failed += 1
        elif "skipped" not in outcome:
            passed += 1
    return passed, failed


def junit_failing_ids(root: ElementTree.Element | None, *, rootdir: Path | None = None) -> set[str]:
    """The pytest node ids of every failed/errored case in a junit report.

    The id is ``<file>::<name>`` -- pytest's own node id for a test function --
    which is what the base tip and the merged tree are compared by: a class
    name is a parametrisation/class grouping that can legitimately move, a node
    id does not. ``<file>`` comes from the report's ``file`` attribute, else
    from the dotted ``classname`` in module position.

    The id is PREFIX-FREE and in pytest's NODE-ID form. Pytest's
    ``file``/``classname`` are relative to the ``rootdir`` it resolved, which is
    the work tree only when a root marker is found there; with an ambient
    ini/conftest (or none) ``rootdir`` climbs to ``/`` and the attribute is the
    whole absolute path, e.g.
    ``tmp.pytest-of-...0.hive-verify.<job>.graeae-hive.test_bad.py``. That made
    the SAME failure a different id on two trees whose paths differ (the base
    worktree and the merged tree), so the base comparison named every failure
    new. With ``rootdir`` (the work tree) every id is made relative to it, and
    an absolute path outside it keeps only its file name: the id depends on the
    tree's content, never on where the tree lives.

    A ``classname`` is DOTTED, and where that dot is a directory separator is
    ambiguous: ``sub.test_x`` is the file ``sub/test_x.py`` in one run and the
    module ``sub.test_x.py`` in another. The ``file`` attribute settles it when
    the report carries one; without it the dots are read as separators, giving
    the same ``<dir>/<file>.py::<name>`` shape as every ``file``-derived id. One
    failure must never produce two id shapes, or the same test on the base and
    the merged tree reads as new."""
    if root is None:
        return set()
    ids: set[str] = set()
    for case in root.iter("testcase"):
        if not ({child.tag for child in case} & {"failure", "error"}):
            continue
        name = str(case.get("name") or "").strip()
        if not name:
            continue
        where = str(case.get("file") or "").strip()
        if not where:
            where = _node_path_of(str(case.get("classname") or ""))
        where = _tree_relative(where, rootdir)
        ids.add(f"{where}::{name}" if where else name)
    return ids


def _tree_relative(where: str, rootdir: Path | None) -> str:
    """``where`` with the work tree's absolute prefix removed.

    Two shapes reach this function and they are handled SEPARATELY, never by
    falling through one into the other:

    * A RELATIVE ``where`` is already a node id (pytest resolved the work tree
      as its ``rootdir``) and is returned unchanged. It must never be passed to
      ``Path.relative_to(rootdir)``: a relative path is not a subpath of an
      absolute ``rootdir``, so that call raises ``ValueError`` and any fallback
      that then keeps only the file name would drop ``sub/test_x.py`` to
      ``test_x.py`` -- two same-named tests in different directories would
      collapse into one id and a real failure would hide.
    * An ABSOLUTE ``where`` is made relative to ``rootdir``; one outside it
      (another rootdir, an installed library) keeps only its file name, which is
      still path-independent.

    ``Path.is_absolute`` is the only thing that decides which branch runs, so
    the ``ValueError`` from ``relative_to`` can only mean "outside the tree",
    never "I was handed the wrong shape".
    """
    if rootdir is None or not where:
        return where
    path = Path(where)
    if not path.is_absolute():
        return where
    try:
        return path.relative_to(rootdir).as_posix()
    except ValueError:
        return path.name


def _node_path_of(classname: str) -> str:
    """``sub.test_a.TestK`` -> ``sub/test_a.py`` (a junit case with no ``file``).

    The module part of a node id is SLASH-separated, so every id this module
    builds -- from a ``file`` attribute or from a ``classname`` -- has one
    shape, and the same failure never reads as new merely because the base and
    the merged run described it differently. A dotted classname does not say
    which dot is a directory, so the dots are read as separators: a classname
    is only used when the report has no ``file`` to settle it, and a path with
    no directory keeps its plain name either way."""
    parts = [part for part in classname.split(".") if part]
    for index in range(len(parts) - 1, -1, -1):
        if parts[index].startswith("test_") or parts[index].endswith("_test"):
            return "/".join(parts[: index + 1]) + ".py"
    return parts[0] + ".py" if parts else ""


def comparison_summary(*, passed: int, base_known: int, new: list[str]) -> str:
    """The ONE line the doctor's ``suite_gate`` reads for a compared suite.

    Clean: ``5149 passed; no new failures vs base (47 known on base)`` -- no
    ``<n> failed/error/skipped/...`` word for ``suite_gate`` to reject, and a
    ``<n> passed`` for it to require. New failures:
    ``3 new failing tests vs base: <first three ids>`` -- which also carries
    no counted bad word; the non-zero returncode is what makes it not clean."""
    if not new:
        return f"{passed} passed; no new failures vs base ({base_known} known on base)"
    names = ", ".join(new[:_NAME_IN_SUMMARY])
    noun = "test" if len(new) == 1 else "tests"
    return f"{passed} passed; {len(new)} new failing {noun} vs base: {names}"


def run_python_suite(repo: str, workdir: Path, *, cache: Path, deadline: float) -> tuple[int, str, str]:
    """``python -m pytest`` from the merged tree.

    No ``-q`` of our own: a repo whose pytest ``addopts`` already says ``-q``
    (graeae-hive does) would run at ``-qq``, which prints NO summary line. The
    printed summary is used when present; otherwise the counts come from the
    junit report written next to the workspace."""
    code, summary, output, _ = python_suite_run(repo, workdir, cache=cache, deadline=deadline)
    return code, summary, output


def junit_path(workdir: Path) -> Path:
    """Where the suite's junit report is written: next to the workspace.

    Not INSIDE it: the report must never be a file the suite under test could
    collect or import, and two trees of one job (merged, base worktree) must
    not overwrite each other's report."""
    return workdir.parent / f"hive-verify-junit-{_slug(workdir.name)}.xml"


def python_suite_run(
    repo: str, workdir: Path, *, cache: Path, deadline: float
) -> tuple[int, str, str, tuple[int, int, set[str]]]:
    """As :func:`run_python_suite`, plus ``(passed, failed, failing ids)``.

    The counts and the ids come from the junit report (one source of truth for
    both trees this verifier compares); the printed summary is the fallback
    when the report is missing or unreadable."""
    python = suite_python(repo, workdir, cache=cache, deadline=deadline)
    env = dict(os.environ)
    env["PYTHONPATH"] = str(workdir) + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    junit = junit_path(workdir)
    run = _run(
        pytest_argv(python, workdir, junit),
        cwd=workdir,
        deadline=deadline,
        env=env,
    )
    root = _junit_root(junit)
    passed, failed = junit_counts(root)
    summary = pytest_summary(run.stdout, strict=True) or junit_summary(junit) or pytest_summary(run.stdout)
    return run.returncode, summary, run.stdout, (passed, failed, junit_failing_ids(root, rootdir=workdir))


def pytest_argv(python: str, workdir: Path, junit: Path) -> list[str]:
    """The suite's command, with pytest's own roots PINNED to the work tree.

    Both roots are stated rather than discovered. pytest walks UP from ``cwd``
    for its ``rootdir`` (and for a config file to load), so a stray
    ``pytest.ini``/``pyproject.toml``/``conftest.py`` in a parent of the
    workspace made an unrelated file the repo's configuration and made
    ``rootdir`` something other than the tree under test; with none at all,
    ``rootdir`` falls back to the common ancestor and, with an ini file in an
    ancestor or an absolute test path, to ``/``. Every junit ``file`` attribute
    is relative to that rootdir, so the failing ids embedded the workspace's
    absolute path and the base and merged trees -- whose paths always differ --
    never matched. ``--rootdir`` and ``-c /dev/null`` (ignore every ini file;
    the empty config still satisfies pytest's "no ini file" check) make the two
    runs measure the same thing whatever lies above the workspace.

    ``--junitxml`` is already outside the workspace (see :func:`junit_path`).
    Command-line options override the ini file's ``addopts``, so a repo's own
    ``-q`` still applies to the printed summary.

    ``--continue-on-collection-errors`` (live 2026-11-02, mnemos): one module
    that fails to import used to abort the whole session (exit 2, "Interrupted:
    1 error during collection"), which the base comparison read as "base run
    incomplete" for every mnemos row, forever. A collection error is one failing
    id in the junit report like any other: known when the base has it, new when
    the head introduces it."""
    return [
        python,
        "-m",
        "pytest",
        "-p",
        "no:cacheprovider",
        "--rootdir",
        str(workdir),
        "-c",
        os.devnull,
        "--continue-on-collection-errors",
        f"--junitxml={junit}",
    ]


def _slug(text: str) -> str:
    return re.sub(r"[^A-Za-z0-9._-]", "_", text)[:80] or "tree"


def run_rust_suite(repo: str, workdir: Path, *, cache: Path, deadline: float) -> tuple[int, str, str]:
    env = dict(os.environ)
    env["CARGO_TARGET_DIR"] = str(cache / f"target-{repo}")
    fmt = _run(["cargo", "fmt", "--check"], cwd=workdir, deadline=deadline, env=env)
    if fmt.returncode != 0:
        files = sum(1 for ln in fmt.stdout.splitlines() if ln.startswith("Diff in"))
        return fmt.returncode, f"cargo fmt --check failed ({files} diff(s))", fmt.stdout
    test = _run(["cargo", "test", "--workspace"], cwd=workdir, deadline=deadline, env=env)
    return test.returncode, cargo_summary(test.stdout), test.stdout


def run_rust_check_suite(repo: str, workdir: Path, *, cache: Path, deadline: float) -> tuple[int, str, str]:
    """The zeroclaw gate: ``cargo check --all-targets`` plus ``cargo fmt --all -- --check``.

    Exactly the gate lane A and lane B run on every zeroclaw merge: NOT ``--workspace``. The workspace has 40+ members,
    among them apps/tauri (GTK/WebKit), which no build host has the system libraries for; the root package and its
    dependencies are what a merge must keep compiling.

    One pass or fail per step (like the shell suite counts scripts), so the head's counts compare with the base's:
    a head whose check fails after a base that passes is a regression the merge gate blocks, and a base that was
    already red is not made worse by a head that is red the same way. No step is optional and none is a no-op: a
    check that did not run is unmeasured, never a pass.
    """
    # No CARGO_TARGET_DIR: cargo builds under ``workdir/target``, the job's own clone, which is removed with it. A
    # zeroclaw target dir is multi-GB; the shared per-repo ``cache/target-<repo>`` of the plain rust suite is not
    # capped or evicted, so this suite does not use it.
    env = dict(os.environ)
    passed = failed = 0
    log: list[str] = []
    for label, cmd in (
        ("check", ["cargo", "check", "--all-targets"]),
        ("fmt", ["cargo", "fmt", "--all", "--", "--check"]),
    ):
        run = _run(cmd, cwd=workdir, deadline=deadline, env=env)
        if run.returncode == 0:
            passed += 1
        else:
            if label == "check":
                problem = build_env_problem(run.stdout)
                if problem:
                    # the HOST cannot build this tree (a system library or header is absent): not a result about the
                    # head. An infrastructure error, so the caller reports "could not measure", never a red suite.
                    raise InfraError(f"this host cannot build {repo}: {problem}", "missing build dependency")
            failed += 1
            log.append(f"--- cargo {label} rc={run.returncode}\n{_tail(run.stdout)[-500:]}")
    return (0 if failed == 0 else 1), shell_summary(passed, failed), "\n".join(log)


#: The same signatures as deploy/hive_worker._BUILD_ENV_PATTERNS (the worker is the copy the hosts run; a test keeps the two
#: lists in step): a cargo failure that means the host lacks a library, header or linker library, not that the code is red.
_BUILD_ENV_PATTERNS = (
    re.compile(r"the system library `[^`]+` required by crate `[^`]+` was not found", re.I),
    re.compile(r"package [\w.+-]+ was not found in the pkg-config search path", re.I),
    re.compile(r"no package '[^']+' found", re.I),
    re.compile(r"pkg-config.*(could not be found|command could not be found|not installed)", re.I),
    re.compile(r"could not run `[^`]*pkg-config[^`]*`", re.I),
    re.compile(r"fatal error: [\w./+-]+\.h: no such file or directory", re.I),
    re.compile(r"(ld|rust-lld|lld|collect2)[:\w -]*: (error: )?(unable to find library -l|cannot find -l)\S+", re.I),
)


def build_env_problem(text: str) -> str:
    """The first line of ``text`` that says the host lacks a build dependency, else ``""``."""
    for line in (text or "").splitlines():
        stripped = line.strip()
        if any(pattern.search(stripped) for pattern in _BUILD_ENV_PATTERNS):
            return stripped[:240]
    return ""


def run_shell_suite(repo: str, workdir: Path, *, cache: Path, deadline: float) -> tuple[int, str, str]:
    scripts = sorted((workdir / "build").glob("test-*.sh"))
    if not scripts:
        return 1, "no tests ran (no build/test-*.sh)", ""
    passed = failed = 0
    log: list[str] = []
    for script in scripts:
        run = _run(["bash", str(script)], cwd=workdir, deadline=deadline)
        if run.returncode == 0:
            passed += 1
        else:
            failed += 1
            log.append(f"--- {script.name} rc={run.returncode}\n{_tail(run.stdout)[-500:]}")
    return (0 if failed == 0 else 1), shell_summary(passed, failed), "\n".join(log)


SUITE_RUNNERS: dict[str, Callable[..., tuple[int, str, str]]] = {
    "python": run_python_suite,
    "rust": run_rust_suite,
    "rust-check": run_rust_check_suite,
    "shell": run_shell_suite,
}


# ── the base tip is the yardstick ───────────────────────────────────────────


def base_failures_path(cache: Path, repo: str, base_sha: str) -> Path:
    """The one cache file per (repo, base sha): ``<cache>/base-failures/<repo>-<sha>.json``.

    Both parts are validated before they reach a path (a repo name and a commit
    sha), so no caller can point the cache somewhere else."""
    safe_repo = _slug(repo)
    safe_sha = base_sha.strip().lower()
    if not _SHA_RE.match(safe_sha):
        raise InfraError(f"not a commit sha: {base_sha!r}", "bad base sha")
    return cache / BASE_CACHE_DIR / f"{safe_repo}-{safe_sha}.json"


def _read_base_failures(path: Path, *, repo: str, base_sha: str) -> set[str] | None:
    """The cached failing-id set, or None when absent/corrupted/for another tree.

    A corrupted file (truncated, not JSON, wrong shape, another
    :data:`BASE_CACHE_VERSION`) is IGNORED -- the caller rebuilds it -- never
    trusted and never fatal."""
    try:
        raw = json.loads(path.read_text())
    except (OSError, ValueError):
        return None
    if not isinstance(raw, dict):
        return None
    if raw.get("v") != BASE_CACHE_VERSION:
        # Another shape (an older or newer writer): never trusted as truth.
        return None
    if raw.get("repo") != repo or str(raw.get("base_sha") or "").strip().lower() != base_sha:
        return None
    failing = raw.get("failing")
    if not isinstance(failing, list) or not all(isinstance(item, str) for item in failing):
        return None
    return set(failing)


def _write_base_failures(path: Path, *, repo: str, base_sha: str, failing: set[str]) -> None:
    """Write the cache atomically: a temp file in the same dir, then ``os.replace``.

    Two jobs on one base may race; each writes its own temp name and the last
    rename wins, so a reader never sees a half-written file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {"v": BASE_CACHE_VERSION, "repo": repo, "base_sha": base_sha, "failing": sorted(failing)}
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
    try:
        tmp.write_text(json.dumps(payload, sort_keys=True) + "\n")
        os.replace(tmp, path)
    except OSError as exc:
        with contextlib.suppress(OSError):
            tmp.unlink()
        print(f"[{RUNNER}] WARNING: base cache not written ({path.name}): {exc}", flush=True)


def _prune_stale_base_worktrees(repo_dir: Path, deadline: float) -> None:
    """``git worktree prune`` once before a base run (best effort).

    A job killed mid-run (SIGKILL, host reboot) can leave its worktree's
    registration behind under the removed workspace; pruning keeps that from
    piling up. It never fails the run: the worktree being ADDED is new."""
    with contextlib.suppress(StepTimeout):
        _git(["worktree", "prune"], cwd=repo_dir, deadline=deadline)


def _remove_base_worktree(repo_dir: Path, worktree: Path, deadline: float) -> None:
    """Remove the base worktree, then its registration; never raise.

    ``git worktree remove --force`` is the removal that also deregisters the
    path, so a later ``git worktree add`` never collides with this one. When it
    fails the directory is deleted and the (now dangling) registration is
    pruned, so nothing is left for the next job to trip over."""
    try:
        removed = _git(["worktree", "remove", "--force", str(worktree)], cwd=repo_dir, deadline=deadline)
        failed = removed.returncode != 0
    except StepTimeout:
        failed = True
    if failed:
        shutil.rmtree(worktree, ignore_errors=True)
        with contextlib.suppress(StepTimeout):
            _git(["worktree", "prune"], cwd=repo_dir, deadline=deadline)


def base_worktree_path(repo_dir: Path, base_sha: str) -> Path:
    """Where the base tip is checked out: a SIBLING of ``repo_dir``, never inside it.

    Live 2026-11-02 (continuation 01a19f6d): ``<repo_dir>/.hive-base-<sha>``
    was a nested worktree INSIDE the tree under test, so ``git status`` of that
    tree listed it as untracked (and kept listing it after an interrupted run),
    a worker's finalizer staged it as a gitlink, and the base suite's junit
    report (written to ``worktree.parent``) and the merged tree's root
    ``conftest.py`` both sat above the base run. Named after ``repo_dir`` so
    two trees in one directory never share a base worktree or a report."""
    return repo_dir.parent / f".hive-base-{_slug(repo_dir.name)}-{base_sha[:12]}"


def base_failing_ids(
    repo: str, repo_dir: Path, base_sha: str, *, cache: Path, deadline: float
) -> tuple[set[str], bool]:
    """Run the suite on the BASE tip and return ``(failing ids, ran)``.

    Cached per (repo, base sha) under ``HIVE_VERIFY_CACHE`` and reused by every
    later row on that base, so the base suite runs at most once per base.

    The base tip is checked out in a SEPARATE ``git worktree`` of ``repo_dir``
    (:func:`base_worktree_path`, next to ``repo_dir``), never inside it: a
    detached checkout of the base in the merged work tree would leave it on the
    base tip and destroy the tree under verification. The worktree is removed
    before this returns (clean or failing), so ``repo_dir`` is exactly as it
    was found.

    ONLY a base run that COMPLETED (pytest ran to its own exit -- not a
    timeout, not an unreadable report) is cached: an unreadable junit, a crash
    or a partial run has no trustworthy failing set, and caching one would make
    every real base failure look new to every later row. The base run shares
    the per-job deadline, so a base that will not finish in time is a timeout
    (unknown, never cached)."""
    # ONE normalization for the whole function: the cache key, the worktree
    # name, the ``git worktree add`` ref and the reported ``base_sha`` are the
    # same text, so a sha that arrived upper-case or padded reads and writes the
    # same cache entry instead of failing to resolve as a git ref.
    base_sha = base_sha.strip().lower()
    path = base_failures_path(cache, repo, base_sha)
    cached = _read_base_failures(path, repo=repo, base_sha=base_sha)
    if cached is not None:
        return cached, False
    _prune_stale_base_worktrees(repo_dir, deadline)
    worktree = base_worktree_path(repo_dir, base_sha)
    added = _git(
        ["worktree", "add", "--quiet", "--force", "--detach", str(worktree), base_sha], cwd=repo_dir, deadline=deadline
    )
    if added.returncode != 0:
        shutil.rmtree(worktree, ignore_errors=True)
        raise InfraError(
            f"cannot check out base {base_sha[:12]} in a worktree: {_tail(added.stdout)[-300:]}", "base worktree"
        )
    try:
        code, _summary, _output, (passed, failed, ids) = python_suite_run(
            repo, worktree, cache=cache, deadline=deadline
        )
        # pytest could not even be started (the interpreter/deps are broken):
        # there is no run to measure.
        started = code >= 0
        # pytest's own exit codes: 0 all passed, 1 some tests failed. Anything
        # else (2 interrupted, 3 internal error, 4 usage, 5 no tests collected)
        # is a run that did not complete; so is a crash whose report cannot be
        # read back or whose counts disagree with the report.
        completed = started and code in (0, 1) and _report_readable(worktree, passed, failed)
    finally:
        _remove_base_worktree(repo_dir, worktree, deadline)
    if not completed:
        raise InfraError(
            f"base suite on {base_sha[:12]} did not complete (exit {code}, {passed} passed, {failed} failed)",
            "base run incomplete",
        )
    _write_base_failures(path, repo=repo, base_sha=base_sha, failing=ids)
    return ids, True


def _report_readable(worktree: Path, passed: int, failed: int) -> bool:
    """Did pytest write a junit report this run that agrees with its counts?"""
    root = _junit_root(junit_path(worktree))
    if root is None:
        return False
    return junit_counts(root) == (passed, failed)


def compare_to_base(
    repo: str,
    workdir: Path,
    base_sha: str,
    *,
    cache: Path,
    deadline: float,
    merged: tuple[int, int, set[str]],
) -> dict[str, Any]:
    """The merged-tree verdict RELATIVE to the base tip, as extra result fields.

    ``returncode`` policy (the caller applies it): 0 only when the merged tree
    introduces NO failing name the base does not have AND at least one test
    passed; 1 (naming the first three new ids) when it introduces some; the
    merged tree's own exit code (and raw summary) when nothing ran or the
    junit report could not be read -- never clean, never a false clean.

    A base run that did not COMPLETE (:class:`InfraError`) is re-raised: with no
    trustworthy base, "no new failures" cannot be claimed."""
    base_ids, ran = base_failing_ids(repo, workdir, base_sha, cache=cache, deadline=deadline)
    passed, failed, merged_ids = merged
    base_sha = base_sha.strip().lower()
    new = sorted(merged_ids - base_ids)
    fields: dict[str, Any] = {
        "base_sha": base_sha,
        "base_failing_count": len(base_ids),
        "base_failing": sorted(base_ids),
        "base_run": ran,
        "merged_failing_count": len(merged_ids),
        "merged_failing_ids": sorted(merged_ids),
        "new_failing": new,
    }
    if not passed:
        # AT LEAST ONE test must pass for a clean verdict: a tree where every
        # test fails (or none runs, or the report is unreadable) proves no pass,
        # so the merged tree's own exit code and summary stand. Never clean.
        return fields
    if new:
        return {
            **fields,
            "returncode": 1,
            "summary": comparison_summary(passed=passed, base_known=len(base_ids), new=new),
        }
    return {
        **fields,
        "returncode": 0,
        "summary": comparison_summary(passed=passed, base_known=len(base_ids), new=[]),
    }


# ── one verification ────────────────────────────────────────────────────────


def _result(spec: dict[str, str], host: str, **fields: Any) -> dict[str, Any]:
    return {
        "repo": spec.get("repo", ""),
        "base": spec.get("base", ""),
        "tip": spec.get("tip", ""),
        "runner": RUNNER,
        "host": host,
        **fields,
    }


def stale_tip_result(
    spec: dict[str, str], host: str, current_tip: str, *, head_ref: str = "origin/<branch>", base_sha: str = ""
) -> dict[str, Any]:
    """The VALID record for a tip mismatch: the branch is at ``current_tip``.

    Operator 2026-11-02: "origin/<branch> is at X, requested Y" is a verdict
    about the TIP, not an unreadable infrastructure error. The record names the
    tip the branch is at (``current_tip``, a full sha), says plainly that no
    test ran (``tests_run: False``) and carries NO ``returncode``: -1 means
    "could not verify" and would be re-requested for the same stale commit. No
    gate is ever read from it (the doctor's ``read_verify_result`` refuses a
    result without a non-negative returncode), and the preflight is not run."""
    detail = f"tip mismatch: {head_ref} is at {current_tip}, requested {spec.get('tip', '')}"
    return _result(
        spec,
        host,
        outcome=OUTCOME_STALE_TIP,
        tests_run=False,
        current_tip=current_tip,
        requested_tip=spec.get("tip", ""),
        summary="tip mismatch",
        detail=detail[:1000],
        import_preflight={"clean": False, "detail": f"not run: {detail[:200]}"},
        **({"base_sha": base_sha} if base_sha else {}),
    )


def infra_result(spec: dict[str, str], host: str, detail: str, *, summary: str | None = None) -> dict[str, Any]:
    """An unknown verdict: returncode -1, preflight not clean, and why."""
    return _result(
        spec,
        host,
        returncode=-1,
        summary=(summary or detail)[:200],
        detail=detail[:1000],
        import_preflight={"clean": False, "detail": f"not run: {detail[:200]}"},
    )


def verify(
    spec: dict[str, str],
    *,
    job_id: str,
    git_base: str,
    root: Path,
    cache: Path,
    host: str,
    timeout: float = DEFAULT_TIMEOUT,
) -> dict[str, Any]:
    """Clone, check the tip, merge the base, preflight, run the suite. Never raises.

    Workspace: ``<root>/<job_id>``, removed at the end whatever happened."""
    started = time.monotonic()
    deadline = started + float(timeout)
    repo = spec["repo"]
    from hive.core import verification

    kind, why = verification.kind_for(repo)
    if kind == verification.NONE:
        # Declared in hive/core/verification.json (kernel/image repos): the
        # doctor records these gates as not applicable and never asks; a
        # request that still arrives is answered plainly, not "no suite known".
        return infra_result(
            spec, host, f"verification kind none for {repo!r}: {why}", summary="verification not applicable"
        )
    suite = SUITES.get(repo)
    if suite is None:
        return infra_result(spec, host, f"no suite known for repo {repo!r}", summary="no suite known")
    if not git_base:
        return infra_result(spec, host, "HIVE_GIT_BASE is not set")
    safe_id = _JOB_ID_RE.sub("", job_id)[:64] or "job"
    ws = root / safe_id
    shutil.rmtree(ws, ignore_errors=True)
    try:
        ws.mkdir(parents=True, exist_ok=True)
        workdir = ws / repo
        url = f"{git_base.rstrip('/')}/{repo}.git"
        clone = _git(["clone", "--quiet", "--no-tags", url, str(workdir)], cwd=ws, deadline=deadline)
        if clone.returncode != 0:
            raise InfraError(f"clone failed (rc={clone.returncode}): {_tail(clone.stdout)[-300:]}", "clone failed")
        head_ref = f"origin/{spec['head_branch']}"
        # The base comparison needs the base COMMIT, and the merge needs the
        # ref. Resolved once here so the merge below always has `base_ref`.
        base_ref = f"origin/{spec['base']}"
        if "base_sha" in spec:
            expected_base = spec["base_sha"]
            for expected in (spec["tip"], expected_base):
                if not _SHA_RE.fullmatch(expected):
                    raise InfraError("invalid immutable verification commit", "invalid_verify_pin")
                resolved = _git(["rev-parse", "--verify", "--quiet", f"{expected}^{{commit}}"], cwd=workdir, deadline=deadline)
                if resolved.returncode or resolved.stdout.strip() != expected:
                    raise InfraError(f"requested commit {expected} is unavailable", "verify_pin_unavailable")
            head_ref, base_ref = spec["tip"], expected_base
        checkout = _git(["checkout", "--quiet", "--detach", head_ref], cwd=workdir, deadline=deadline)
        if checkout.returncode != 0:
            raise InfraError(f"checkout of {head_ref} failed: {_tail(checkout.stdout)[-300:]}", "checkout failed")
        actual = _git(["rev-parse", "HEAD"], cwd=workdir, deadline=deadline).stdout.strip().lower()
        if actual != spec["tip"]:
            # A stale tip is a VERDICT, not an infrastructure error: return the
            # tip the branch is at so the doctor can re-point the row at it.
            base_sha = _git(["rev-parse", "--verify", "--quiet", base_ref], cwd=workdir, deadline=deadline)
            return stale_tip_result(
                spec,
                host,
                actual,
                head_ref=head_ref,
                base_sha=base_sha.stdout.strip().lower() if base_sha.returncode == 0 else "",
            )
        base_sha = _git(["rev-parse", "--verify", "--quiet", base_ref], cwd=workdir, deadline=deadline)
        if base_sha.returncode != 0:
            raise InfraError(f"base branch {base_ref} not found", "base branch missing")
        merge = _git(["merge", "--no-commit", "--no-ff", base_ref], cwd=workdir, deadline=deadline)
        if merge.returncode != 0:
            conflicted = _git(["diff", "--name-only", "--diff-filter=U"], cwd=workdir, deadline=deadline)
            names = [n for n in conflicted.stdout.splitlines() if n.strip()]
            if not names:
                raise InfraError(f"merge failed: {_tail(merge.stdout)[-300:]}", "merge failed")
            return _result(
                spec,
                host,
                returncode=1,
                summary="merge conflict",
                import_preflight={"clean": False, "detail": "merge conflict: " + ", ".join(names)[:500]},
                merged_base=base_sha.stdout.strip(),
                duration_s=round(time.monotonic() - started, 1),
            )
        preflight = import_preflight(workdir, base_ref, spec["tip"], deadline=deadline)
        runner = SUITE_RUNNERS[suite]

        def _run_suite() -> tuple[int, str, str, tuple[int, int, set[str]] | None]:
            if suite not in COMPARED_SUITES:
                code, summary, output = runner(repo, workdir, cache=cache, deadline=deadline)
                return code, summary, output, None
            code, summary, output, counts = python_suite_run(repo, workdir, cache=cache, deadline=deadline)
            return code, summary, output, counts

        code, summary, output, merged_counts = _run_suite()
        merged_base = base_sha.stdout.strip().lower()
        out = _result(
            spec,
            host,
            returncode=int(code),
            summary=summary,
            import_preflight=preflight,
            merged_base=merged_base,
            suite=suite,
            duration_s=0.0,
        )
        if "base_sha" in spec:
            out.update(head_sha=actual, base_sha=merged_base)
        verdict: dict[str, Any] = {}
        if merged_counts is not None:
            out["merged_returncode"] = int(code)
            out["merged_summary"] = summary
            verdict = {
                **verdict,
                **compare_to_base(repo, workdir, merged_base, cache=cache, deadline=deadline, merged=merged_counts),
            }
            if "summary" in verdict:
                out["summary"] = verdict.pop("summary")
            if "returncode" in verdict:
                out["returncode"] = verdict.pop("returncode")
            out.update(verdict)
        out["duration_s"] = round(time.monotonic() - started, 1)
        if out["returncode"] != 0:
            out["tail"] = _tail(output)
        return out
    except StepTimeout as exc:
        return infra_result(spec, host, f"timeout after {int(timeout)}s in {exc}", summary="timeout")
    except InfraError as exc:
        return infra_result(spec, host, str(exc.args[0]), summary=exc.args[1] if len(exc.args) > 1 else None)
    except Exception as exc:  # noqa: BLE001 -- any crash is an unknown verdict, never clean
        return infra_result(spec, host, f"verifier error: {type(exc).__name__}: {exc}")
    finally:
        shutil.rmtree(ws, ignore_errors=True)


# ── the bus agent ───────────────────────────────────────────────────────────

Http = Callable[..., tuple[int, Any]]


def make_http(base_url: str, token: str = "") -> Http:
    """``http(method, path, body=None, timeout=15) -> (status, json|None)``; 0 on a network error."""

    def http(method: str, path: str, body: dict | None = None, timeout: float = 15) -> tuple[int, Any]:
        data = json.dumps(body).encode() if body is not None else None
        headers = {"content-type": "application/json"}
        if token:
            headers["authorization"] = f"Bearer {token}"
        req = urllib.request.Request(f"{base_url}{path}", data=data, method=method, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                raw = r.read()
                return r.status, (json.loads(raw) if raw else None)
        except urllib.error.HTTPError as e:
            try:
                return e.code, json.loads(e.read())
            except Exception:  # noqa: BLE001
                return e.code, None
        except Exception as e:  # noqa: BLE001
            print(f"[{RUNNER}] http error {method} {path}: {e}", flush=True)
            return 0, None

    return http


class Verifier:
    """Register, heartbeat, claim ``verify:`` jobs for ``verifier``, run, complete."""

    def __init__(
        self,
        http: Http,
        *,
        host: str,
        git_base: str,
        root: Path,
        cache: Path,
        timeout: float = DEFAULT_TIMEOUT,
        verify_fn: Callable[..., dict[str, Any]] = verify,
    ) -> None:
        self.http = http
        self.host = host
        self.git_base = git_base
        self.root = root
        self.cache = cache
        self.timeout = timeout
        self.verify_fn = verify_fn
        self.urn: str | None = None
        self.current_job: str | None = None
        self.running = True

    # -- registration / liveness --------------------------------------------

    def register(self) -> bool:
        body = {
            "runtime": AGENT_KIND,
            "kind": AGENT_KIND,
            "host": self.host,
            "instance": f"{RUNNER}-{self.host}",
            "pid": os.getpid(),
            "model": "none",
            "models": [],
            "provider": "local",
            "auth_method": "free",
            "autonomy_level": "autonomous",
            "capabilities": [AGENT_KIND, "git", "python", "deterministic"],
            "version": "hive_verifier.py/1",
            "metadata": {"runner": RUNNER, "workspace_root": str(self.root), "llm": False},
        }
        code, resp = self.http("POST", "/v1/agents/register", body)
        if code == 200 and isinstance(resp, dict) and resp.get("urn"):
            self.urn = str(resp["urn"])
            print(f"[{RUNNER}] registered urn={self.urn}", flush=True)
            return True
        print(f"[{RUNNER}] register failed code={code} resp={resp}", flush=True)
        return False

    def heartbeat_once(self) -> None:
        if not self.urn:
            return
        code, _ = self.http(
            "POST", "/v1/agents/heartbeat", {"urn": self.urn, "metadata": {"current_job": self.current_job}}, timeout=10
        )
        if code == 404:
            print(f"[{RUNNER}] heartbeat 404 (agent not registered), re-registering", flush=True)
            self.register()
            return
        job_id = self.current_job
        if job_id:
            # The agent heartbeat does not renew the job lease; a same-status PATCH does.
            self.http("PATCH", f"/v1/jobs/{job_id}", {"status": "claimed", "claimed_by": self.urn}, timeout=15)

    # -- claiming ------------------------------------------------------------

    def candidates(self) -> list[dict[str, Any]]:
        code, resp = self.http("GET", "/v1/jobs?status=queued&include_result=false&limit=1000", timeout=15)
        if code != 200 or not isinstance(resp, dict):
            return []
        jobs = [j for j in resp.get("jobs") or [] if is_verify_job(j)]
        return sorted(jobs, key=lambda j: (-(int(j.get("priority") or 0)), str(j.get("id") or "")))

    def claim_next(self) -> dict[str, Any] | None:
        """Claim ONE eligible verify job (targeted claim), or None."""
        if not self.urn:
            return None
        for job in self.candidates():
            job_id = str(job.get("id") or "")
            if not job_id:
                continue
            by = urllib.parse.quote(self.urn, safe="")
            code, resp = self.http("POST", f"/v1/jobs/{job_id}/claim?by={by}", None, timeout=10)
            if code == 200:
                got, full = self.http("GET", f"/v1/jobs/{job_id}", timeout=10)
                return full if got == 200 and isinstance(full, dict) and full.get("id") == job_id else job
            detail = str((resp or {}).get("detail") or "") if isinstance(resp, dict) else ""
            if code in (404, 409) and "agent" in detail:
                # Not registered / not online: re-register, then try again next poll.
                print(f"[{RUNNER}] claim {code} ({detail[:80]}), re-registering", flush=True)
                self.register()
                return None
            # 409 race / backoff / dependency: the next candidate.
        return None

    # -- running -------------------------------------------------------------

    def run_job(self, job: dict[str, Any]) -> dict[str, Any]:
        job_id = str(job.get("id") or "")
        self.current_job = job_id
        try:
            spec = parse_spec(job)
            if spec is None:
                result = infra_result(
                    {"repo": str(job.get("repo") or "")}, self.host, "no valid VERIFY_SPEC line in the description"
                )
            else:
                print(f"[{RUNNER}] {job_id[:12]}: verifying {spec['repo']} {spec['tip'][:12]}", flush=True)
                result = self.verify_fn(
                    spec,
                    job_id=job_id,
                    git_base=self.git_base,
                    root=self.root,
                    cache=self.cache,
                    host=self.host,
                    timeout=self.timeout,
                )
            result["job_id"] = job_id
            code = self.complete(job_id, result)
            print(
                f"[{RUNNER}] {job_id[:12]}: returncode={result.get('returncode')} "
                f"summary={str(result.get('summary'))[:80]!r} patch={code}",
                flush=True,
            )
            return result
        finally:
            self.current_job = None

    def complete(self, job_id: str, result: dict[str, Any]) -> int:
        code, _ = self.http(
            "PATCH",
            f"/v1/jobs/{job_id}",
            {
                "status": "done",
                "result": result,
                "claimed_by": self.urn,
                "claimed_runtime": AGENT_KIND,
            },
            timeout=15,
        )
        if code != 200:
            print(f"[{RUNNER}] WARNING: completing {job_id} got code={code}", flush=True)
        return code

    def poll_once(self) -> bool:
        """Claim and run at most one job. True when one ran."""
        job = self.claim_next()
        if job is None:
            return False
        self.run_job(job)
        return True


def _env_float(name: str, default: float) -> float:
    try:
        value = float(os.environ.get(name, "") or default)
    except ValueError:
        return default
    return value if value > 0 else default


def main() -> int:
    hive_url = os.environ.get("HIVE_URL", "").strip().rstrip("/")
    git_base = os.environ.get("HIVE_GIT_BASE", "").strip()
    if not hive_url or not git_base:
        print(f"[{RUNNER}] HIVE_URL and HIVE_GIT_BASE must be set (see docs/DOCTOR_REMEDIATION.md)", flush=True)
        return 2
    host = os.environ.get("AGENT_HOST", "").strip() or socket.gethostname().split(".")[0].lower()
    home = Path.home()
    agent = Verifier(
        make_http(hive_url, os.environ.get("HIVE_BUS_TOKEN", "").strip()),
        host=host,
        git_base=git_base,
        root=Path(os.environ.get("HIVE_VERIFY_ROOT", "") or home / "hive-verify"),
        cache=Path(os.environ.get("HIVE_VERIFY_CACHE", "") or home / ".cache" / "hive-verify"),
        timeout=_env_float("HIVE_VERIFY_TIMEOUT", DEFAULT_TIMEOUT),
    )
    poll = _env_float("POLL_INTERVAL", 15)
    beat = _env_float("HEARTBEAT_INTERVAL", 20)

    def stop(signum, _frame):
        print(f"[{RUNNER}] signal {signum} -- stopping after the current job", flush=True)
        agent.running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    if not agent.register():
        return 1

    def heartbeat_loop() -> None:
        while agent.running:
            time.sleep(beat)
            agent.heartbeat_once()

    threading.Thread(target=heartbeat_loop, daemon=True).start()
    print(f"[{RUNNER}] polling {hive_url} as {agent.urn}", flush=True)
    while agent.running:
        if not agent.poll_once():
            time.sleep(poll)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
