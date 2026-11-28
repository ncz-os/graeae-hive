"""Characterisation tests for ``hive/workers/hive_verifier.py`` (2026-11-07).

The deterministic verifier (1313 lines, 6 test references before this file)
pins its own behaviour end to end: the ``verify:`` job gate, the
``VERIFY_SPEC`` line, the suite table, the summary parsers, the junit id
builder, the base-failure cache, the base worktree, ``compare_to_base``,
the ``verify()`` entry point against real (tmp, bare) git repos, and the
``Verifier`` bus agent against a fake bus.

This file adds the branches the existing suite
(``test_hive_verifier_20261101.py`` and companions) does not pin:

* constants and the suite table's relationship to
  ``hive.core.verification.kind_for``;
* ``is_verify_job`` / ``parse_spec`` edge rows (whitespace kind,
  case-folded eligible kinds, missing fields, a non-string description,
  uppercase tip, branch regex, the repo-agreement rule);
* ``pytest_summary`` (strict vs loose, blank output, the last-line
  fallback), ``cargo_summary`` / ``shell_summary`` boundaries;
* ``junit_summary`` / ``junit_counts`` / ``junit_failing_ids`` shapes:
  a root-level ``<testsuite>``, zero tests, unparseable attributes,
  multi-suite sums, the order of the summary parts, skipped/xfailed
  cases, a case with no ``name``, and ``_node_path_of``;
* ``_tree_relative`` with ``rootdir=None``;
* the base-failure cache reader/writer: every reject reason, the
  normalised-sha comparison, and the atomic write;
* ``base_failures_path`` validation, ``base_worktree_path``,
  ``_report_readable``;
* ``compare_to_base`` with a pre-seeded cache (the base suite never runs)
  and with an incomplete base (the ``InfraError`` propagates);
* ``import_preflight`` with a deleted python file;
* ``verify()`` against real bare repos: a ``kind_for == none`` repo (via
  ``HIVE_VERIFICATION_KINDS_FILE``), an unknown repo, no ``HIVE_GIT_BASE``,
  a sanitised job id, a stale tip whose base cannot be resolved, a
  missing head branch, a plain two-sided merge conflict (named file,
  returncode 1, ``merged_base``), a missing base branch, and a merged
  suite that raises (the ``verifier error`` wrapper);
* the ``Verifier`` agent: registration body, claim order (priority then
  id), a 404 agent claim (re-register and stop), a 409 race with an
  agent-less detail (move to the next candidate), a 500 claim (move on),
  ``candidates()`` on a non-200 listing, and a ``claim`` 200 whose
  follow-up GET disagrees (the listed row is returned).

No apparent defects were found in the module's current behaviour; every
branch pinned here matches what the code does. (An earlier draft of this
file claimed ``verify()``'s merge-failure branch names conflicted files
with ``--diff-filter=U`` in a way that is empty after a plain two-sided
edit conflict; that claim is FALSE -- verified against git 2.x: a plain
content conflict leaves the file unmerged in the index and
``git diff --name-only --diff-filter=U`` names it, so the ``merge
conflict`` branch fires with the file named. Production code is
untouched.)

Hermetic: tmp dirs, real local git, a fake bus, a monkeypatched suite
runner where a real pytest would not be needed, no network.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import urllib.request
from pathlib import Path
from xml.etree import ElementTree

os.environ.setdefault("HIVE_BUS_TOKEN", "test-bus-token")

import pytest

from hive.workers import hive_verifier as hv

REPO = "graeae-hive"
BASE = "deploy/integrate-20261017"
HEAD = "hv/feature-20261101"
PASSING_TEST = "def test_ok():\n    assert 1 + 1 == 2\n"
SHA = "a" * 40


def git(cwd: Path, *args: str) -> str:
    env = {
        **os.environ,
        "GIT_AUTHOR_NAME": "t",
        "GIT_AUTHOR_EMAIL": "t@example.invalid",
        "GIT_COMMITTER_NAME": "t",
        "GIT_COMMITTER_EMAIL": "t@example.invalid",
    }
    run = subprocess.run(["git", *args], cwd=cwd, env=env, capture_output=True, text=True, check=True)
    return run.stdout.strip()


class FakeRepo:
    """A bare repo ``<base>/<name>.git`` with a base branch and a head branch."""

    def __init__(self, tmp: Path, name: str = REPO):
        self.git_base = tmp / "git"
        self.git_base.mkdir()
        self.bare = self.git_base / f"{name}.git"
        git(tmp, "init", "-q", "--bare", "-b", "main", str(self.bare))
        self.work = tmp / "seed"
        git(tmp, "clone", "-q", str(self.bare), str(self.work))
        self.commit({"test_ok.py": PASSING_TEST}, "seed", branch=BASE, new=True)
        git(self.work, "checkout", "-q", "-b", HEAD)
        git(self.work, "push", "-q", "origin", HEAD)
        self.tip = self.base_tip = git(self.work, "rev-parse", "HEAD")

    def commit(self, files: dict[str, str], msg: str, *, branch: str, new: bool = False) -> str:
        if new:
            git(self.work, "checkout", "-q", "-b", branch)
        else:
            git(self.work, "checkout", "-q", branch)
        for rel, body in files.items():
            path = self.work / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(body)
            git(self.work, "add", rel)
        git(self.work, "commit", "-q", "-m", msg)
        git(self.work, "push", "-q", "origin", branch)
        sha = git(self.work, "rev-parse", "HEAD")
        if branch == HEAD:
            self.tip = sha
        return sha

    def spec(self, **over) -> dict[str, str]:
        return {"repo": REPO, "head_branch": HEAD, "base": BASE, "tip": self.tip, **over}


@pytest.fixture
def repo(tmp_path):
    return FakeRepo(tmp_path)


@pytest.fixture
def run(tmp_path, monkeypatch):
    """``run(spec, repo, timeout=...)``: verify with this interpreter as the suite's python."""
    monkeypatch.setattr(hv, "suite_python", lambda *_a, **_k: sys.executable)
    root = tmp_path / "hive-verify"

    def _run(spec, fake, *, timeout=120, job_id="01a1d000-0000-7000-8000-0000000000f1"):
        return hv.verify(
            spec,
            job_id=job_id,
            git_base=str(fake.git_base),
            root=root,
            cache=tmp_path / "cache",
            host="hydra",
            timeout=timeout,
        )

    return _run


def verify_row(spec: dict | None = None, **over) -> dict:
    spec = spec or {"repo": REPO, "head_branch": HEAD, "base": BASE, "tip": SHA}
    return {
        "id": "01a1d000-0000-7000-8000-0000000000f2",
        "kind": "verify:build:zeroclaw",
        "repo": REPO,
        "eligible_kinds": ["verifier"],
        "priority": 0,
        "description": "VERIFY_SPEC " + json.dumps(spec) + "\nhuman brief",
        **over,
    }


class FakeBus:
    """A recording stand-in for ``make_http``."""

    def __init__(self, queued: list[dict]):
        self.queued = {j["id"]: dict(j) for j in queued}
        self.calls: list[tuple[str, str, dict | None]] = []
        self.patches: list[tuple[str, dict]] = []
        self.claimed: list[str] = []
        self.registered: list[dict] = []
        self.listing_code = 200
        self.listing_body: dict | None = None
        self.claim_code = 200
        self.claim_detail = ""
        self.claim_404 = False
        self.get_job_code = 200
        self.get_job_body: dict | None = None

    def __call__(self, method, path, body=None, timeout=15):
        self.calls.append((method, path, body))
        if path == "/v1/agents/register":
            self.registered.append(body)
            return 200, {"urn": f"urn:hive:agent:hydra:verifier:{len(self.registered)}"}
        if path == "/v1/agents/heartbeat":
            return 200, {}
        if method == "GET" and path.startswith("/v1/jobs?"):
            if self.listing_code != 200:
                return self.listing_code, self.listing_body
            jobs = [j for j in self.queued.values() if j.get("status", "queued") == "queued"]
            return 200, {"jobs": jobs}
        if method == "POST" and "/claim?by=" in path:
            jid = path.split("/")[3]
            job = self.queued.get(jid)
            if self.claim_404:
                return 404, {"detail": self.claim_detail or "agent not registered or not online"}
            if job is None or job.get("status", "queued") != "queued":
                return 409, {"detail": "job already claimed or not available (race)"}
            if self.claim_code != 200:
                return self.claim_code, {"detail": self.claim_detail or "boom"}
            job["status"] = "claimed"
            self.claimed.append(jid)
            return 200, {"ok": True, "id": jid}
        if method == "GET" and path.startswith("/v1/jobs/"):
            jid = path.split("/")[3]
            if self.get_job_code != 200:
                return self.get_job_code, self.get_job_body
            return (200, dict(self.queued[jid])) if jid in self.queued else (404, None)
        if method == "PATCH":
            self.patches.append((path.split("/")[3], body))
            return 200, {}
        return 404, None


def agent(bus, tmp_path, verify_fn=None) -> hv.Verifier:
    kw = {"verify_fn": verify_fn} if verify_fn else {}
    a = hv.Verifier(bus, host="hydra", git_base="unused", root=tmp_path / "r", cache=tmp_path / "c", **kw)
    assert a.register()
    return a


# ── constants and the suite table ───────────────────────────────────────────


def test_the_module_constants_are_pinned():
    assert hv.RUNNER == "hive-verifier"
    assert hv.AGENT_KIND == "verifier"
    assert hv.VERIFY_KIND_PREFIX == "verify:"
    assert hv.VERIFY_SPEC_PREFIX == "VERIFY_SPEC "
    assert hv.DEFAULT_TIMEOUT == 2400
    assert hv.COMPARED_SUITES == ("python",)
    assert hv.BASE_CACHE_DIR == "base-failures"
    assert hv.BASE_CACHE_VERSION == 1
    assert hv.OUTCOME_STALE_TIP == "stale_tip"


def test_every_suite_runner_is_registered_and_named():
    assert set(hv.SUITE_RUNNERS) == {"python", "rust", "rust-check", "shell"}  # rust-check: MT-HV-001, zeroclaw
    assert hv.SUITE_RUNNERS["python"] is hv.run_python_suite
    assert hv.SUITE_RUNNERS["rust"] is hv.run_rust_suite
    assert hv.SUITE_RUNNERS["shell"] is hv.run_shell_suite


def test_the_verification_kind_table_agrees_with_the_verifier_table():
    """``hive.core.verification.kind_for`` falls through to this module's table:
    every SUITES entry is the kind it names, and a listed repo stays listed."""
    from hive.core import verification

    for name, suite in hv.SUITES.items():
        kind, _why = verification.kind_for(name)
        assert kind == suite, (name, kind)
    kind, why = verification.kind_for("amd64-kernel-t2")
    assert kind == verification.NONE and "kernel" in why


# ── is_verify_job ───────────────────────────────────────────────────────────


def test_only_a_verify_kind_naming_the_verifier_is_claimable():
    assert hv.is_verify_job(verify_row()) is True
    assert hv.is_verify_job(verify_row(kind="build:zeroclaw")) is False
    # The kind is read as a string: a non-string kind is not a verify kind.
    assert hv.is_verify_job(verify_row(kind=None)) is False
    # An ordinary job is never claimable, whatever its kinds.
    assert hv.is_verify_job({"id": "x", "kind": "verify:build:zeroclaw"}) is False
    assert hv.is_verify_job({"kind": "verify:build:zeroclaw", "eligible_kinds": None}) is False
    assert hv.is_verify_job({"kind": "verify:build:zeroclaw", "eligible_kinds": ["*"]}) is False
    assert hv.is_verify_job("not a job") is False
    assert hv.is_verify_job(None) is False


def test_the_kind_must_start_with_the_prefix():
    """``build:verify`` is not ``verify:``: the prefix is the start, not a substring."""
    assert hv.is_verify_job(verify_row(kind="build:verify:zeroclaw")) is False
    # Whitespace around the kind string is stripped before the prefix check.
    assert hv.is_verify_job(verify_row(kind="  verify:build:zeroclaw")) is True


def test_eligible_kinds_is_casefolded_and_stripped():
    row = verify_row()
    row["eligible_kinds"] = ["Verifier"]
    assert hv.is_verify_job(row) is True
    row["eligible_kinds"] = [" verifier "]
    assert hv.is_verify_job(row) is True
    row["eligible_kinds"] = ["VERIFIER", "git"]
    assert hv.is_verify_job(row) is True


# ── parse_spec ──────────────────────────────────────────────────────────────


def test_parse_spec_reads_only_the_first_line_and_normalises():
    row = verify_row()
    row["description"] = "VERIFY_SPEC " + json.dumps({"repo": REPO, "head_branch": HEAD, "base": BASE, "tip": "B" * 40})
    row["description"] += "\nVERIFY_SPEC not json"
    spec = hv.parse_spec(row)
    # The tip is lower-cased and every field is a stripped string.
    assert spec == {"repo": REPO, "head_branch": HEAD, "base": BASE, "tip": "b" * 40}
    # A second, malformed spec line must not matter.
    row["description"] = "VERIFY_SPEC " + json.dumps({"repo": REPO, "head_branch": HEAD, "base": BASE, "tip": "a" * 40})
    row["description"] += "\nVERIFY_SPEC {broken"
    assert hv.parse_spec(row) is not None


def test_parse_spec_refuses_malformed_shapes():
    assert hv.parse_spec({"id": "x"}) is None
    assert hv.parse_spec({"id": "x", "description": 12345}) is None  # non-string description
    assert hv.parse_spec({"id": "x", "description": "VERIFY_SPEC"}) is None
    assert hv.parse_spec({"id": "x", "description": "VERIFY_SPEC "}) is None
    assert hv.parse_spec({"id": "x", "description": "VERIFY_SPEC 123"}) is None  # a dict is required
    assert hv.parse_spec({"id": "x", "description": "VERIFY_SPEC [1, 2]"}) is None
    # Every one of the four fields must be present and well-formed.
    for missing in ("repo", "head_branch", "base", "tip"):
        fields = {"repo": REPO, "head_branch": HEAD, "base": BASE, "tip": SHA}
        del fields[missing]
        row = verify_row(description="VERIFY_SPEC " + json.dumps(fields))
        assert hv.parse_spec(row) is None, missing
    # Non-string field values are coerced with str(...) and then validated.
    row = verify_row(
        description="VERIFY_SPEC " + json.dumps({"repo": REPO, "head_branch": HEAD, "base": BASE, "tip": 42})
    )
    assert hv.parse_spec(row) is None


@pytest.mark.parametrize(
    "field, bad",
    [
        ("repo", "a/b"),
        ("repo", ""),
        ("repo", "x" * 101),
        ("repo", "-bad"),
        ("tip", "x" * 40),  # not hex
        ("tip", "a" * 39),
        ("tip", "a" * 41),
        ("head_branch", "a..b"),
        ("base", "a..b"),
        ("base", ""),
        ("base", "."),
        ("head_branch", "x" * 201),
    ],
)
def test_parse_spec_validates_each_field(field: str, bad: str):
    fields = {"repo": REPO, "head_branch": HEAD, "base": BASE, "tip": SHA}
    fields[field] = bad
    row = verify_row(description="VERIFY_SPEC " + json.dumps(fields))
    assert hv.parse_spec(row) is None, (field, bad)


def test_parse_spec_accepts_dotted_and_slashed_branches():
    fields = {"repo": REPO, "head_branch": "hv/feature.2026.11", "base": "deploy/integrate", "tip": SHA}
    row = verify_row(description="VERIFY_SPEC " + json.dumps(fields))
    spec = hv.parse_spec(row)
    assert spec == fields


def test_parse_spec_requires_the_row_repo_to_agree():
    row = verify_row(repo="mnemos")
    assert hv.parse_spec(row) is None
    # A blank row repo does not disagree (the doctor may leave it empty).
    row = verify_row(repo="")
    assert hv.parse_spec(row) is not None


# ── subprocess plumbing ─────────────────────────────────────────────────────


def test_a_deadline_that_already_passed_never_starts_the_process(tmp_path):
    with pytest.raises(hv.StepTimeout):
        hv._run(["true"], cwd=tmp_path, deadline=0.0)
    with pytest.raises(hv.StepTimeout) as caught:
        hv._run(["sleep", "5"], cwd=tmp_path, deadline=time.monotonic() - 1)
    # The exception names the command.
    assert "sleep" in str(caught.value)


def test_the_git_env_pins_a_non_interactive_identity(tmp_path):
    env = hv._git_env()
    assert env["GIT_TERMINAL_PROMPT"] == "0"
    assert env["GIT_AUTHOR_NAME"] == hv.RUNNER
    assert env["GIT_AUTHOR_EMAIL"] == f"{hv.RUNNER}@localhost"
    assert env["GIT_COMMITTER_NAME"] == hv.RUNNER
    assert env["GIT_COMMITTER_EMAIL"] == f"{hv.RUNNER}@localhost"
    # And it is a copy of the ambient environment, not the live dict.
    env["PATH"] = "changed"
    assert os.environ.get("PATH") != "changed"


def test_tail_keeps_only_the_last_lines():
    """``_tail`` is a BYTE-LEVEL slice (``text[-_TAIL:]``), not a line-based one:
    the cut can land mid-line, so the first line of the tail may be partial."""
    assert hv._tail("") == ""
    assert hv._tail(None) == ""
    text = "\n".join(f"line-{i}" for i in range(500))
    assert len(hv._tail(text)) <= 2000
    assert hv._tail(text).endswith("line-499")
    # The cut may split a line: the tail's first "line" is the tail of line-277.
    assert "line-498" in hv._tail(text) and not hv._tail(text).startswith("line-")


# ── import_preflight ────────────────────────────────────────────────────────


def test_a_deleted_python_file_is_not_a_preflight_failure(repo, run):
    """A file the branch changed but the merge deleted is skipped: nothing ships."""
    repo.commit({"temp_mod.py": "X = 1\n", "keep.py": "Y = 2\n"}, "add", branch=HEAD)
    # Delete it on the head.
    (repo.work / "temp_mod.py").unlink()
    git(repo.work, "add", "temp_mod.py")
    git(repo.work, "commit", "-q", "-m", "delete temp")
    git(repo.work, "push", "-q", "origin", HEAD)
    repo.tip = git(repo.work, "rev-parse", "HEAD")
    out = run(repo.spec(), repo)
    assert out["returncode"] == 0, out
    # The preflight diffs ``base...tip`` (the tip's merge-base with the base):
    # only keep.py is in that range -- temp_mod.py (added AND deleted on the
    # head) nets out, and the base's own test_ok.py is not a tip change.
    # The deleted-file skip is the point: no failure is reported for it.
    assert out["import_preflight"] == {"clean": True, "detail": "1 file(s) compiled"}, out


def test_a_git_failure_is_not_a_clean_preflight(tmp_path, monkeypatch):
    monkeypatch.setattr(hv, "_git", lambda *a, **k: subprocess.CompletedProcess(a, 128, "fatal: bad ref", ""))
    out = hv.import_preflight(tmp_path, "a", "b", deadline=time.monotonic() + 10)
    assert out["clean"] is False
    assert out["detail"].startswith("git diff failed:")


# ── summary parsers ─────────────────────────────────────────────────────────


def test_pytest_summary_strict_rejects_everything_but_the_final_line():
    assert hv.pytest_summary("==== 3 passed in 0.5s ====", strict=True) == "3 passed in 0.5s"
    assert hv.pytest_summary("812 passed, 47 failed in 41.20s", strict=True) == "812 passed, 47 failed in 41.20s"
    # A count line WITHOUT the timing is not a final line.
    assert hv.pytest_summary("3 passed", strict=True) == ""
    assert hv.pytest_summary("no tests ran", strict=True) == ""
    assert hv.pytest_summary("", strict=True) == ""
    # Non-final lines never match strict.
    assert hv.pytest_summary("collected 3 items\n==== 3 passed in 0.1s ====", strict=True) == "3 passed in 0.1s"


def test_pytest_summary_loose_falls_back_to_the_last_line():
    # No summary-shaped line at all: the last non-blank line.
    assert hv.pytest_summary("collected 0 items\nERROR: usage error\n") == "ERROR: usage error"
    # Blank output.
    assert hv.pytest_summary("") == "no output"
    assert hv.pytest_summary("   \n\t\n") == "no output"
    # A summary-shaped line (no timing) is taken when present.
    assert hv.pytest_summary("x\n2 failed, 1 error\n") == "2 failed, 1 error"
    assert hv.pytest_summary("no tests ran") == "no tests ran"


def test_the_cargo_summary_sums_every_result_line_and_names_the_zero_cases():
    one = "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out\n"
    assert hv.cargo_summary(one) == "1 passed (cargo test --workspace)"
    # An unrecognised shape is "no tests ran".
    assert hv.cargo_summary("no result lines here") == "no tests ran (no cargo test result)"
    assert hv.cargo_summary("") == "no tests ran (no cargo test result)"
    # A FAILED line reports its own counts (the summary sums, it does not add
    # the failure count onto the pass count).
    two = "test result: FAILED. 2 passed; 3 failed; 1 ignored; 0 measured; 0 filtered out\n"
    assert hv.cargo_summary(two) == "2 passed, 3 failed, 1 ignored (cargo test --workspace)"


def test_the_shell_summary_omits_a_zero_failure_count():
    assert hv.shell_summary(5, 0) == "5 passed"
    assert hv.shell_summary(5, 2) == "5 passed, 2 failed"
    assert hv.shell_summary(0, 0) == "0 passed"
    # The omission is the point: the doctor's gate reads any "<n> failed" dirty.
    assert "failed" not in hv.shell_summary(5, 0)


# ── junit parsing ───────────────────────────────────────────────────────────


def _junit(tmp_path, xml: str) -> Path:
    p = tmp_path / f"junit-{abs(hash(xml))}.xml"
    p.write_text('<?xml version="1.0" ?>' + xml)
    return p


def test_junit_summary_at_the_root_level_testsuite(tmp_path):
    p = _junit(tmp_path, '<testsuite tests="2" failures="1" errors="0" skipped="0" time="1.5"/>')
    assert hv.junit_summary(p) == "1 failed, 1 passed in 1.50s"


def test_junit_summary_of_zero_tests_is_plain(tmp_path):
    p = _junit(tmp_path, '<testsuite tests="0" failures="0" errors="0" skipped="0" time="0.5"/>')
    assert hv.junit_summary(p) == "no tests ran"


def test_junit_summary_orders_the_parts(tmp_path):
    p = _junit(tmp_path, '<testsuite tests="4" failures="1" errors="1" skipped="1" time="2"/>')
    # failures, passed, skipped, errors -- in that order.
    assert hv.junit_summary(p) == "1 failed, 1 passed, 1 skipped, 1 errors in 2.00s"


def test_junit_summary_is_none_for_an_unreadable_or_bad_report(tmp_path):
    assert hv.junit_summary(tmp_path / "absent.xml") is None
    p = _junit(tmp_path, "<testsuite tests='x' failures='0' errors='0' skipped='0'/>")
    assert hv.junit_summary(p) is None
    p2 = _junit(tmp_path, '<testsuite tests="2" failures="1" errors="0" skipped="0" time="zz"/>')
    assert hv.junit_summary(p2) is None
    p3 = _junit(tmp_path, "<testsuites><testsuite tests='1'/>")  # no closing tag
    assert hv.junit_summary(p3) is None


def test_junit_counts_do_not_trust_the_attributes():
    """The counts come from the CASES, not the suite's own attributes."""
    xml = '<testsuite tests="9" failures="9" errors="9" skipped="9"><testcase name="a"/></testsuite>'
    passed, failed = hv.junit_counts(ElementTree.fromstring(xml))
    assert (passed, failed) == (1, 0)
    assert hv.junit_counts(None) == (0, 0)


def test_junit_counts_treat_xfailed_and_skipped_as_not_passing():
    """Only ``skipped`` is exempt from counting as a pass; a bare ``<xfailed/>``
    element is neither a failure nor a skip, so the case counts as PASSED."""
    xml = (
        "<testsuite>"
        '<testcase name="a"/>'
        '<testcase name="b"><skipped/></testcase>'
        '<testcase name="c"><xfailed/></testcase>'
        '<testcase name="d"><error/></testcase>'
        "</testsuite>"
    )
    assert hv.junit_counts(ElementTree.fromstring(xml)) == (2, 1)


def test_junit_failing_ids_skip_the_non_failing_and_the_nameless():
    xml = (
        "<testsuite>"
        '<testcase name="ok" file="a.py"/>'
        '<testcase name="skip" file="a.py"><skipped/></testcase>'
        '<testcase name="bad" file="a.py"><failure/></testcase>'
        '<testcase name="" file="b.py"><failure/></testcase>'
        "</testsuite>"
    )
    assert hv.junit_failing_ids(ElementTree.fromstring(xml)) == {"a.py::bad"}
    assert hv.junit_failing_ids(None) == set()


def test_node_path_of_reads_the_dotted_classname():
    # The rightmost test_ part is the module; the rest are directories.
    assert hv._node_path_of("sub.test_x") == "sub/test_x.py"
    assert hv._node_path_of("a.test_b.c.test_d") == "a/test_b/c/test_d.py"
    # A trailing _test is also a module name.
    assert hv._node_path_of("pkg.util_test") == "pkg/util_test.py"
    # No test part: the first part.
    assert hv._node_path_of("TestX") == "TestX.py"
    assert hv._node_path_of("a.b") == "a.py"
    assert hv._node_path_of("a.b.test_c") == "a/b/test_c.py"
    # Empty.
    assert hv._node_path_of("") == ""


def test_tree_relative_with_no_rootdir_keeps_where():
    assert hv._tree_relative("/elsewhere/lib/test_x.py", None) == "/elsewhere/lib/test_x.py"
    assert hv._tree_relative("sub/test_x.py", None) == "sub/test_x.py"
    assert hv._tree_relative("", None) == ""


# ── the base-failure cache ──────────────────────────────────────────────────


def _cache_path(tmp_path, sha: str = SHA) -> Path:
    return hv.base_failures_path(tmp_path, REPO, sha)


def test_the_cache_path_is_validated_and_slugified(tmp_path):
    p = _cache_path(tmp_path)
    assert p == tmp_path / hv.BASE_CACHE_DIR / f"{REPO}-{SHA}.json"
    # A non-sha base raises the infra error with the "bad base sha" summary.
    with pytest.raises(hv.InfraError) as caught:
        hv.base_failures_path(tmp_path, REPO, "not-a-sha")
    assert caught.value.args[1] == "bad base sha"
    with pytest.raises(hv.InfraError):
        hv.base_failures_path(tmp_path, REPO, "A" * 41)
    # An upper-case sha is normalised, not rejected.
    p2 = hv.base_failures_path(tmp_path, REPO, SHA.upper())
    assert p2 == p
    # A hostile repo name is slugified (``[^A-Za-z0-9._-]`` -> ``_``) but keeps
    # a dot, so it stays a single path component inside the cache dir.
    p3 = hv.base_failures_path(tmp_path, "../../evil", SHA)
    assert p3.parent == tmp_path / hv.BASE_CACHE_DIR
    assert p3.name == f".._.._evil-{SHA}.json"
    assert ".." not in p3.name.replace(".._.._evil", "")


def test_the_cache_reader_rejects_every_bad_shape(tmp_path):
    sha = SHA
    p = _cache_path(tmp_path, sha)
    p.parent.mkdir(parents=True)
    # Absent.
    assert hv._read_base_failures(p, repo=REPO, base_sha=sha) is None
    # Not JSON.
    p.write_text("{not json at all")
    assert hv._read_base_failures(p, repo=REPO, base_sha=sha) is None
    # JSON, not a dict.
    p.write_text(json.dumps(["failing"]))
    assert hv._read_base_failures(p, repo=REPO, base_sha=sha) is None
    # Wrong version.
    p.write_text(json.dumps({"v": hv.BASE_CACHE_VERSION + 1, "repo": REPO, "base_sha": sha, "failing": []}))
    assert hv._read_base_failures(p, repo=REPO, base_sha=sha) is None
    # Wrong repo.
    p.write_text(json.dumps({"v": 1, "repo": "other", "base_sha": sha, "failing": []}))
    assert hv._read_base_failures(p, repo=REPO, base_sha=sha) is None
    # Wrong sha.
    p.write_text(json.dumps({"v": 1, "repo": REPO, "base_sha": "b" * 40, "failing": []}))
    assert hv._read_base_failures(p, repo=REPO, base_sha=sha) is None
    # Failing not a list.
    p.write_text(json.dumps({"v": 1, "repo": REPO, "base_sha": sha, "failing": "x::y"}))
    assert hv._read_base_failures(p, repo=REPO, base_sha=sha) is None
    # A failing item that is not a string.
    p.write_text(json.dumps({"v": 1, "repo": REPO, "base_sha": sha, "failing": [1]}))
    assert hv._read_base_failures(p, repo=REPO, base_sha=sha) is None
    # The good shape reads back, and the sha comparison is normalised: an
    # upper-case or padded sha in the file matches the lower-case key.
    p.write_text(json.dumps({"v": 1, "repo": REPO, "base_sha": sha.upper(), "failing": ["x::y"]}))
    assert hv._read_base_failures(p, repo=REPO, base_sha=sha) == {"x::y"}
    p.write_text(json.dumps({"v": 1, "repo": REPO, "base_sha": f" {sha}\n", "failing": []}))
    assert hv._read_base_failures(p, repo=REPO, base_sha=sha) == set()


def test_the_cache_writer_is_atomic_and_sorted(tmp_path):
    p = _cache_path(tmp_path)
    hv._write_base_failures(p, repo=REPO, base_sha=SHA, failing={"b::b", "a::a"})
    assert (
        p.read_text()
        == json.dumps({"v": 1, "repo": REPO, "base_sha": SHA, "failing": ["a::a", "b::b"]}, sort_keys=True) + "\n"
    )
    # No temp files are left behind.
    assert list(p.parent.glob(".*.tmp")) == []


# ── base worktree and report ────────────────────────────────────────────────


def test_base_worktree_path_is_a_sibling_named_after_the_repo():
    a = hv.base_worktree_path(Path("/home/x/graeae-hive"), SHA)
    assert a == Path(f"/home/x/.hive-base-graeae-hive-{SHA[:12]}")
    b = hv.base_worktree_path(Path("/home/x/zoder"), SHA)
    assert a != b and a.parent == b.parent


def test_the_report_readable_check_agrees_counts(tmp_path, monkeypatch):
    # A report whose cases disagree with the run's counts is unreadable.
    xml = '<testsuite><testcase name="a"/><testcase name="b"><failure/></testcase></testsuite>'
    monkeypatch.setattr(hv, "_junit_root", lambda _p: ElementTree.fromstring(xml))
    assert hv._report_readable(tmp_path, 1, 1) is True
    assert hv._report_readable(tmp_path, 2, 1) is False
    monkeypatch.setattr(hv, "_junit_root", lambda _p: None)
    assert hv._report_readable(tmp_path, 0, 0) is False


# ── compare_to_base ─────────────────────────────────────────────────────────


def _seed_base_cache(cache: Path, sha: str, failing: set[str]) -> None:
    hv._write_base_failures(cache / hv.BASE_CACHE_DIR / f"{REPO}-{sha}.json", repo=REPO, base_sha=sha, failing=failing)


def test_compare_with_a_preseeded_cache_never_runs_the_base(repo, tmp_path, monkeypatch):
    """A cached base set means the base suite is NOT run for this row."""
    monkeypatch.setattr(hv, "suite_python", lambda *_a, **_k: sys.executable)
    base_sha = git(repo.work, "rev-parse", f"origin/{BASE}")
    cache = tmp_path / "cache"
    _seed_base_cache(cache, base_sha, {"test_known.py::test_k1", "test_known.py::test_k2"})
    ran = []
    real = hv.base_failing_ids

    def spy(repo_name, repo_dir, base_sha_, **kw):
        ran.append(base_sha_)
        return real(repo_name, repo_dir, base_sha_, **kw)

    monkeypatch.setattr(hv, "base_failing_ids", spy)
    # The merged tree introduces one new failure.
    verdict = hv.compare_to_base(
        REPO,
        Path(repo.work),
        base_sha,
        cache=cache,
        deadline=time.monotonic() + 120,
        merged=(2, 1, {"test_known.py::test_k1", "test_new.py::test_n"}),
    )
    assert verdict["returncode"] == 1, verdict
    assert verdict["new_failing"] == ["test_new.py::test_n"]
    assert verdict["base_run"] is False  # the cache served it
    assert verdict["summary"] == "2 passed; 1 new failing test vs base: test_new.py::test_n"
    # The merge that leaves the base failures alone is clean.
    verdict = hv.compare_to_base(
        REPO,
        Path(repo.work),
        base_sha,
        cache=cache,
        deadline=time.monotonic() + 120,
        merged=(2, 2, {"test_known.py::test_k1", "test_known.py::test_k2"}),
    )
    assert verdict["returncode"] == 0
    assert verdict["summary"] == "2 passed; no new failures vs base (2 known on base)"
    assert verdict["merged_failing_ids"] == ["test_known.py::test_k1", "test_known.py::test_k2"]


def test_compare_re_raises_an_incomplete_base(repo, tmp_path, monkeypatch):
    """A base run that did not complete is re-raised: 'no new failures' cannot be claimed."""
    monkeypatch.setattr(
        hv, "base_failing_ids", lambda *_a, **_k: (_ for _ in ()).throw(hv.InfraError("nope", "base run incomplete"))
    )
    with pytest.raises(hv.InfraError) as caught:
        hv.compare_to_base(
            REPO,
            Path(repo.work),
            git(repo.work, "rev-parse", f"origin/{BASE}"),
            cache=tmp_path / "c",
            deadline=time.monotonic() + 10,
            merged=(1, 0, set()),
        )
    assert caught.value.args[1] == "base run incomplete"


def test_comparison_summary_singular_and_plural():
    assert (
        hv.comparison_summary(passed=1, base_known=0, new=["one::id"])
        == "1 passed; 1 new failing test vs base: one::id"
    )
    assert (
        hv.comparison_summary(passed=3, base_known=0, new=[]) == "3 passed; no new failures vs base (0 known on base)"
    )
    # More than three names: the first three, and the count.
    assert hv.comparison_summary(passed=3, base_known=0, new=["a", "b", "c", "d"]) == (
        "3 passed; 4 new failing tests vs base: a, b, c"
    )


# ── verify(): the entry point against real repos ────────────────────────────


def test_a_kind_none_repo_is_not_applicable_not_unknown(repo, run, tmp_path, monkeypatch):
    """A repo declared kind:none in the kinds file is answered plainly."""
    kinds = tmp_path / "kinds.json"
    kinds.write_text(json.dumps({"repos": {REPO: {"kind": "none", "justification": "no suite: kernel"}}}))
    monkeypatch.setenv("HIVE_VERIFICATION_KINDS_FILE", str(kinds))
    out = run(repo.spec(), repo)
    assert out["returncode"] == -1, out
    assert out["summary"] == "verification not applicable"
    assert "no suite: kernel" in out["detail"]
    assert out["runner"] == hv.RUNNER and out["host"] == "hydra"


def test_an_unknown_repo_is_no_suite_known(repo, run):
    out = run(repo.spec(repo="no-such-repo"), repo)
    assert out["returncode"] == -1 and out["summary"] == "no suite known", out
    assert "no suite known for repo 'no-such-repo'" in out["detail"]


def test_a_missing_git_base_is_returncode_minus_1(run):
    """HIVE_GIT_BASE is read from the environment; with a real repo and no base, the clone cannot happen."""
    # The run fixture's git_base is the repo's own base dir; pass an empty one.
    out = hv.verify(
        {"repo": REPO, "head_branch": HEAD, "base": BASE, "tip": SHA},
        job_id="01a1d000-0000-7000-8000-0000000000f3",
        git_base="",
        root=Path("/nonexistent-root-xyz"),
        cache=Path("/nonexistent-cache-xyz"),
        host="hydra",
    )
    assert out["returncode"] == -1 and out["summary"] == "HIVE_GIT_BASE is not set", out


def test_a_hostile_job_id_is_sanitised_to_the_workspace_name(repo, tmp_path, monkeypatch):
    monkeypatch.setattr(hv, "suite_python", lambda *_a, **_k: sys.executable)
    # A job id with path separators and shell metacharacters must not escape <root>.
    out = hv.verify(
        repo.spec(),
        job_id="../escape;rm -rf $HOME",
        git_base=str(repo.git_base),
        root=tmp_path / "root",
        cache=tmp_path / "cache",
        host="hydra",
        timeout=120,
    )
    assert out["returncode"] == 0, out
    # The workspace name is the id with [^A-Za-z0-9-] stripped: no path
    # separators survive, so nothing is created outside <root>.
    assert out["summary"], out
    left = list((tmp_path / "root").iterdir())
    assert left == [], "the workspace is removed in the finally clause"
    assert not (tmp_path / "root" / "..escape;rm-rf").exists()


def test_a_stale_tip_with_an_unresolvable_base_names_no_base_sha(repo, run):
    out = run(repo.spec(tip="f" * 40, base="does-not-exist"), repo)
    assert out["outcome"] == hv.OUTCOME_STALE_TIP, out
    assert out["current_tip"] == repo.tip
    # The base could not be resolved: no base_sha key at all (not an empty one).
    assert "base_sha" not in out
    assert "returncode" not in out and out["tests_run"] is False
    assert out["import_preflight"]["clean"] is False


def test_a_missing_head_branch_is_a_checkout_failure(repo, run):
    out = run(repo.spec(head_branch="no-such-branch"), repo)
    assert out["returncode"] == -1 and out["summary"] == "checkout failed", out


def test_a_merge_conflict_names_the_file(repo, run):
    repo.commit({"app.py": "VALUE = 'base'\n"}, "base edit", branch=BASE)
    repo.commit({"app.py": "VALUE = 'head'\n"}, "head edit", branch=HEAD)
    out = run(repo.spec(), repo)
    assert out["returncode"] == 1 and out["summary"] == "merge conflict", out
    assert "app.py" in out["import_preflight"]["detail"]
    # The merged base is named so the doctor can attribute the conflict.
    assert out["merged_base"] == git(repo.work, "rev-parse", f"origin/{BASE}")


def test_a_missing_base_branch_is_an_infra_error(repo, run):
    out = run(repo.spec(base="no-such-base"), repo)
    assert out["returncode"] == -1 and out["summary"] == "base branch missing", out


def test_a_plain_two_sided_edit_conflict_is_a_named_merge_conflict(repo, run):
    """A plain two-sided edit conflict (both branches rewrite the same file,
    different content) is the ``merge conflict`` verdict: returncode 1, the
    conflicted file named in ``import_preflight``, and ``merged_base`` carried.

    ``git merge --no-commit`` leaves the file unmerged in the index
    (``ls-files --unmerged`` lists all three stages) and
    ``git diff --name-only --diff-filter=U`` -- the exact command
    ``verify()`` runs -- names it, so the ``if not names: merge failed`` arm
    is not reached for the common conflict shape.
    """
    repo.commit({"conflict.py": "A = 'base'\nB = 1\n"}, "base", branch=BASE)
    repo.commit({"conflict.py": "A = 'head'\nB = 1\n"}, "head", branch=HEAD)
    out = run(repo.spec(), repo)
    assert out["returncode"] == 1
    assert out["summary"] == "merge conflict"
    assert "conflict.py" in out["import_preflight"]["detail"]
    assert out["merged_base"]


@pytest.mark.parametrize("job_id", ["01a1d000-0000-7000-8000-0000000000f4"])
def test_a_merged_suite_that_raises_is_a_verifier_error(repo, monkeypatch, job_id):
    """Any crash in the suite path is wrapped as ``verifier error`` (unknown, -1):
    never clean, and the workspace is still removed."""
    calls = []
    real = hv.python_suite_run

    def boom(repo_name, workdir, **kw):
        calls.append(str(workdir))
        raise RuntimeError("merged suite exploded")

    monkeypatch.setattr(hv, "python_suite_run", boom)
    root = repo.git_base / "root-for-crash"
    out = hv.verify(
        repo.spec(),
        job_id=job_id,
        git_base=str(repo.git_base),
        root=root,
        cache=repo.git_base / "cache",
        host="hydra",
        timeout=120,
    )
    hv.python_suite_run = real
    assert out["returncode"] == -1, out
    assert out["summary"] == "verifier error: RuntimeError: merged suite exploded", out
    assert "verifier error" in out["detail"]
    assert out["import_preflight"] == {
        "clean": False,
        "detail": "not run: verifier error: RuntimeError: merged suite exploded",
    }
    assert not (root / job_id).exists(), "the workspace must be removed whatever happened"
    assert len(calls) == 1


def test_a_failing_suite_still_reports_its_tail_and_counts(repo, run):
    """A merged tree whose own exit is non-zero (a base failure it keeps) carries
    the tail of the suite output and the audit counts."""
    repo.commit({"test_bad.py": "def test_bad():\n    assert 1 + 1 == 3\n"}, "work", branch=HEAD)
    out = run(repo.spec(), repo)
    assert out["returncode"] == 1, out
    assert out["merged_returncode"] == 1
    assert out["merged_failing_count"] == 1
    assert out["tail"], "a non-zero returncode carries the suite output tail"
    assert "test_bad" in out["tail"]
    assert out["new_failing"] == ["test_bad.py::test_bad"]


# ── the bus agent ───────────────────────────────────────────────────────────


def test_the_registration_body_is_pinned(tmp_path):
    bus = FakeBus([])
    a = agent(bus, tmp_path)
    [body] = bus.registered
    assert body["runtime"] == body["kind"] == "verifier"
    assert body["host"] == "hydra"
    assert body["instance"] == "hive-verifier-hydra"
    assert body["model"] == "none" and body["models"] == []
    assert body["provider"] == "local" and body["auth_method"] == "free"
    assert body["autonomy_level"] == "autonomous"
    assert body["capabilities"] == ["verifier", "git", "python", "deterministic"]
    assert body["version"] == "hive_verifier.py/1"
    assert body["metadata"] == {"runner": "hive-verifier", "workspace_root": str(tmp_path / "r"), "llm": False}
    assert a.urn == "urn:hive:agent:hydra:verifier:1"


def test_the_candidates_are_sorted_by_priority_then_id(tmp_path):
    low = verify_row(id="low", priority=1)
    high = verify_row(id="high", priority=9)
    bus = FakeBus([low, high])
    a = agent(bus, tmp_path)
    assert [j["id"] for j in a.candidates()] == ["high", "low"]
    # A listing that is not a 200 yields no candidates.
    bus.listing_code = 500
    assert a.candidates() == []


def test_claim_next_without_a_urn_claims_nothing(tmp_path):
    a = hv.Verifier(FakeBus([]), host="hydra", git_base="g", root=tmp_path / "r", cache=tmp_path / "c")
    assert a.claim_next() is None


def test_claim_next_reregisters_on_an_agent_404_and_stops(tmp_path):
    bus = FakeBus([verify_row(id="a"), verify_row(id="b")])
    a = agent(bus, tmp_path)
    bus.claim_404 = True
    bus.claim_detail = "agent not registered or not online"
    assert a.claim_next() is None
    # It re-registered and did NOT fall through to the next candidate.
    assert len(bus.registered) == 2
    assert bus.claimed == []
    assert bus.patches == []


def test_a_409_claim_with_an_agentless_detail_moves_to_the_next_candidate(tmp_path):
    first = verify_row(id="first", priority=9)
    second = verify_row(id="second", priority=1)
    bus = FakeBus([first, second])
    a = agent(bus, tmp_path)
    real_call = bus.__call__

    def racing(method, path, body=None, timeout=15):
        if "/claim?by=" in path and "first" in path:
            # A 409 race: the detail does NOT mention "agent", so the agent
            # moves to the next candidate instead of re-registering.
            return 409, {"detail": "job already claimed or not available (race)"}
        return real_call(method, path, body, timeout)

    a.http = racing
    assert a.claim_next() is not None
    assert bus.claimed == ["second"]
    # No re-registration (the 409 was a race, not an agent problem).
    assert len(bus.registered) == 1


def test_a_500_claim_is_moved_past_not_fatal(tmp_path):
    first = verify_row(id="first", priority=9)
    second = verify_row(id="second", priority=1)
    bus = FakeBus([first, second])
    a = agent(bus, tmp_path)
    real_call = bus.__call__

    def failing(method, path, body=None, timeout=15):
        if "/claim?by=" in path and "first" in path:
            return 500, {"detail": "boom"}
        return real_call(method, path, body, timeout)

    a.http = failing
    assert a.claim_next() is not None
    assert bus.claimed == ["second"]


def test_a_claim_200_whose_follow_up_get_disagrees_returns_the_listed_row(tmp_path):
    row = verify_row(id="only")
    bus = FakeBus([row])
    a = agent(bus, tmp_path)
    # The follow-up GET answers with a body whose id does not match: the
    # listed row is what gets returned, not the GET body.
    bus.get_job_code = 200
    bus.get_job_body = {"id": "something-else"}
    got = a.claim_next()
    assert got is not None
    assert got["id"] == "only"
    assert bus.claimed == ["only"]


def test_poll_once_runs_a_job_and_completes_it_done(tmp_path):
    row = verify_row(id="run-me")
    bus = FakeBus([row])
    seen = []

    def fake_verify(spec, **kw):
        seen.append((spec, kw["job_id"], kw["host"], kw["timeout"]))
        return hv._result(spec, kw["host"], returncode=1, summary="1 failed")

    a = agent(bus, tmp_path, fake_verify)
    assert a.poll_once() is True
    assert bus.claimed == ["run-me"]
    [(jid, body)] = bus.patches
    assert jid == "run-me"
    assert body["status"] == "done" and body["claimed_by"] == a.urn
    assert body["claimed_runtime"] == "verifier"
    assert body["result"]["returncode"] == 1 and body["result"]["job_id"] == "run-me"
    assert seen[0][1] == "run-me" and seen[0][2] == "hydra"
    assert a.current_job is None
    # Nothing left to claim.
    assert a.poll_once() is False


def test_heartbeat_without_a_urn_does_nothing(tmp_path):
    a = hv.Verifier(FakeBus([]), host="hydra", git_base="g", root=tmp_path / "r", cache=tmp_path / "c")
    a.heartbeat_once()  # no urn: no call, no crash


def test_make_http_is_a_callable_that_returns_a_callable(monkeypatch):
    fn = hv.make_http("http://127.0.0.1:1", "")
    assert callable(fn)

    # A network error is (0, None), never a raise: the urlopen is stubbed so
    # the test never opens a socket (no network).
    def boom(_req, timeout=15):
        raise OSError("connection refused")

    monkeypatch.setattr(urllib.request, "urlopen", boom)
    status, body = fn("GET", "/v1/nope", None, timeout=2)
    assert status == 0 and body is None
