"""The deterministic verifier (hive/workers/hive_verifier.py, 2026-11-01).

The doctor's gates used to come from an LLM agent that never emitted a
readable result, so no gate record was ever written. The verifier runs the
same check with no model: clone, exact tip, merge the base, import preflight,
the repo's suite. These tests use a real (tmp, bare) git repo and a fake bus.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from xml.etree import ElementTree

os.environ.setdefault("HIVE_BUS_TOKEN", "test-bus-token")

import pytest

from hive.workers import doctor_remediation as dr
from hive.workers import hive_verifier as hv

REPO = "graeae-hive"
BASE = "deploy/integrate-20261017"
HEAD = "hv/feature-20261101"

PASSING_TEST = "def test_ok():\n    assert 1 + 1 == 2\n"
FAILING_TEST = "def test_bad():\n    assert 1 + 1 == 3\n"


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
        self.commit({"app.py": "VALUE = 1\n", "test_app.py": PASSING_TEST}, "seed", branch=BASE, new=True)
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

    def _run(spec, fake, *, timeout=120, job_id="01a1d000-0000-7000-8000-000000000001"):
        out = hv.verify(
            spec,
            job_id=job_id,
            git_base=str(fake.git_base),
            root=root,
            cache=tmp_path / "cache",
            host="hydra",
            timeout=timeout,
        )
        # The workspace is removed whatever happened.
        assert not (root / job_id).exists()
        return out

    return _run


def gate_record_of(result: dict) -> dict | None:
    job = {
        "id": "01a1d000-0000-7000-8000-000000000001",
        "kind": dr.VERIFY_KIND,
        "status": "done",
        "repo": REPO,
        "eligible_kinds": ["verifier"],
        "result": result,
    }
    return dr.read_verify_result(job, repo=REPO, base=BASE, tip=result["tip"])


# ── verification ────────────────────────────────────────────────────────────


def test_a_clean_run_is_returncode_0_with_a_clean_preflight(repo, run):
    repo.commit({"app.py": "VALUE = 2\n", "test_more.py": PASSING_TEST.replace("ok", "more")}, "work", branch=HEAD)
    out = run(repo.spec(), repo)
    assert out["returncode"] == 0, out
    assert out["summary"].startswith("2 passed"), out
    assert out["import_preflight"] == {"clean": True, "detail": "2 file(s) compiled"}
    assert out["runner"] == "hive-verifier" and out["host"] == "hydra"
    assert (out["repo"], out["base"], out["tip"]) == (REPO, BASE, repo.tip)
    # And the doctor turns exactly this into a CLEAN gate record.
    rec = gate_record_of(out)
    assert rec is not None
    assert rec["suite"]["clean"] is True and rec["import_preflight"]["clean"] is True


def test_pinned_structured_verifier_uses_enqueued_pair_even_when_both_refs_move(repo, run):
    old_base = repo.base_tip
    old_head = repo.commit({"feature.py": "FEATURE = True\n"}, "feature", branch=HEAD)
    before = repo.spec()
    repo.commit({"test_break.py": "def test_red(): assert False\n"}, "later base", branch=BASE)
    repo.commit({"test_later.py": "def test_new(): assert False\n"}, "later head", branch=HEAD)
    brief = "VERIFY_SPEC " + json.dumps(before)
    pins = f"VERIFY_COMMITS_V1 {old_head} {old_base}"
    parsed = hv.parse_spec({"repo": REPO, "description": brief + "\n" + pins})
    out = run(parsed, repo)
    assert (out["head_sha"], out["base_sha"], out["returncode"]) == (old_head, old_base, 0)
    assert hv.parse_spec({"repo": REPO, "description": brief + "\n" + pins + "\n" + pins}) is None
    assert hv.parse_spec({"repo": REPO, "description": brief + "\nVERIFY_COMMITS_V1 bad"}) is None
    missing = run({**parsed, "base_sha": "f" * 40}, repo)
    assert missing["returncode"] == -1 and "unavailable" in missing["summary"]


def test_the_base_is_merged_before_the_suite_runs(repo, run):
    """A test that only passes once the base's change is merged proves the merge."""
    repo.commit({"lib.py": "X = 1\n"}, "base moves on", branch=BASE)
    repo.commit({"test_lib.py": "from lib import X\n\ndef test_x():\n    assert X == 1\n"}, "work", branch=HEAD)
    out = run(repo.spec(), repo)
    assert out["returncode"] == 0, out
    assert out["merged_base"] == git(repo.work, "rev-parse", f"origin/{BASE}")


def test_a_failing_test_is_a_nonzero_returncode_not_an_infra_error(repo, run, tmp_path, monkeypatch):
    """A NEW failure is a verdict (not an infra error) and never a clean gate.

    And the NEW id is the relative node id even where pytest cannot resolve a
    root marker: with a dotted TMPDIR and a stray ``pytest.ini`` in its parent
    it would embed the absolute workspace path (HYDRA, 2026-11-01)."""
    dotted = tmp_path / "dot.ted.root"
    dotted.mkdir()
    (dotted / "pytest.ini").write_text("[pytest]\n")
    monkeypatch.setenv("TMPDIR", str(dotted))
    monkeypatch.setattr(tempfile, "tempdir", str(dotted))
    repo.commit({"test_bad.py": FAILING_TEST}, "work", branch=HEAD)
    out = run(repo.spec(), repo)
    assert out["returncode"] not in (0, -1), out
    assert out["new_failing"] == ["test_bad.py::test_bad"]
    assert "test_bad.py::test_bad" in out["summary"]
    assert out["import_preflight"]["clean"] is True
    rec = gate_record_of(out)
    assert rec is not None and rec["suite"]["clean"] is False


def test_a_merge_conflict_is_returncode_1_and_not_clean(repo, run):
    repo.commit({"app.py": "VALUE = 'base'\n"}, "base edit", branch=BASE)
    repo.commit({"app.py": "VALUE = 'head'\n"}, "head edit", branch=HEAD)
    out = run(repo.spec(), repo)
    assert out["returncode"] == 1 and out["summary"] == "merge conflict", out
    assert out["import_preflight"]["clean"] is False
    assert "app.py" in out["import_preflight"]["detail"]


def test_a_tip_mismatch_is_a_valid_stale_tip_record(repo, run):
    """Operator 2026-11-02: "the branch is at X, you asked for Y" is a VERDICT
    about the tip, not an unreadable infra error. The record names the tip the
    branch is at, says plainly that nothing ran, and is never clean."""
    requested = repo.tip
    current = repo.commit({"app.py": "VALUE = 3\n"}, "the branch moved", branch=HEAD)
    out = run(repo.spec(tip=requested), repo)
    assert out["outcome"] == hv.OUTCOME_STALE_TIP == "stale_tip", out
    assert out["summary"] == "tip mismatch"
    assert "tip mismatch" in out["detail"]
    assert out["current_tip"] == current
    assert out["requested_tip"] == requested and out["tip"] == requested
    assert out["tests_run"] is False
    # No returncode at all: -1 is the verifier's "could not verify". A test run
    # never happened, so no suite summary may be read as one either.
    assert "returncode" not in out
    assert out["import_preflight"]["clean"] is False
    assert out["base_sha"] == git(repo.work, "rev-parse", f"origin/{BASE}")
    assert out["runner"] == "hive-verifier"
    # It is still not gate evidence for the tip that was asked for.
    assert gate_record_of(out) is None
    assert dr.verify_tip_stale({"kind": dr.VERIFY_KIND, "status": "needs-review", "repo": REPO, "result": out})


def test_the_stale_tip_record_never_carries_a_returncode(repo, run, monkeypatch):
    """The shape itself: a stale tip is a verdict, so it must not be filed as
    the same thing as a crash (``returncode -1``) -- the doctor treats those
    differently (a stale tip is never re-requested, an unknown one is)."""
    requested = repo.tip
    repo.commit({"app.py": "VALUE = 3\n"}, "the branch moved", branch=HEAD)
    seen: list[dict] = []
    real = hv._result

    def spy(spec, host, **fields):
        seen.append(fields)
        return real(spec, host, **fields)

    monkeypatch.setattr(hv, "_result", spy)
    out = run(repo.spec(tip=requested), repo)
    assert out["outcome"] == "stale_tip"
    [fields] = [f for f in seen if f.get("outcome") == "stale_tip"]
    assert "returncode" not in fields and fields["tests_run"] is False


def test_an_unknown_repo_is_returncode_minus_1_no_suite_known(repo, run):
    out = run(repo.spec(repo="not-a-known-repo"), repo)
    assert out["returncode"] == -1 and out["summary"] == "no suite known", out


def test_a_clone_failure_is_returncode_minus_1(repo, run, tmp_path):
    repo.git_base = tmp_path / "nowhere"
    out = run(repo.spec(), repo)
    assert out["returncode"] == -1 and out["summary"] == "clone failed", out


def test_a_run_past_the_deadline_is_returncode_minus_1_timeout(repo, run):
    repo.commit({"test_slow.py": "import time\n\ndef test_slow():\n    time.sleep(60)\n"}, "slow", branch=HEAD)
    out = run(repo.spec(), repo, timeout=8)
    assert out["returncode"] == -1 and out["summary"] == "timeout", out
    assert gate_record_of(out) is None


def test_a_changed_file_that_does_not_compile_is_a_dirty_preflight(repo, run):
    """The suite never imports broken.py, so only the preflight catches it."""
    repo.commit({"broken.py": "def f(:\n    pass\n"}, "work", branch=HEAD)
    out = run(repo.spec(), repo)
    assert out["returncode"] == 0, out
    assert out["import_preflight"]["clean"] is False
    assert "broken.py: SyntaxError" in out["import_preflight"]["detail"]
    rec = gate_record_of(out)
    assert rec is not None and rec["import_preflight"]["clean"] is False


def test_failing_ids_do_not_depend_on_where_the_tree_lives(repo, run, tmp_path, monkeypatch):
    """The SAME failing test must have the SAME id on the base worktree and on
    the merged tree, wherever those trees live.

    Pytest's junit ``file``/``classname`` are relative to the ``rootdir`` it
    resolves, and it climbs out of the work tree for one: with no root marker
    in it, an ini/conftest in a parent, or a TMPDIR with dots in the path (which
    makes pytest's own truncated dir names advertise none), ``rootdir`` landed
    on ``/`` and the attribute was the whole absolute path. The base and the
    merged tree always live at different paths, so every failure on BOTH trees
    carried a different id and the comparison named it new. Both roots are now
    pinned to the work tree (``--rootdir``, ``-c /dev/null``) and the ids are
    made relative to it regardless of what the report carries."""
    # A TMPDIR whose path has dots in it, and an INI file in its parent: the two
    # shapes that made pytest climb out of the workspace (see `run`, which
    # builds its workspace under TMPDIR).
    dotted = tmp_path / "dot.ted.root"
    dotted.mkdir()
    (dotted / "pytest.ini").write_text("[pytest]\n")
    monkeypatch.setenv("TMPDIR", str(dotted))
    monkeypatch.setattr(tempfile, "tempdir", str(dotted))
    repo = base_repo(repo)  # the base carries TWO known failures
    # ONE MORE failing test in a file of its own (the same names in the same
    # file would be a merge conflict, not a failing id).
    repo.commit({"test_more.py": FAILING_TEST.replace("bad", "k3")}, "work", branch=HEAD)
    out = run(repo.spec(), repo)
    assert out["base_failing_count"] == 2, out
    assert out["base_failing"] == ["test_known.py::test_k1", "test_known.py::test_k2"], out
    # One failure is genuinely new; the two the base shares with the merged tree
    # are NOT, whatever path the merged workspace was given.
    assert out["new_failing"] == ["test_more.py::test_k3"], out
    assert out["summary"] == "2 passed; 1 new failing test vs base: test_more.py::test_k3", out
    assert out["returncode"] == 1


def test_the_suite_command_pins_both_of_pytests_roots_to_the_work_tree(tmp_path):
    """``rootdir`` and the config file are STATED, not discovered: an ambient
    ``pytest.ini`` above the workspace must never become the repo's config (and
    its own ini is never read either, so the two trees are measured alike). The
    report stays outside the workspace and the cache plugin stays off."""
    work = tmp_path / "tree"
    junit = tmp_path / "report.xml"
    argv = hv.pytest_argv("/usr/bin/python3", work, junit)
    assert argv[:3] == ["/usr/bin/python3", "-m", "pytest"]
    assert argv[argv.index("--rootdir") + 1] == str(work)
    assert argv[argv.index("-c") + 1] == os.devnull
    assert f"--junitxml={junit}" in argv
    assert argv[argv.index("-p") + 1] == "no:cacheprovider"
    assert junit.parent == tmp_path and work not in junit.parents


def test_the_junit_ids_are_made_relative_to_the_work_tree(tmp_path):
    """The id builder itself: an absolute path under the work tree is reduced to
    it (the base and merged trees sit at different paths), one outside keeps
    only its file name, a report that already carries the relative node id is
    unchanged, and a case with NO ``file`` attribute becomes the same
    slash-separated ``<dir>/<file>.py::<name>`` node id from its dotted
    classname -- one shape per failure, never two."""
    work = tmp_path / "some.where" / "graeae-hive"
    absolute = work / "tests" / "sub" / "test_x.py"
    xml = (
        '<?xml version="1.0"?><testsuites><testsuite name="pytest">'
        f'<testcase classname="some.where.graeae-hive.tests.sub.test_x" name="test_bad" file="{absolute}">'
        "<failure/></testcase>"
        f'<testcase classname="elsewhere.test_y" name="test_out" file="{tmp_path / "outside" / "test_y.py"}">'
        "<error/></testcase>"
        '<testcase classname="test_z" name="test_rel" file="tests/test_z.py"><failure/></testcase>'
        '<testcase classname="sub.test_z" name="test_no_file"><failure/></testcase>'
        "</testsuite></testsuites>"
    )
    tree = ElementTree.fromstring(xml)
    assert hv.junit_failing_ids(tree, rootdir=work) == {
        "tests/sub/test_x.py::test_bad",
        "test_y.py::test_out",
        "tests/test_z.py::test_rel",
        "sub/test_z.py::test_no_file",
    }


def test_a_relative_node_path_is_never_reduced_to_its_file_name(tmp_path):
    """``_tree_relative`` directly, because the id tests only reach it through
    ``junit_failing_ids`` and that left the relative case unpinned.

    A relative ``where`` is already the node id. It must come back UNCHANGED
    when a ``rootdir`` is supplied: ``Path("sub/test_x.py").relative_to(<abs
    rootdir>)`` raises ``ValueError``, and a fallback that keeps only the file
    name would turn ``sub/test_x.py::test_bad`` into ``test_x.py::test_bad`` --
    collapsing two same-named tests in different directories into one id and
    hiding a real failure. ``rootdir`` is None here only to prove the guard
    order: the relative case returns before ``rootdir`` is ever consulted.
    """
    rootdir = tmp_path / "tree.with.dot"
    assert hv._tree_relative("sub/test_x.py", rootdir) == "sub/test_x.py"
    assert hv._tree_relative("deep/sub/test_x.py", rootdir) == "deep/sub/test_x.py"
    assert hv._tree_relative("test_bad.py", rootdir) == "test_bad.py"
    assert hv._tree_relative("sub/test_x.py", None) == "sub/test_x.py"
    # And the absolute cases still behave, so the guard did not swallow them.
    assert hv._tree_relative(str(rootdir / "sub" / "test_x.py"), rootdir) == "sub/test_x.py"
    assert hv._tree_relative(str(tmp_path / "outside" / "test_y.py"), rootdir) == "test_y.py"


def test_a_failure_has_one_id_whether_or_not_the_report_carries_a_file(tmp_path):
    """A junit case may or may not carry ``file`` (pytest omits it for some
    collection errors), and the report is the ONLY input to the base
    comparison. The same failure must therefore build the same id either way --
    from ``file="sub/test_x.py"`` and from ``classname="sub.test_x"`` -- or a
    failure present on both trees reads as new on whichever side described it
    differently, which is how 16 clean failures read as new on HYDRA."""
    work = tmp_path / "some.where" / "graeae-hive"
    with_file = ElementTree.fromstring(
        '<testsuites><testsuite><testcase classname="sub.test_x" name="test_bad"'
        ' file="sub/test_x.py"><failure/></testcase></testsuite></testsuites>'
    )
    without_file = ElementTree.fromstring(
        '<testsuites><testsuite><testcase classname="sub.test_x" name="test_bad">'
        "<failure/></testcase></testsuite></testsuites>"
    )
    assert hv.junit_failing_ids(with_file, rootdir=work) == {"sub/test_x.py::test_bad"}
    assert hv.junit_failing_ids(without_file, rootdir=work) == {"sub/test_x.py::test_bad"}


def test_two_same_named_tests_in_different_dirs_keep_distinct_ids(tmp_path, monkeypatch):
    """A real run, not a synthetic report: two ``test_a`` functions in files
    that differ only by directory are two tests and must stay two ids -- and
    they must not collapse into one just because the run could not resolve a
    root marker (a dotted workspace under a directory carrying a stray
    ``pytest.ini``, the live HYDRA shape)."""
    dotted = tmp_path / "dot.ted.root"
    dotted.mkdir()
    (dotted / "pytest.ini").write_text("[pytest]\n")
    monkeypatch.setenv("TMPDIR", str(dotted))
    work = dotted / "tree.with.dot"
    (work / "sub").mkdir(parents=True)
    (work / "sub" / "test_x.py").write_text(FAILING_TEST.replace("bad", "a"))
    (work / "other_test.py").write_text(FAILING_TEST.replace("bad", "a"))
    code, _summary, _out, (passed, failed, ids) = hv.python_suite_run(
        REPO, work, cache=tmp_path / "cache", deadline=time.monotonic() + 120
    )
    assert (code, passed, failed) == (1, 0, 2)
    assert ids == {"other_test.py::test_a", "sub/test_x.py::test_a"}


def test_the_base_sha_is_normalized_on_both_sides_of_the_comparison(repo, tmp_path, monkeypatch):
    """A base sha read back as ``-RAW`` (upper case, padded -- e.g. a REST or
    CLI round-trip) is the same commit as the lower-case one the cache is keyed
    by. It is normalized ONCE, before the cached set is read, so the reported
    ``base_sha`` and the cache key can never disagree."""
    repo = base_repo(repo)
    base_sha = git(repo.work, "rev-parse", f"origin/{BASE}")
    monkeypatch.setattr(hv, "suite_python", lambda *_a, **_k: sys.executable)
    cache = base_worktree_cache(tmp_path)
    verdict = hv.compare_to_base(
        REPO,
        Path(repo.work),
        f"  {base_sha.upper()}\n",
        cache=cache,
        deadline=time.monotonic() + 120,
        merged=(1, 0, set()),
    )
    assert verdict["base_sha"] == base_sha
    assert verdict["base_failing"] == ["test_known.py::test_k1", "test_known.py::test_k2"]
    assert verdict["returncode"] == 0, verdict
    # Keyed by the normalized sha, so the next row on that base reads the cache.
    [entry] = list((cache / hv.BASE_CACHE_DIR).glob("*.json"))
    assert entry.name == f"{REPO}-{base_sha}.json", entry.name


def test_a_repo_whose_addopts_silence_the_summary_still_gets_one(repo, run):
    """graeae-hive's own ``addopts = "-q"`` plus a ``-q`` printed NO summary
    line (``-qq``); the counts still come from the junit report, and a
    still-quiet line is completed so it names the pass count the gate needs."""
    repo.commit({"pyproject.toml": '[tool.pytest.ini_options]\naddopts = "-qq"\n'}, "quiet", branch=HEAD)
    out = run(repo.spec(), repo)
    assert out["returncode"] == 0, out
    assert out["summary"].startswith("1 passed; no new failures vs base"), out
    assert dr.suite_gate({"returncode": 0, "summary": out["summary"]})["clean"] is True


def test_no_changed_python_file_is_a_clean_preflight(repo, run):
    repo.commit({"README.md": "docs\n"}, "docs", branch=HEAD)
    out = run(repo.spec(), repo)
    assert out["import_preflight"] == {"clean": True, "detail": "no python files"}


def test_the_shell_suite_sums_its_scripts(tmp_path, monkeypatch):
    work = tmp_path / "w"
    (work / "build").mkdir(parents=True)
    (work / "build" / "test-a.sh").write_text("exit 0\n")
    (work / "build" / "test-b.sh").write_text("exit 0\n")
    code, summary, _ = hv.run_shell_suite("cix-installer", work, cache=tmp_path, deadline=time.monotonic() + 60)
    assert (code, summary) == (0, "2 passed")
    (work / "build" / "test-c.sh").write_text("exit 3\n")
    code, summary, _ = hv.run_shell_suite("cix-installer", work, cache=tmp_path, deadline=time.monotonic() + 60)
    assert (code, summary) == (1, "2 passed, 1 failed")


def test_the_summaries_are_the_runners_final_lines():
    assert hv.pytest_summary("..\n===== 2 passed, 1 skipped in 0.1s =====\n") == "2 passed, 1 skipped in 0.1s"
    cargo = (
        "test result: ok. 3 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out\n"
        "test result: FAILED. 1 passed; 2 failed; 1 ignored; 0 measured; 0 filtered out\n"
    )
    assert hv.cargo_summary(cargo) == "4 passed, 2 failed, 1 ignored (cargo test --workspace)"
    # A clean shell run must read clean to the doctor's suite gate.
    assert dr.suite_gate({"returncode": 0, "summary": hv.shell_summary(4, 0)})["clean"] is True


def test_the_suite_table():
    assert hv.SUITES == {
        "graeae-hive": "python",
        "mnemos": "python",
        "fleet-ops": "python",
        "zoder": "rust",
        "cix-installer": "shell",
        # the merge pass verifies it with pytest (merge-pass.toml kind "pytest"), 2026-11-03
        "ncz-screensavers": "python",
        # MT-HV-001 (2026-11-15): zeroclaw has a suite now, cargo check, so its rows stop waiting forever
        "zeroclaw": "rust-check",
        "tokenomics": "python",
        "mnemos-bridge-core": "python",
        "mnemos-bridge-claude-connector": "python",
        "mnemos-bridge-openai": "python",
        "mcp-stdio-rs": "rust",
        "mnemosctl": "rust",
    }


# ── the base tip is the yardstick (operator 2026-11-01) ─────────────────────
# mnemos has ~40 failures on its own base on the build host (no live
# PG/MySQL/Oracle, an mcp version difference), so the RAW suite result made
# every mnemos row "returncode 1, 47 failed" and no row there could ever turn
# GREEN. verify-merge.sh compares failing test NAMES on the merged tree against
# the base; the verifier does the same, failing names only, once per
# (repo, base sha), cached under HIVE_VERIFY_CACHE.

TWO_KNOWN = "def test_k1():\n    assert 1 == 2\n\n\ndef test_k2():\n    assert 2 == 3\n"


def base_repo(fake: FakeRepo) -> FakeRepo:
    """The fixture repo, whose BASE also carries two tests that fail there."""
    fake.commit({"test_known.py": TWO_KNOWN, "test_ok.py": PASSING_TEST}, "known failures", branch=BASE)
    git(fake.work, "checkout", "-q", HEAD)  # leave the seed on the head branch
    return fake


class CountingSuite:
    """Wrap the real ``run_python_suite``, counting the calls per workdir.

    The ``(repo, base sha)`` cache means the base tip's suite runs ONCE however
    many rows share that base: the count is the proof."""

    def __init__(self, monkeypatch):
        self.calls: list[tuple[str, str]] = []  # (workdir, HEAD) at call time
        real = hv.python_suite_run

        def counting(repo, workdir, **kw):
            head = git(Path(workdir), "rev-parse", "HEAD")
            self.calls.append((str(workdir), head))
            return real(repo, workdir, **kw)

        monkeypatch.setattr(hv, "python_suite_run", counting)

    def for_base(self, fake: FakeRepo) -> int:
        """How many suite runs started on the BASE tip (the workspace is gone by now)."""
        sha = git(fake.work, "rev-parse", f"origin/{BASE}")
        return sum(1 for _wd, head in self.calls if head == sha)


def test_known_base_failures_do_not_block_a_clean_merge(repo, run):
    """merged adds none => returncode 0 and a summary the doctor reads clean."""
    repo = base_repo(repo)
    repo.commit({"app.py": "VALUE = 2\n"}, "work", branch=HEAD)
    out = run(repo.spec(), repo)
    assert out["returncode"] == 0, out
    assert out["summary"] == "2 passed; no new failures vs base (2 known on base)", out
    assert out["base_failing_count"] == 2
    assert out["new_failing"] == []
    assert out["base_sha"] == git(repo.work, "rev-parse", f"origin/{BASE}")
    assert out["runner"] == "hive-verifier"
    # The merged tree still RUNS the two base failures: the exit code is honest.
    assert out["merged_returncode"] != 0
    assert dr.suite_gate({"returncode": out["returncode"], "summary": out["summary"]})["clean"] is True
    rec = gate_record_of(out)
    assert rec is not None and rec["suite"]["clean"] is True


def test_a_new_failure_is_returncode_1_and_the_id_is_named(repo, run):
    repo = base_repo(repo)
    repo.commit({"test_new.py": "def test_new_bad():\n    assert False\n"}, "work", branch=HEAD)
    out = run(repo.spec(), repo)
    assert out["returncode"] == 1, out
    assert out["new_failing"] == ["test_new.py::test_new_bad"]
    assert out["summary"] == "2 passed; 1 new failing test vs base: test_new.py::test_new_bad", out
    assert dr.suite_gate({"returncode": out["returncode"], "summary": out["summary"]})["clean"] is False
    assert gate_record_of(out)["suite"]["clean"] is False


def test_more_than_three_new_failures_name_the_first_three(repo, run):
    repo = base_repo(repo)
    body = "".join(f"def test_n{i}():\n    assert False\n\n\n" for i in range(1, 5))
    repo.commit({"test_new.py": body}, "work", branch=HEAD)
    out = run(repo.spec(), repo)
    assert out["returncode"] == 1, out
    assert len(out["new_failing"]) == 4
    assert out["summary"] == (
        "2 passed; 4 new failing tests vs base: test_new.py::test_n1, test_new.py::test_n2, test_new.py::test_n3"
    ), out


def test_the_base_suite_runs_once_for_two_jobs_on_the_same_base(repo, run, monkeypatch):
    repo = base_repo(repo)
    repo.commit({"app.py": "VALUE = 2\n"}, "work", branch=HEAD)
    counting = CountingSuite(monkeypatch)
    first = run(repo.spec(), repo, job_id="01a1d000-0000-7000-8000-00000000000a")
    second = run(repo.spec(), repo, job_id="01a1d000-0000-7000-8000-00000000000b")
    assert first["returncode"] == second["returncode"] == 0
    assert first["base_failing_count"] == second["base_failing_count"] == 2
    assert counting.for_base(repo) == 1, counting.calls


def test_a_corrupted_base_cache_file_is_ignored_and_rebuilt(repo, run, monkeypatch):
    repo = base_repo(repo)
    repo.commit({"app.py": "VALUE = 2\n"}, "work", branch=HEAD)
    counting = CountingSuite(monkeypatch)
    out = run(repo.spec(), repo)
    assert out["returncode"] == 0 and out["base_failing_count"] == 2
    sha = git(repo.work, "rev-parse", f"origin/{BASE}")
    # The cache lives under HIVE_VERIFY_CACHE, keyed by repo + base sha.
    [entry] = list((Path(repo.work).parent / "cache" / "base-failures").glob("*.json"))
    assert REPO in entry.name and sha in entry.name
    entry.write_text("{not json at all")
    out = run(repo.spec(), repo, job_id="01a1d000-0000-7000-8000-00000000000c")
    assert out["returncode"] == 0, out
    assert out["base_failing_count"] == 2
    # Rebuilt (a second base run), not silently trusted and not left broken.
    assert counting.for_base(repo) == 2, counting.calls
    assert json.loads(entry.read_text())["failing"] == ["test_known.py::test_k1", "test_known.py::test_k2"]


def test_the_path_handed_to_the_base_run_is_the_repo_root(repo, run, monkeypatch):
    """The base run does a ``git checkout`` of the base sha, so it needs the
    REPOSITORY ROOT -- not a parent workspace directory. Pinned at CALL time:
    the workspace is gone once verify() returns, so the assertions run inside
    the spy. A refactor that cloned into the workspace instead would fail here
    rather than silently turning base comparison off."""
    repo = base_repo(repo)
    repo.commit({"app.py": "VALUE = 2\n"}, "work", branch=HEAD)
    real = hv.base_failing_ids
    checked: list[str] = []

    def spy(repo_name, repo_dir, base_sha, **kw):
        given = Path(repo_dir)
        assert (given / ".git").exists(), f"not a repo root: {given}"
        assert git(given, "rev-parse", "--is-inside-work-tree").strip() == "true", given
        checked.append(base_sha)
        return real(repo_name, repo_dir, base_sha, **kw)

    monkeypatch.setattr(hv, "base_failing_ids", spy)
    out = run(repo.spec(), repo)
    assert out["returncode"] == 0 and out["base_run"] is True
    assert checked == [out["base_sha"]], checked


def test_a_cache_from_another_schema_version_is_ignored_and_rebuilt(repo, run, monkeypatch):
    """A well-formed cache written by a DIFFERENT schema version is not truth:
    it is ignored and the base suite runs again, so a format change can never
    leave a stale entry deciding a verdict."""
    repo = base_repo(repo)
    repo.commit({"app.py": "VALUE = 2\n"}, "work", branch=HEAD)
    counting = CountingSuite(monkeypatch)
    assert run(repo.spec(), repo)["base_failing_count"] == 2
    sha = git(repo.work, "rev-parse", f"origin/{BASE}")
    [entry] = (Path(repo.work).parent / "cache" / "base-failures").glob("*.json")
    # Valid JSON, right repo and sha -- but an older payload version, and a
    # lying failing set that would make the clean merge look dirty.
    entry.write_text(
        json.dumps(
            {"v": hv.BASE_CACHE_VERSION - 1, "repo": REPO, "base_sha": sha, "failing": ["test_lies.py::test_nope"]}
        )
    )
    out = run(repo.spec(), repo, job_id="01a1d000-0000-7000-8000-00000000000e")
    assert out["returncode"] == 0, out
    assert out["base_failing_count"] == 2
    assert counting.for_base(repo) == 2, counting.calls  # rebuilt, not trusted
    assert json.loads(entry.read_text())["v"] == hv.BASE_CACHE_VERSION
    assert "test_lies.py::test_nope" not in entry.read_text()


def test_a_base_run_past_the_deadline_is_returncode_minus_1(repo, run):
    """The base run shares the per-job deadline: it cannot outlive it."""
    repo = base_repo(repo)
    repo.commit({"app.py": "VALUE = 2\n"}, "work", branch=HEAD)
    repo.commit({"test_slow.py": "import time\n\ndef test_slow():\n    time.sleep(60)\n"}, "slow base", branch=BASE)
    out = run(repo.spec(), repo, timeout=8)
    assert out["returncode"] == -1 and out["summary"] == "timeout", out
    assert gate_record_of(out) is None


def test_the_base_run_is_bounded_by_the_same_deadline(repo, run, monkeypatch):
    """Directly: a base whose suite outlives the deadline raises StepTimeout."""
    repo = base_repo(repo)
    base_sha = git(repo.work, "rev-parse", f"origin/{BASE}")
    started = time.monotonic()
    with pytest.raises(hv.StepTimeout):
        hv.base_failing_ids(
            "graeae-hive", Path(repo.work), base_sha, cache=Path(repo.work).parent / "c", deadline=started - 1
        )
    assert time.monotonic() - started < 5


def test_a_base_failure_the_merge_leaves_alone_is_never_a_new_failure(repo, run):
    """The mnemos shape: HEAD is cut before the base's known failures exist, so the
    merge brings them in. They fail on the merged tree, exactly as on the base --
    and that is NOT a regression."""
    repo = base_repo(repo)  # the base gains test_known.py (2 failures)
    repo.commit({"app.py": "VALUE = 2\n"}, "work on an old base", branch=HEAD)
    out = run(repo.spec(), repo)
    assert out["returncode"] == 0, out
    assert out["new_failing"] == []
    assert out["base_failing_count"] == 2 and out["merged_failing_count"] == 2
    assert out["merged_returncode"] != 0  # the merged tree really does fail
    assert out["summary"] == "2 passed; no new failures vs base (2 known on base)", out


def test_the_merged_failing_ids_are_reported_for_audit(repo, run):
    """The verdict must be auditable: the merged tree's failing ids are named in
    the result, along with the base's, so a reviewer can see the difference."""
    repo = base_repo(repo)
    repo.commit({"app.py": "VALUE = 2\n"}, "work", branch=HEAD)
    out = run(repo.spec(), repo)
    assert out["merged_failing_ids"] == ["test_known.py::test_k1", "test_known.py::test_k2"], out
    assert out["base_failing"] == out["merged_failing_ids"]
    assert out["merged_failing_count"] == len(out["merged_failing_ids"]) == 2


# ── the base run never touches the tree under verification ──────────────────
# The base tip used to be checked out DETACHED inside the merged work tree and
# the suite run there with no restore: after the comparison the workspace was
# left on the base tip, i.e. the merged tree was silently destroyed.


def test_the_base_run_leaves_the_merged_work_tree_on_the_merged_tip(repo):
    """Directly: after base_failing_ids the repo_dir is untouched -- same HEAD,
    same index/merge state -- and no worktree of it is left behind."""
    repo = base_repo(repo)
    workdir = Path(repo.work).parent / "merged" / REPO
    workdir.parent.mkdir()
    git(workdir.parent, "clone", "-q", str(repo.bare), str(workdir))
    git(workdir, "checkout", "-q", "--detach", f"origin/{HEAD}")
    git(workdir, "merge", "--no-commit", "--no-ff", f"origin/{BASE}")
    before = git(workdir, "rev-parse", "HEAD")
    base_sha = git(workdir, "rev-parse", f"origin/{BASE}")
    ids, ran = hv.base_failing_ids(REPO, workdir, base_sha, cache=workdir.parent / "c", deadline=time.monotonic() + 120)
    assert ran is True
    assert ids == {"test_known.py::test_k1", "test_known.py::test_k2"}
    assert git(workdir, "rev-parse", "HEAD") == before  # the merged tree, not the base
    assert (workdir / "app.py").read_text() == "VALUE = 1\n"  # the merge is still staged
    # No base worktree survives the comparison.
    assert git(workdir, "worktree", "list", "--porcelain").count("worktree ") == 1


def test_the_suite_under_comparison_never_runs_on_the_base_tip(repo, run, monkeypatch):
    """The tree a suite run is given is a tree that HAS the head's change.

    Before the fix the base run did a detached checkout of the base sha INSIDE
    the merged work tree and never restored it, so the work tree was left on
    the base tip. The head's own file gives the observable that distinguishes
    the two: it exists on the merged tree and not on the base."""
    repo = base_repo(repo)
    repo.commit({"test_new.py": "def test_new_bad():\n    assert False\n"}, "work", branch=HEAD)
    head_files: list[bool] = []
    real = hv.python_suite_run

    def recording(repo_name, workdir, **kw):
        head_files.append((Path(workdir) / "test_new.py").exists())
        return real(repo_name, workdir, **kw)

    monkeypatch.setattr(hv, "python_suite_run", recording)
    out = run(repo.spec(tip=git(repo.work, "rev-parse", f"origin/{HEAD}")), repo)
    # The MERGED run sees the head's file; a base-tip run must not (it is the
    # base's suite in its own worktree, not the merged tree re-checked-out).
    assert head_files == [True, False], head_files
    assert out["returncode"] == 1, out
    assert out["new_failing"] == ["test_new.py::test_new_bad"], out
    assert out["base_run"] is True


# ── an incomplete base run is never truth ───────────────────────────────────
# base_failing_ids used to discard the run status and cache whatever ids the
# (possibly unreadable) junit report yielded. An empty partial set makes every
# real base failure look new to every later row on that base.


def base_worktree_cache(tmp: Path) -> Path:
    """A cache dir of its own, so a cached entry cannot leak between tests."""
    return tmp / "base-cache"


def test_an_unreadable_base_report_is_not_cached_and_is_not_a_verdict(repo, tmp_path, monkeypatch):
    repo = base_repo(repo)
    base_sha = git(repo.work, "rev-parse", f"origin/{BASE}")
    monkeypatch.setattr(hv, "suite_python", lambda *_a, **_k: sys.executable)
    monkeypatch.setattr(hv, "_junit_root", lambda _path: None)  # the report is unreadable
    cache = base_worktree_cache(tmp_path)
    with pytest.raises(hv.InfraError) as caught:
        hv.base_failing_ids(REPO, Path(repo.work), base_sha, cache=cache, deadline=time.monotonic() + 120)
    assert caught.value.args[1] == "base run incomplete"
    assert not list((cache / hv.BASE_CACHE_DIR).glob("*.json")), "an incomplete base run was cached"


def test_a_partial_base_run_never_makes_base_failures_look_new(repo, run, monkeypatch):
    """The consequence, end to end: a base run that cannot see its failures must
    not be written down as 'the base has none'. The row is -1 (unknown)."""
    repo = base_repo(repo)
    repo.commit({"app.py": "VALUE = 2\n"}, "work", branch=HEAD)
    real = hv.python_suite_run
    seen: list[Path] = []

    def half_blind(repo_name, workdir, **kw):
        result = real(repo_name, workdir, **kw)
        seen.append(Path(workdir))
        return result

    def blind_report(path):
        # The FIRST (base) run's junit report cannot be read back.
        return None if len(seen) == 1 else real_report(path)

    real_report = hv._junit_root
    monkeypatch.setattr(hv, "python_suite_run", half_blind)
    monkeypatch.setattr(hv, "_junit_root", blind_report)
    out = run(repo.spec(), repo)
    assert out["returncode"] == -1, out
    assert out["summary"] == "base run incomplete"
    assert gate_record_of(out) is None
    # Nothing was written down as truth about this base.
    tmp = Path(repo.work).parent
    assert not list((tmp / "cache" / hv.BASE_CACHE_DIR).glob("*.json")), "an incomplete base run was cached"


def test_a_crashed_base_suite_is_never_cached(repo, tmp_path, monkeypatch):
    """pytest's exit codes are the run's own: 1 means 'tests failed' (a
    measurement). 2/3/4/5 are interrupted/internal/usage/no-tests-collected --
    runs that did not COMPLETE -- and their ids are never cached."""
    repo = base_repo(repo)
    base_sha = git(repo.work, "rev-parse", f"origin/{BASE}")
    monkeypatch.setattr(hv, "suite_python", lambda *_a, **_k: sys.executable)
    monkeypatch.setattr(hv, "python_suite_run", lambda *_a, **_k: (2, "Interrupted", "", (0, 0, set())))
    cache = base_worktree_cache(tmp_path)
    with pytest.raises(hv.InfraError):
        hv.base_failing_ids(REPO, Path(repo.work), base_sha, cache=cache, deadline=time.monotonic() + 120)
    assert not list((cache / hv.BASE_CACHE_DIR).glob("*.json"))


def test_a_completed_base_run_with_failures_is_cached(repo, tmp_path, monkeypatch):
    """The other side of the rule: exit 1 with a readable report IS a complete
    run (a red base is the normal case) and is cached."""
    repo = base_repo(repo)
    base_sha = git(repo.work, "rev-parse", f"origin/{BASE}")
    monkeypatch.setattr(hv, "suite_python", lambda *_a, **_k: sys.executable)
    cache = base_worktree_cache(tmp_path)
    ids, ran = hv.base_failing_ids(REPO, Path(repo.work), base_sha, cache=cache, deadline=time.monotonic() + 120)
    assert ran is True and ids == {"test_known.py::test_k1", "test_known.py::test_k2"}
    [entry] = list((cache / hv.BASE_CACHE_DIR).glob("*.json"))
    assert json.loads(entry.read_text())["failing"] == ["test_known.py::test_k1", "test_known.py::test_k2"]


def test_a_base_failure_the_head_itself_fixes_is_no_regression(repo, run):
    """A known failure that PASSES on the merged tree is simply absent from the
    merged failing set -- the comparison is by name, not by count."""
    repo = base_repo(repo)
    git(repo.work, "merge", "-q", "--no-edit", f"origin/{BASE}")
    git(repo.work, "push", "-q", "origin", HEAD)
    repo.tip = git(repo.work, "rev-parse", "HEAD")
    (repo.work / "test_known.py").write_text("def test_k1():\n    assert True\n\n\ndef test_k2():\n    assert 2 == 3\n")
    git(repo.work, "add", "test_known.py")
    git(repo.work, "commit", "-q", "-m", "heal k1")
    git(repo.work, "push", "-q", "origin", HEAD)
    repo.tip = git(repo.work, "rev-parse", "HEAD")
    out = run(repo.spec(), repo)
    assert out["returncode"] == 0, out
    assert out["base_failing_count"] == 2 and out["merged_failing_count"] == 1
    assert out["new_failing"] == []
    assert out["summary"] == "3 passed; no new failures vs base (2 known on base)", out


def test_a_tree_where_nothing_passes_is_never_clean(repo, run):
    """AT LEAST ONE test must pass. A merged tree that kills every passing test
    (only the base's known failures survive) is NOT a clean merge, even though it
    introduces no failing NAME the base does not already have."""
    repo = base_repo(repo)
    # HEAD's OWN test passes on HEAD but the merge leaves only failures: every
    # test on the merged tree fails (the base's 2 known + this one).
    repo.commit({"test_head.py": PASSING_TEST}, "a passing head test", branch=HEAD)
    out = run(repo.spec(), repo)
    assert out["returncode"] == 0 and out["new_failing"] == []  # a pass exists: clean
    # Now a head that passes nothing at all: rc must never be 0.
    repo.commit({"test_head.py": "def test_ok():\n    assert 1 + 1 == 3\n"}, "break it", branch=HEAD)
    out = run(repo.spec(), repo, job_id="01a1d000-0000-7000-8000-00000000000d")
    assert out["returncode"] != 0, out
    assert dr.suite_gate({"returncode": out["returncode"], "summary": out["summary"]})["clean"] is False


def test_compare_to_base_never_returns_zero_without_a_pass(repo):
    """The direct contract: no pass -> no returncode 0, whatever the names say."""
    repo = base_repo(repo)
    base_sha = git(repo.work, "rev-parse", f"origin/{BASE}")
    # The base's own two failing ids, with ZERO passes: nothing proves a pass.
    verdict = hv.compare_to_base(
        REPO,
        Path(repo.work),
        base_sha,
        cache=Path(repo.work).parent / "c",
        deadline=time.monotonic() + 120,
        merged=(0, 2, {"test_known.py::test_k1", "test_known.py::test_k2"}),
    )
    assert verdict["new_failing"] == [] and verdict["base_failing_count"] == 2
    assert "returncode" not in verdict, verdict


def test_a_clean_summary_never_reads_dirty_and_a_dirty_one_never_reads_clean():
    """The two lines the doctor's suite_gate sees, exactly as written."""
    clean = hv.comparison_summary(passed=5149, base_known=47, new=[])
    assert clean == "5149 passed; no new failures vs base (47 known on base)"
    assert dr.suite_gate({"returncode": 0, "summary": clean})["clean"] is True
    dirty = hv.comparison_summary(passed=5149, base_known=47, new=["a::b", "c::d", "e::f", "g::h"])
    assert dirty == "5149 passed; 4 new failing tests vs base: a::b, c::d, e::f"
    assert dr.suite_gate({"returncode": 1, "summary": dirty})["clean"] is False


def test_only_pytest_repos_compare_against_the_base():
    assert hv.COMPARED_SUITES == ("python",)


def test_the_junit_failing_ids_are_collected_per_test():
    xml = (
        '<?xml version="1.0"?><testsuites><testsuite name="pytest" tests="4" failures="1" errors="1" skipped="1">'
        '<testcase classname="test_a" name="test_ok" file="test_a.py"/>'
        '<testcase classname="test_a" name="test_bad" file="test_a.py"><failure/></testcase>'
        '<testcase classname="test_b.TestK" name="test_err" file="test_b.py"><error/></testcase>'
        '<testcase classname="test_c" name="test_skip" file="test_c.py"><skipped/></testcase>'
        "</testsuite></testsuites>"
    )
    tree = ElementTree.fromstring(xml)
    assert hv.junit_failing_ids(tree) == {"test_a.py::test_bad", "test_b.py::test_err"}


# ── the spec line ───────────────────────────────────────────────────────────


def verify_row(spec: dict | None = None, **over) -> dict:
    spec = spec or {"repo": REPO, "head_branch": HEAD, "base": BASE, "tip": "a" * 40}
    return {
        "id": "01a1d000-0000-7000-8000-000000000009",
        "kind": dr.VERIFY_KIND,
        "repo": REPO,
        "eligible_kinds": ["verifier"],
        "priority": 0,
        "description": "VERIFY_SPEC " + json.dumps(spec) + "\nhuman brief",
        **over,
    }


def test_the_doctor_spec_line_round_trips_into_the_verifier():
    row = {
        "id": "01a194cb-79b3-7c10-9e2a-3b4c5d6e7f80",
        "kind": "build:zeroclaw",
        "repo": REPO,
        "head_branch": HEAD,
        "base_branch": BASE,
        "project": "graeae",
    }
    spec = dr.verify_spec(row, "B" * 40)
    assert spec["description"].split("\n", 1)[0].startswith("VERIFY_SPEC {")
    job = {**spec, "id": "x"}
    assert hv.is_verify_job(job)
    assert hv.parse_spec(job) == {"repo": REPO, "head_branch": HEAD, "base": BASE, "tip": "b" * 40}


@pytest.mark.parametrize(
    "description",
    [
        "no spec line here",
        "human brief first\nVERIFY_SPEC {}",
        "VERIFY_SPEC not json",
        "VERIFY_SPEC " + json.dumps({"repo": REPO, "head_branch": HEAD, "base": BASE, "tip": "short"}),
        "VERIFY_SPEC " + json.dumps({"repo": REPO, "head_branch": "../x", "base": BASE, "tip": "a" * 40}),
        "VERIFY_SPEC " + json.dumps({"repo": "a/b", "head_branch": HEAD, "base": BASE, "tip": "a" * 40}),
        "VERIFY_SPEC " + json.dumps({"repo": "mnemos", "head_branch": HEAD, "base": BASE, "tip": "a" * 40}),
    ],
)
def test_a_malformed_spec_line_is_refused(description):
    assert hv.parse_spec(verify_row(description=description)) is None


@pytest.mark.parametrize(
    ("over", "ok"),
    [
        ({}, True),
        ({"kind": "build:zeroclaw"}, False),
        ({"eligible_kinds": ["zeroclaw"]}, False),
        ({"eligible_kinds": None}, False),
        ({"eligible_kinds": ["*"]}, False),
    ],
)
def test_only_verify_jobs_for_the_verifier_are_claimable(over, ok):
    assert hv.is_verify_job(verify_row(**over)) is ok


# ── the bus agent ───────────────────────────────────────────────────────────


class FakeBus:
    def __init__(self, queued: list[dict]):
        self.queued = {j["id"]: dict(j) for j in queued}
        self.calls: list[tuple[str, str, dict | None]] = []
        self.patches: list[tuple[str, dict]] = []
        self.claimed: list[str] = []
        self.registered: list[dict] = []
        self.heartbeat_code = 200

    def __call__(self, method, path, body=None, timeout=15):
        self.calls.append((method, path, body))
        if path == "/v1/agents/register":
            self.registered.append(body)
            return 200, {"urn": f"urn:hive:agent:{body['host']}:verifier:{len(self.registered)}"}
        if path == "/v1/agents/heartbeat":
            return self.heartbeat_code, {}
        if method == "GET" and path.startswith("/v1/jobs?"):
            return 200, {"jobs": [j for j in self.queued.values() if j.get("status", "queued") == "queued"]}
        if method == "POST" and "/claim?by=" in path:
            jid = path.split("/")[3]
            job = self.queued.get(jid)
            if job is None or job.get("status", "queued") != "queued":
                return 409, {"detail": "job already claimed or not available (race)"}
            job["status"] = "claimed"
            self.claimed.append(jid)
            return 200, {"ok": True, "id": jid}
        if method == "GET" and path.startswith("/v1/jobs/"):
            jid = path.split("/")[3]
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


def test_the_agent_registers_as_a_verifier_without_a_model(tmp_path):
    bus = FakeBus([])
    a = agent(bus, tmp_path)
    [body] = bus.registered
    assert body["kind"] == body["runtime"] == "verifier"
    assert body["host"] == "hydra"
    assert a.urn.endswith(":verifier:1")
    assert a.poll_once() is False


def test_the_agent_claims_only_verifier_verify_jobs_and_completes_done(tmp_path):
    other = {"id": "work-1", "kind": "build:zeroclaw", "eligible_kinds": None, "priority": 9}
    zeroclaw_verify = verify_row(id="zc-verify", eligible_kinds=["zeroclaw"], priority=9)
    mine = verify_row()
    bus = FakeBus([other, zeroclaw_verify, mine])
    seen = []

    def fake_verify(spec, **kw):
        seen.append((spec, kw["job_id"]))
        return hv._result(
            spec,
            kw["host"],
            returncode=1,
            summary="1 failed, 3 passed",
            import_preflight={"clean": True, "detail": "no python files"},
        )

    a = agent(bus, tmp_path, fake_verify)
    assert a.poll_once() is True
    assert bus.claimed == [mine["id"]]
    assert seen[0][1] == mine["id"] and seen[0][0]["tip"] == "a" * 40
    [(jid, body)] = bus.patches
    # A failing suite is a verdict, not a job failure: status done.
    assert jid == mine["id"] and body["status"] == "done" and body["claimed_by"] == a.urn
    assert body["result"]["runner"] == "hive-verifier" and body["result"]["returncode"] == 1
    assert a.current_job is None
    assert a.poll_once() is False


def test_a_job_without_a_spec_line_completes_done_as_unknown(tmp_path):
    bus = FakeBus([verify_row(description="just a brief")])
    a = agent(bus, tmp_path, lambda *_a, **_k: pytest.fail("must not verify without a spec"))
    assert a.poll_once() is True
    [(_jid, body)] = bus.patches
    assert body["status"] == "done" and body["result"]["returncode"] == -1


def test_a_lost_claim_race_moves_on(tmp_path):
    bus = FakeBus([verify_row()])
    a = agent(bus, tmp_path)
    real = bus.__call__

    def racing(method, path, body=None, timeout=15):
        if "/claim?by=" in path:
            return 409, {"detail": "job already claimed or not available (race)"}
        return real(method, path, body, timeout)

    a.http = racing
    assert a.poll_once() is False
    assert bus.patches == []


def test_the_heartbeat_renews_the_lease_and_reregisters_on_404(tmp_path):
    bus = FakeBus([])
    a = agent(bus, tmp_path)
    a.current_job = "job-7"
    a.heartbeat_once()
    assert ("job-7", {"status": "claimed", "claimed_by": a.urn}) in bus.patches
    bus.heartbeat_code = 404
    a.heartbeat_once()
    assert len(bus.registered) == 2


def test_main_refuses_without_its_environment(monkeypatch):
    monkeypatch.delenv("HIVE_URL", raising=False)
    monkeypatch.delenv("HIVE_GIT_BASE", raising=False)
    assert hv.main() == 2


def test_worktree_cleanup_never_raises_on_a_git_deadline(tmp_path, monkeypatch):
    """_remove_base_worktree and _prune_stale_base_worktrees are documented never-raise: a StepTimeout from git must not escape."""

    def _boom(*_args, **_kwargs):
        raise hv.StepTimeout("deadline")

    monkeypatch.setattr(hv, "_git", _boom)
    hv._remove_base_worktree(tmp_path, tmp_path / "wt", 0.0)
    hv._prune_stale_base_worktrees(tmp_path, 0.0)
