"""Clone-dedup regression: a duplicate/overlapping fetch refspec must not fail the clone.

Live 2026-11-18: workers failed with ``fatal: multiple updates for ref
'refs/remotes/origin/review/hv/<name>-<jobid>' not allowed`` (failure_reason
``clone_failed``). A ``review/hv/<name>-<jobid>`` head branch is matched twice
when an extra ``remote.origin.fetch`` refspec overlaps the default
``+refs/heads/*`` wildcard -- or when the same ref is requested twice -- and
git refuses to update one remote-tracking ref from two sources.

Loads ``deploy/hive_worker.py`` the same way
``test_worker_claim_loop_20261029.py`` does and exercises the real helpers
against a local bare repo: no network, no bus.
"""

from __future__ import annotations

import importlib.util
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from types import ModuleType
from unittest import mock

WORKER_SRC = Path(__file__).resolve().parent / "deploy" / "hive_worker.py"


def _load_worker():
    tmp = tempfile.mkdtemp(prefix="clone-dedup-")
    env_saved = dict(os.environ)
    try:
        os.environ.setdefault("HIVE_URL", "http://127.0.0.1:1")
        os.environ.setdefault("WORKER_KIND", "zeroclaw")
        os.environ.setdefault("HIVE_WORKER_BUSY_DIR", os.path.join(tmp, "busy.d"))
        os.environ.setdefault("HIVE_WORKER_DRAIN_FILE", os.path.join(tmp, "drain"))
        os.environ.setdefault("POLL_INTERVAL", "0")
        os.environ.setdefault("HEARTBEAT_INTERVAL", "0")
        os.environ.setdefault("HOME", tmp)
        os.environ.setdefault("XDG_STATE_HOME", os.path.join(tmp, "state"))

        budget = ModuleType("hive_budget")
        budget.FAILURE_REASON = "budget_exceeded"
        provenance = ModuleType("provenance")
        provenance.STATIC_AGENT_MODELS = {}
        provenance.KNOWN_COST_TIERS = set()
        stubs: dict[str, ModuleType] = {
            "hive_budget": budget,
            "provenance": provenance,
        }
        for name in ("codex_delivery", "llm_roles", "push_policy", "review_evidence"):
            module = ModuleType("hive." + name)
            if name == "codex_delivery":
                module.fleet_git_env = lambda url, env=None, **kw: dict(env or os.environ)
                module.argonas_login_check = lambda *a, **kw: (True, "")
            if name == "push_policy":
                module.argonas_url_for_slug = lambda slug: slug
            stubs["hive." + name] = module

        added = [key for key in stubs if key not in sys.modules]
        for key in added:
            sys.modules[key] = stubs[key]
        try:
            spec = importlib.util.spec_from_file_location("clone_dedup_worker", WORKER_SRC)
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
        finally:
            for key in added:
                sys.modules.pop(key, None)
    finally:
        os.environ.clear()
        os.environ.update(env_saved)
    return module


hive_worker = _load_worker()


def _git(*args: str, cwd: Path | str | None = None, env: dict | None = None) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["git", *args],
        cwd=str(cwd) if cwd is not None else None,
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )


class CloneDedupTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory(prefix="clone-dedup-repo-")
        self.root = Path(self.tmp.name)
        git_env = dict(os.environ)
        git_env.update(
            {
                "GIT_AUTHOR_NAME": "t",
                "GIT_AUTHOR_EMAIL": "t@example.com",
                "GIT_COMMITTER_NAME": "t",
                "GIT_COMMITTER_EMAIL": "t@example.com",
            }
        )
        self.git_env = git_env
        bare = self.root / "origin.git"
        self.assertEqual(_git("init", "--quiet", "--bare", str(bare)).returncode, 0)
        seed = self.root / "seed"
        self.assertEqual(_git("init", "--quiet", "-b", "main", str(seed)).returncode, 0)
        (seed / "a.txt").write_text("a\n")
        self.assertEqual(_git("-C", str(seed), "add", ".").returncode, 0)
        self.assertEqual(_git("-C", str(seed), "commit", "-qm", "init", env=git_env).returncode, 0)
        self.head = "review/hv/widget-abc123"
        self.base = "main"
        self.assertEqual(_git("-C", str(seed), "branch", self.head, env=git_env).returncode, 0)
        # A holding ref whose name maps onto the head's remote-tracking ref:
        # an extra `remote.origin.fetch` refspec for it overlaps the default
        # `+refs/heads/*` wildcard on exactly one destination.
        self.held = "refs/hive-held/widget-abc123"
        self.assertEqual(_git("-C", str(seed), "update-ref", self.held, "HEAD", env=git_env).returncode, 0)
        self.assertEqual(
            _git("-C", str(seed), "push", "--quiet", str(bare), "main", self.head, self.held, env=git_env).returncode,
            0,
        )
        self.repo_url = str(bare)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_refspecs_request_each_ref_once(self) -> None:
        specs = hive_worker._clone_refspecs([self.head, self.base, self.head, "", "-evil"])
        self.assertEqual(
            specs,
            [
                f"+refs/heads/{self.head}:refs/remotes/origin/{self.head}",
                f"+refs/heads/{self.base}:refs/remotes/origin/{self.base}",
            ],
        )

    def test_refspecs_drop_colon_injected_branch_names(self) -> None:
        """A name with ':' would split the refspec into an arbitrary source/destination."""
        specs = hive_worker._clone_refspecs([self.head, self.base, "main:evil", "/"])
        self.assertEqual(
            specs,
            [
                f"+refs/heads/{self.head}:refs/remotes/origin/{self.head}",
                f"+refs/heads/{self.base}:refs/remotes/origin/{self.base}",
            ],
        )

    def test_clone_env_scrubs_inherited_fetch_refspecs(self) -> None:
        env = {
            "GIT_CONFIG_COUNT": "3",
            "GIT_CONFIG_KEY_0": "remote.origin.fetch",
            "GIT_CONFIG_VALUE_0": "+refs/hive-held/*:refs/remotes/origin/review/hv/*",
            "GIT_CONFIG_KEY_1": "user.name",
            "GIT_CONFIG_VALUE_1": "fleet",
            "GIT_CONFIG_KEY_2": "REMOTE.ORIGIN.FETCH",
            "GIT_CONFIG_VALUE_2": "+refs/heads/*:refs/remotes/origin/*",
        }
        scrubbed = hive_worker._clone_env(self.repo_url, env)
        self.assertNotIn("GIT_CONFIG_KEY_1", scrubbed)
        self.assertEqual(scrubbed.get("GIT_CONFIG_COUNT"), "1")
        self.assertEqual(scrubbed.get("GIT_CONFIG_KEY_0"), "user.name")
        self.assertEqual(scrubbed.get("GIT_CONFIG_VALUE_0"), "fleet")

    def test_clone_env_rebuilds_gapped_indices(self) -> None:
        env = {
            "GIT_CONFIG_COUNT": "5",
            "GIT_CONFIG_KEY_0": "user.name",
            "GIT_CONFIG_VALUE_0": "fleet",
            "GIT_CONFIG_KEY_1": "remote.origin.fetch",
            "GIT_CONFIG_VALUE_1": "+refs/hive-held/*:refs/remotes/origin/review/hv/*",
            # Index 2 missing entirely (gap); index 3 fetch, index 4 kept.
            "GIT_CONFIG_KEY_3": "REMOTE.ORIGIN.FETCH",
            "GIT_CONFIG_VALUE_3": "+refs/heads/*:refs/remotes/origin/*",
            "GIT_CONFIG_KEY_4": "user.email",
            "GIT_CONFIG_VALUE_4": "fleet@example.com",
            "OTHER": "kept",
        }
        scrubbed = hive_worker._clone_env(self.repo_url, env)
        self.assertEqual(scrubbed.get("GIT_CONFIG_COUNT"), "2")
        self.assertEqual(scrubbed.get("GIT_CONFIG_KEY_0"), "user.name")
        self.assertEqual(scrubbed.get("GIT_CONFIG_VALUE_0"), "fleet")
        self.assertEqual(scrubbed.get("GIT_CONFIG_KEY_1"), "user.email")
        self.assertEqual(scrubbed.get("GIT_CONFIG_VALUE_1"), "fleet@example.com")
        self.assertNotIn("GIT_CONFIG_KEY_2", scrubbed)
        self.assertEqual(scrubbed.get("OTHER"), "kept")

    def test_clone_env_scrubs_all_fetch(self) -> None:
        env = {
            "GIT_CONFIG_COUNT": "1",
            "GIT_CONFIG_KEY_0": "remote.origin.fetch",
            "GIT_CONFIG_VALUE_0": "+refs/hive-held/*:refs/remotes/origin/review/hv/*",
        }
        scrubbed = hive_worker._clone_env(self.repo_url, env)
        self.assertNotIn("GIT_CONFIG_COUNT", scrubbed)
        self.assertNotIn("GIT_CONFIG_KEY_0", scrubbed)

    def test_run_clone_fallback_uses_scrubbed_env(self) -> None:
        """Hostile global fetch refspec: fallback fetch must not collide."""
        hostile = dict(os.environ)
        hostile["GIT_CONFIG_COUNT"] = "1"
        hostile["GIT_CONFIG_KEY_0"] = "remote.origin.fetch"
        hostile["GIT_CONFIG_VALUE_0"] = (
            "+refs/hive-held/widget-abc123:"
            f"refs/remotes/origin/{self.head}"
        )
        workdir = str(self.root / "job-fallback")
        calls: list[list[str]] = []
        real_run = hive_worker._job_subprocess_run

        def _spy(cmd: list[str], **kwargs):  # type: ignore[no-untyped-def]
            if isinstance(cmd, list) and cmd[:2] == ["git", "clone"]:
                calls.append(list(cmd))
                raise subprocess.CalledProcessError(128, cmd, output="multiple updates for ref")
            if isinstance(cmd, list) and cmd[:2] == ["git", "fetch"]:
                fetch_env = kwargs.get("env") or {}
                count = int(fetch_env.get("GIT_CONFIG_COUNT", "0") or 0)
                for i in range(count):
                    self.assertNotEqual(
                        str(fetch_env.get(f"GIT_CONFIG_KEY_{i}", "")).strip().lower(),
                        "remote.origin.fetch",
                    )
            return real_run(cmd, **kwargs)

        with mock.patch.object(hive_worker, "WORKSPACE_ROOT", str(self.root)):
            with mock.patch.object(hive_worker, "_job_subprocess_run", side_effect=_spy):
                hive_worker._run_clone(self.repo_url, workdir, [self.head, self.base], hostile)
        self.assertTrue(calls)
        origin_head = _git("-C", workdir, "rev-parse", "--verify", f"refs/remotes/origin/{self.head}").stdout.strip()
        self.assertTrue(origin_head)
        # HEAD must sit on the local head branch, not detached or on main.
        branch = _git("-C", workdir, "symbolic-ref", "--short", "HEAD").stdout.strip()
        self.assertEqual(branch, self.head)

    def test_new_branch_fallback_does_not_fetch_absent_head(self) -> None:
        """A new head clones its existing base even when plain clone falls back."""
        missing_head = "review/hv/not-yet-pushed"
        branches = hive_worker._job_clone_branches(self.base, missing_head, self.base, False)
        self.assertEqual(branches, [self.base])

        workdir = str(self.root / "new-branch-fallback")
        fetches: list[list[str]] = []
        real_run = hive_worker._job_subprocess_run

        def _spy(cmd: list[str], **kwargs):  # type: ignore[no-untyped-def]
            if isinstance(cmd, list) and cmd[:2] == ["git", "clone"]:
                raise subprocess.CalledProcessError(128, cmd, output="multiple updates for ref")
            if isinstance(cmd, list) and cmd[:2] == ["git", "fetch"]:
                fetches.append(list(cmd))
            return real_run(cmd, **kwargs)

        with mock.patch.object(hive_worker, "WORKSPACE_ROOT", str(self.root)):
            with mock.patch.object(hive_worker, "_job_subprocess_run", side_effect=_spy):
                hive_worker._run_clone(self.repo_url, workdir, branches, dict(os.environ))

        self.assertTrue(fetches)
        self.assertEqual(len(fetches), 1)
        self.assertNotIn(f"refs/heads/{missing_head}", " ".join(fetches[0]))
        self.assertTrue(_git("-C", workdir, "rev-parse", "--verify", f"refs/remotes/origin/{self.base}").stdout.strip())
        self.assertEqual(
            hive_worker._job_clone_branches(self.head, self.head, self.base, True),
            [self.head, self.base],
        )

    def test_run_clone_succeeds_when_plain_clone_fails_with_duplicate(self) -> None:
        """The duplicate-refspec case: plain clone fails, _run_clone succeeds."""
        # Prove the fixture reproduces the live failure first: a configured
        # extra fetch refspec overlapping the default wildcard on the
        # review/hv head makes a plain clone fail exactly as the workers saw.
        hostile = dict(os.environ)
        hostile["GIT_CONFIG_COUNT"] = "1"
        hostile["GIT_CONFIG_KEY_0"] = "remote.origin.fetch"
        hostile["GIT_CONFIG_VALUE_0"] = (
            "+refs/hive-held/widget-abc123:"
            f"refs/remotes/origin/{self.head}"
        )
        plain = self.root / "plain"
        proc = _git("clone", "--quiet", "--no-checkout", self.repo_url, str(plain), env=hostile)
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("multiple updates for ref", (proc.stderr or "") + (proc.stdout or ""))

        workdir = str(self.root / "job-workdir")
        with mock.patch.object(hive_worker, "WORKSPACE_ROOT", str(self.root)):
            hive_worker._run_clone(self.repo_url, workdir, [self.head, self.head, self.base], hostile)
        self.assertTrue(os.path.isdir(workdir))
        head_sha = _git("-C", workdir, "rev-parse", "HEAD").stdout.strip()
        origin_head = _git("-C", workdir, "rev-parse", "--verify", f"refs/remotes/origin/{self.head}").stdout.strip()
        origin_base = _git("-C", workdir, "rev-parse", "--verify", f"refs/remotes/origin/{self.base}").stdout.strip()
        self.assertTrue(head_sha)
        self.assertEqual(head_sha, origin_head)
        self.assertTrue(origin_base)
        branch = _git("-C", workdir, "symbolic-ref", "--short", "HEAD").stdout.strip()
        self.assertEqual(branch, self.head)


if __name__ == "__main__":
    unittest.main()
