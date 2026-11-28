"""Reference-clone cache regression: job clones must reuse a per-host cache.

Job workspaces were about 6 GB each because the worker made full clones (one
repo carries a 5 GB ``.git``). When ``HIVE_WORKER_REFERENCE_DIR`` is set and
a healthy bare cache lives under it, the worker clone must use
``git clone --reference-if-able`` (without ``--dissociate``) against that
cache: the job fetches only the head and base refs, shares the rest through
read-only alternates, and keeps the workspace ``.git`` small. The cache is
never written by jobs, and a missing or corrupt cache must fall back to a
normal clone. When the env var is unset the clone behaves exactly as before.

Loads ``deploy/hive_worker.py`` the same way
``test_clone_dup_refspec_20261118.py`` does and exercises the real helpers
against a local bare repo: no network, no bus.
"""

from __future__ import annotations

import importlib.util
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from types import ModuleType
from unittest import mock

WORKER_SRC = Path(__file__).resolve().parent.parent / "deploy" / "hive_worker.py"


def _load_worker():
    tmp = tempfile.mkdtemp(prefix="reference-clone-")
    env_saved = dict(os.environ)
    try:
        os.environ.setdefault("HIVE_URL", "http://127.0.0.1:1")
        os.environ.setdefault("WORKER_KIND", "zeroclaw")
        os.environ.setdefault("HIVE_WORKER_BUSY_DIR", os.path.join(tmp, "busy.d"))
        os.environ.setdefault("HIVE_WORKER_DRAIN_FILE", os.path.join(tmp, "drain"))
        os.environ.setdefault("POLL_INTERVAL", "0")
        os.environ.setdefault("HEARTBEAT_INTERVAL", "0")
        os.environ.setdefault("HOME", os.path.expanduser("~"))
        os.environ.setdefault("XDG_STATE_HOME", os.path.join(tmp, "state"))
        os.environ.pop("HIVE_WORKER_REFERENCE_DIR", None)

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
            spec = importlib.util.spec_from_file_location("reference_clone_worker", WORKER_SRC)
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


def _dir_size_bytes(path: Path) -> int:
    total = 0
    for root, _dirs, files in os.walk(path):
        for name in files:
            try:
                total += os.path.getsize(os.path.join(root, name))
            except OSError:
                pass
    return total


class ReferenceCloneTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory(prefix="reference-clone-repo-")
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
        self.env_base = dict(os.environ)

        bare = self.root / "origin.git"
        self.assertEqual(_git("init", "--quiet", "--bare", str(bare)).returncode, 0)
        seed = self.root / "seed"
        self.assertEqual(_git("init", "--quiet", "-b", "main", str(seed)).returncode, 0)
        (seed / "a.txt").write_text("a\n")
        self.assertEqual(_git("-C", str(seed), "add", ".").returncode, 0)
        self.assertEqual(_git("-C", str(seed), "commit", "-qm", "init", env=git_env).returncode, 0)
        self.head = "feature/widget-42"
        (seed / "b.txt").write_text("b\n")
        self.assertEqual(_git("-C", str(seed), "add", ".").returncode, 0)
        self.assertEqual(_git("-C", str(seed), "commit", "-qm", "head", env=git_env).returncode, 0)
        self.assertEqual(_git("-C", str(seed), "checkout", "-qb", self.head).returncode, 0)
        self.assertEqual(_git("-C", str(seed), "checkout", "-q", "--orphan", "filler-branch").returncode, 0)
        self.filler_bytes = 5 * 1024 * 1024
        (seed / "filler.bin").write_bytes(os.urandom(self.filler_bytes))
        self.assertEqual(_git("-C", str(seed), "add", "filler.bin").returncode, 0)
        self.assertEqual(_git("-C", str(seed), "commit", "-qm", "filler", env=git_env).returncode, 0)
        self.assertEqual(_git("-C", str(seed), "checkout", "-q", self.head).returncode, 0)
        self.assertEqual(
            _git("-C", str(seed), "push", "--quiet", str(bare), "main", self.head, "filler-branch", env=git_env).returncode,
            0,
        )
        self.seed_repo = seed
        self.repo_url = bare.as_uri()
        self.cache = self.root / "cache"
        self.workdir = self.root / "job-workspace"
        self.branches = [self.head, "main"]

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _cache_dir_for(self) -> str:
        with mock.patch.dict(os.environ, {"HIVE_WORKER_REFERENCE_DIR": str(self.cache)}):
            return hive_worker._reference_cache_dir(self.repo_url)

    def _clone_into(self, env: dict, capture: list | None = None) -> None:
        """Run the real _run_clone; record clone command lines if ``capture`` is given.

        The worker reads ``HIVE_WORKER_REFERENCE_DIR`` from ``os.environ`` at
        call time, so the env dict is patched into the process environment.
        The file URL forces transport without local clone hardlinks.
        """
        env = dict(env)
        env["GIT_CLONE_PROTECTION_ACTIVE"] = "0"
        real_run = subprocess.run
        if capture is not None:

            def _recording(cmd, *args, **kwargs):
                if isinstance(cmd, list) and cmd and cmd[0] == "git" and "clone" in cmd[1:3]:
                    capture.append(list(cmd))
                return real_run(cmd, *args, **kwargs)

            patched = mock.patch.object(hive_worker.subprocess, "run", side_effect=_recording)
        else:
            patched = mock.patch.object(hive_worker.subprocess, "run", side_effect=real_run)
        with mock.patch.dict(os.environ, env), patched:
            hive_worker._run_clone(self.repo_url, str(self.workdir), self.branches, env)

    def _clone_into_forcing_fallback(self, env: dict, cache_dir: str) -> None:
        """Run the real _run_clone with the clone command forced to fail,
        so the ``git init`` + ``git fetch`` fallback path runs.
        """
        env = dict(env)
        env["GIT_CLONE_PROTECTION_ACTIVE"] = "0"
        real_run = hive_worker._job_subprocess_run

        def _boom(cmd, *args, **kwargs):
            if cmd[:2] == ["git", "clone"] and "--reference-if-able" in cmd:
                raise subprocess.CalledProcessError(1, cmd, output=b"", stderr=b"forced failure")
            return real_run(cmd, *args, **kwargs)

        with mock.patch.dict(os.environ, env), mock.patch.object(
            hive_worker, "_job_subprocess_run", side_effect=_boom
        ):
            hive_worker._run_clone(self.repo_url, str(self.workdir), self.branches, env, cache_dir)

    def test_failed_reference_clone_uses_plain_fetch(self) -> None:
        cache_dir = self.cache / "cache.git"
        shutil.copytree(str(self.seed_repo / ".git"), str(cache_dir))
        self._clone_into_forcing_fallback(self.env_base, str(cache_dir))
        self.assertFalse((self.workdir / ".git/objects/info/alternates").exists())
        self.assertEqual((self.workdir / "b.txt").read_text(), "b\n")
        self.assertEqual(_git("-C", str(self.workdir), "cat-file", "-e", "refs/remotes/origin/main").returncode, 0)

    def test_explicit_reference_path_and_empty(self) -> None:
        cache_dir = self.cache / "cache.git"
        shutil.copytree(str(self.seed_repo / ".git"), str(cache_dir))
        real_run = hive_worker._job_subprocess_run
        commands = []
        def record(cmd, *args, **kwargs):
            commands.append(cmd)
            return real_run(cmd, *args, **kwargs)
        with mock.patch.object(hive_worker, "_job_subprocess_run", side_effect=record):
            hive_worker._run_clone(self.repo_url, str(self.workdir), self.branches, self.env_base, os.path.relpath(cache_dir))
        clone = next(c for c in commands if c[:2] == ["git", "clone"])
        self.assertEqual(clone[clone.index("--reference-if-able") + 1], str(cache_dir.resolve()))
        shutil.rmtree(self.workdir)
        with mock.patch.object(hive_worker, "_reference_cache_path", side_effect=AssertionError("unexpected lookup")):
            hive_worker._run_clone(self.repo_url, str(self.workdir), self.branches, self.env_base, "")

    def test_probe_trusts_only_reference_directory(self) -> None:
        cache_dir = self.cache / "cache.git"
        shutil.copytree(str(self.seed_repo / ".git"), str(cache_dir))
        real_run = hive_worker._job_subprocess_run
        commands = []
        def ownership_check(cmd, *args, **kwargs):
            commands.append(cmd)
            if f"safe.directory={cache_dir.resolve()}" not in cmd:
                raise subprocess.CalledProcessError(128, cmd, stderr=b"dubious ownership")
            return real_run(cmd, *args, **kwargs)
        with mock.patch.object(hive_worker, "_job_subprocess_run", side_effect=ownership_check):
            self.assertTrue(hive_worker._reference_is_usable(str(cache_dir)))
        self.assertTrue(all(c[1:3] == ["-c", f"safe.directory={cache_dir.resolve()}"] for c in commands))

    def test_rejected_cache_is_logged_without_url(self) -> None:
        with mock.patch.dict(os.environ, {"HIVE_WORKER_REFERENCE_DIR": str(self.cache)}), \
             mock.patch("builtins.print") as output:
            self.assertEqual(hive_worker._reference_cache_path("https://u:T@h/o/r.git"), "")
        message = str(output.call_args)
        self.assertIn("rejected", message)
        self.assertNotIn("https://", message)
        self.assertNotIn("u:T", message)

    def test_credential_free_cache_keys(self) -> None:
        pairs = [("https://u:T@h/o/r.git", "https://h/o/r.git"),
                 ("ssh://u:T@h/o/r.git", "ssh://h/o/r.git"),
                 ("u:T@h:r.git", "h:r.git"),
                 ("git@h:o/r.git", "h:o/r.git"),
                 ("h:o/r.git", "h:o/r.git")]
        with mock.patch.dict(os.environ, {"HIVE_WORKER_REFERENCE_DIR": str(self.cache)}):
            for url, clean in pairs:
                with self.subTest(url=url):
                    leaf = os.path.basename(hive_worker._reference_cache_dir(url))
                    self.assertNotIn("T", leaf)
                    self.assertNotIn("u:", leaf)
                    self.assertEqual(leaf, os.path.basename(hive_worker._reference_cache_dir(clean)))

    def test_cache_dir_unset_returns_empty(self) -> None:
        self.assertNotIn("HIVE_WORKER_REFERENCE_DIR", self.env_base)
        self.assertEqual(hive_worker._reference_cache_dir(self.repo_url), "")
        self.assertEqual(hive_worker._reference_cache_path(self.repo_url), "")

    def test_clone_uses_reference_when_set(self) -> None:
        """Healthy cache under HIVE_WORKER_REFERENCE_DIR is used read-only."""
        shutil.copytree(str(self.seed_repo / ".git"), self._cache_dir_for())
        env = dict(self.env_base)
        env["HIVE_WORKER_REFERENCE_DIR"] = str(self.cache)
        with mock.patch.dict(os.environ, env):
            path = hive_worker._reference_cache_path(self.repo_url)
            self.assertEqual(
                os.path.abspath(path), os.path.abspath(self._cache_dir_for())
            )

        captured: list = []
        self._clone_into(env, captured)

        clone_cmds = [c for c in captured if c[1] == "clone"]
        self.assertTrue(clone_cmds, "git clone was not executed")
        cmd = clone_cmds[0]
        self.assertIn("--reference-if-able", cmd)
        self.assertEqual(cmd[cmd.index("--reference-if-able") + 1], self._cache_dir_for())
        self.assertNotIn("--dissociate", cmd)

        # The clone landed on head with base fetched, as always.
        head_out = _git("-C", str(self.workdir), "symbolic-ref", "--short", "HEAD").stdout.strip()
        self.assertEqual(head_out, self.head)
        self.assertIn("remotes/origin/main", _git("-C", str(self.workdir), "branch", "-a").stdout)
        # Shared objects live in the host cache via read-only alternates.
        alternates = self.workdir / ".git" / "objects" / "info" / "alternates"
        self.assertTrue(alternates.is_file())
        self.assertEqual(
            alternates.read_text().strip(),
            self._cache_dir_for() + "/objects",
        )

    def test_clone_fallback_when_cache_missing(self) -> None:
        """Cache dir configured but the bare cache is absent: normal clone."""
        env = dict(self.env_base)
        env["HIVE_WORKER_REFERENCE_DIR"] = str(self.cache)
        with mock.patch.dict(os.environ, env):
            self.assertEqual(hive_worker._reference_cache_path(self.repo_url), "")

        captured: list = []
        self._clone_into(env, captured)

        clone_cmds = [c for c in captured if c[1] == "clone"]
        self.assertTrue(clone_cmds)
        self.assertNotIn("--reference-if-able", clone_cmds[0])
        self.assertFalse((self.workdir / ".git" / "objects" / "info" / "alternates").exists())
        self.assertEqual(
            _git("-C", str(self.workdir), "symbolic-ref", "--short", "HEAD").stdout.strip(),
            self.head,
        )

    def test_clone_fallback_when_cache_corrupt(self) -> None:
        """Present but broken cache directory: usable check fails, normal clone."""
        os.makedirs(self._cache_dir_for(), exist_ok=True)
        (Path(self._cache_dir_for()) / "not-a-repo").write_text("garbage\n")
        env = dict(self.env_base)
        env["HIVE_WORKER_REFERENCE_DIR"] = str(self.cache)
        with mock.patch.dict(os.environ, env):
            self.assertFalse(hive_worker._reference_is_usable(self._cache_dir_for()))
            self.assertEqual(hive_worker._reference_cache_path(self.repo_url), "")

        captured: list = []
        self._clone_into(env, captured)

        clone_cmds = [c for c in captured if c[1] == "clone"]
        self.assertTrue(clone_cmds)
        self.assertNotIn("--reference-if-able", clone_cmds[0])
        self.assertFalse((self.workdir / ".git" / "objects" / "info" / "alternates").exists())
        self.assertEqual(
            _git("-C", str(self.workdir), "symbolic-ref", "--short", "HEAD").stdout.strip(),
            self.head,
        )

    def test_workspace_git_smaller_with_reference(self) -> None:
        """With a shared cache, the workspace .git excludes cached filler."""
        shutil.copytree(str(self.seed_repo / ".git"), self._cache_dir_for())
        env_ref = dict(self.env_base)
        env_ref["HIVE_WORKER_REFERENCE_DIR"] = str(self.cache)
        env_plain = dict(self.env_base)
        env_plain.pop("HIVE_WORKER_REFERENCE_DIR", None)

        self._clone_into(env_ref)
        ref_size = _dir_size_bytes(self.workdir / ".git/objects")
        # Both branches must be present even when shared storage is used.
        for branch in (self.head, "main"):
            self.assertIn(
                f"refs/remotes/origin/{branch}",
                _git("-C", str(self.workdir), "for-each-ref").stdout,
            )
        alternates = self.workdir / ".git" / "objects" / "info" / "alternates"
        self.assertTrue(alternates.is_file(), "reference clone must use alternates")
        self.assertEqual(
            alternates.read_text().strip(),
            self._cache_dir_for() + "/objects",
        )
        shutil.rmtree(str(self.workdir))

        self._clone_into(env_plain)
        plain_size = _dir_size_bytes(self.workdir / ".git/objects")
        self.assertFalse(
            (self.workdir / ".git" / "objects" / "info" / "alternates").exists(),
            "plain clone must not use alternates",
        )
        self.assertGreaterEqual(plain_size - ref_size, 0.8 * self.filler_bytes)

    def test_no_change_when_unset(self) -> None:
        """Without HIVE_WORKER_REFERENCE_DIR the clone command is untouched."""
        env = dict(self.env_base)
        env.pop("HIVE_WORKER_REFERENCE_DIR", None)
        with mock.patch.dict(os.environ, env):
            self.assertEqual(hive_worker._reference_cache_path(self.repo_url), "")

        captured: list = []
        self._clone_into(env, captured)

        clone_cmds = [c for c in captured if c[1] == "clone"]
        self.assertTrue(clone_cmds)
        cmd = clone_cmds[0]
        self.assertNotIn("--reference-if-able", cmd)
        self.assertNotIn("--dissociate", cmd)
        # Command shape is exactly the pre-change plain clone.
        self.assertEqual(cmd[:3], ["git", "clone", "--quiet"])
        self.assertIn("--no-checkout", cmd)
        self.assertFalse((self.workdir / ".git" / "objects" / "info" / "alternates").exists())
        self.assertEqual(
            _git("-C", str(self.workdir), "symbolic-ref", "--short", "HEAD").stdout.strip(),
            self.head,
        )

    def test_reference_cache_dir_is_confined_and_sanitized(self) -> None:
        """URL-derived names stay inside the configured cache dir."""
        env = dict(self.env_base)
        env["HIVE_WORKER_REFERENCE_DIR"] = str(self.cache)
        with mock.patch.dict(os.environ, env):
            path = hive_worker._reference_cache_dir("ssh://git@example.com/repo.git")
        self.assertTrue(path.startswith(os.path.realpath(str(self.cache)) + os.sep))
        self.assertRegex(os.path.basename(path), r"^[0-9a-f]{64}\.git$")
        # A crafted URL must not escape the cache root.
        with mock.patch.dict(os.environ, env):
            evil = hive_worker._reference_cache_dir("ssh://x.com/../../etc/passwd.git")
        if evil:
            real = os.path.realpath(evil)
            self.assertTrue(real.startswith(os.path.realpath(str(self.cache)) + os.sep))


if __name__ == "__main__":
    unittest.main()
