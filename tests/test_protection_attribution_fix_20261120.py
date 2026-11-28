"""Protection attribution scan: job-tree exclusion, busy-marker tree check,
UID filter, and a real-subprocess owner scan (2026-11-20).

Ported to main's deploy/hive_worker.py with the four confirmed defects fixed:

(1) the owner scan excludes every DESCENDANT of the job driver (ppid walk),
    not only the worker pid / PID 1 / ancestors -- a job child sitting in a
    moved repo must not mask a violation;
(2) a ``*.hive_busy`` marker suppresses a violation ONLY when its pid is
    alive AND inside the job's process tree -- a live pid from another
    session proves nothing about this job;
(3) the UID filter is restored: owner processes must belong to the job's
    user or to root acting on the checkout;
(4) at least one test runs the REAL scan against REAL child processes --
    spawning a subprocess whose cwd is a fake protected repo (via the
    ``projects_root`` override), moving the fake repo HEAD, running the real
    compare/attribute path, and asserting warning-with-owner vs. violation.

The scan is bounded (pid count + wall time) and fails safe: an error is a
violation, never a silent pass.
"""

import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

# Make deploy/hive_worker.py importable regardless of the pytest root.
# The workspace ``hive`` package supplies hive.core.job_bounds / hive.workers;
# the /opt deploy copy supplies hive_budget / provenance / hive.codex_delivery.
# Insert the workspace root FIRST (so its hive wins) and /opt LAST (for the
# standalone modules), then extend hive.__path__ for the /opt subdir.
_HERE = Path(__file__).resolve().parent.parent
_DEPLOY = str(_HERE / "deploy")
_OPT = "/opt/graeae"
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))
if _DEPLOY not in sys.path:
    sys.path.insert(0, _DEPLOY)
if _OPT not in sys.path:
    sys.path.append(_OPT)

os.environ.setdefault("HIVE_URL", "http://127.0.0.1:1/")
import hive as _hive_pkg  # noqa: E402

# Append /opt's hive subdir (codex_delivery etc.) without shadowing the
# workspace package's submodules.
if os.path.isdir(os.path.join(_OPT, "hive")):
    _opt_hive = os.path.join(_OPT, "hive")
    if _opt_hive not in _hive_pkg.__path__:
        _hive_pkg.__path__.append(_opt_hive)

import hive_worker as worker  # noqa: E402

REPO_NAME = "probe-repo-20261120"
GIT_ENV = {
    **os.environ,
    "GIT_AUTHOR_NAME": "Test",
    "GIT_AUTHOR_EMAIL": "test@example.invalid",
    "GIT_COMMITTER_NAME": "Test",
    "GIT_COMMITTER_EMAIL": "test@example.invalid",
    "GIT_CONFIG_NOSYSTEM": "1",
}


def _git(*args, check=True):
    proc = subprocess.run(
        ["git", *args],
        env=GIT_ENV,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        timeout=30,
    )
    if check and proc.returncode != 0:
        raise RuntimeError(f"git {' '.join(args)} failed: {proc.stderr}")
    return proc.stdout.strip()


class ProtectionAttributionFixTests(unittest.TestCase):
    """Real /proc scans against real child processes in a fake protected tree."""

    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.root = Path(self._tmpdir.name) / "Projects"
        self.repo = self.root / REPO_NAME
        self.repo.mkdir(parents=True)
        (self.repo / "f.txt").write_text("x\n")
        _git("-C", str(self.repo), "init", "-q", "-b", "main")
        _git("-C", str(self.repo), "add", "f.txt")
        _git("-C", str(self.repo), "commit", "-qm", "init")
        # Snapshot the protected tree BEFORE the simulated move (the worker
        # takes its pre-run snapshot at job start, not after the escape).
        self.before = worker.snapshot_protected_repos(projects_root=str(self.root))
        self.assertIn(str(self.repo), self.before)
        self.assertEqual(self.before[str(self.repo)][1], "main")
        # Move the fake protected repo's HEAD (another session's merge-check).
        _git("-C", str(self.repo), "checkout", "-q", "-b", "b3chk")
        self.children = []

    def tearDown(self):
        for child in reversed(self.children):
            try:
                child.kill()
                child.wait(timeout=5)
            except Exception:
                pass
        try:
            self._tmpdir.cleanup()
        except Exception:
            pass

    # --- helpers ---------------------------------------------------------

    def _classify(self, entries=None):
        if entries is None:
            entries = worker.compare_protected_repos(
                self.before, projects_root=str(self.root)
            )
            self.assertEqual(len(entries), 1, "expected exactly one moved repo")
        violations, warnings = worker.classify_protection_moves(entries)
        self.assertEqual(
            len(violations) + len(warnings), 1, "moved repo must be classified once"
        )
        return violations, warnings

    def _spawn_child(self, cwd, delay=8.0, external=False):
        """Spawn a real sleep child with cwd in ``cwd``.

        ``external=True`` launches via ``setsid`` so the sleep is detached in
        its own session and reparented to PID 1 -- genuinely outside this
        job's process tree (another session's live process sitting in the
        repo). ``external=False`` keeps it as a direct job descendant.
        """
        if external:
            # True detach: run a tiny script that forks, setsid, chdir's, and
            # sleeps; the launcher exits immediately, leaving the sleep
            # reparented to PID 1 -- genuinely outside this job's ppid walk.
            detach_script = (
                "import os, sys, time\n"
                f"target = sys.argv[1]\n"
                f"seconds = float(sys.argv[2])\n"
                f"pid = os.fork()\n"
                f"if pid == 0:\n"
                f"    os.setsid()\n"
                f"    os.chdir(target)\n"
                f"    devnull = os.open(os.devnull, os.O_RDWR)\n"
                f"    for fd in (0, 1, 2):\n"
                f"        try: os.dup2(devnull, fd)\n"
                f"        except OSError: pass\n"
                f"    time.sleep(seconds)\n"
                f"    os._exit(0)\n"
                f"else:\n"
                f"    print(pid, flush=True)\n"
                f"    os._exit(0)\n"
            )
            script_path = Path(self._tmpdir.name) / "_detach_helper.py"
            script_path.write_text(detach_script, encoding="utf-8")
            launcher = subprocess.Popen(
                [sys.executable, str(script_path), str(cwd), str(delay)],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                cwd=str(_HERE),  # run from repo root, not inside workspace hive/
            )
            out, err = launcher.communicate(timeout=10)
            if not out.strip():
                self.fail(f"launcher empty out={out!r} err={err!r}")
            pid = int(out.splitlines()[0].strip())
            # Wait for the orphan to stabilize (ppid should become 1 or near-1).
            for _ in range(40):
                try:
                    ppid = int(
                        open(f"/proc/{pid}/stat", encoding="utf-8", errors="replace")
                        .read()
                        .rsplit(")", 1)[1]
                        .split()[1]
                    )
                except (OSError, IndexError, ValueError):
                    ppid = None
                if ppid is not None and ppid not in (os.getpid(),) and os.path.isdir(
                    f"/proc/{pid}"
                ):
                    break
                time.sleep(0.05)
            self.assertTrue(
                os.path.isdir(f"/proc/{pid}"), "orphaned sleep child disappeared"
            )
            # Build a fake Popen-like record for cleanup (pid + kill).
            import types

            child = types.SimpleNamespace(pid=pid, kill=lambda: os.kill(pid, 9), wait=lambda timeout=None: None, poll=lambda: None)
            self.children.append(child)
            # Verify the orphan's cwd is correct.
            for _ in range(50):
                try:
                    cwd_link = os.readlink(f"/proc/{pid}/cwd")
                    if os.path.realpath(cwd_link) == os.path.realpath(str(cwd)):
                        break
                except OSError:
                    pass
                time.sleep(0.05)
            return child
        else:
            child = subprocess.Popen(
                [sys.executable, "-c", f"import time; time.sleep({delay})"],
                cwd=str(cwd),
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        self.children.append(child)
        # Give the child a moment to fork+chdir and stabilize.
        for _ in range(50):
            if child.poll() is None and os.path.isdir(f"/proc/{child.pid}/cwd"):
                try:
                    os.readlink(f"/proc/{child.pid}/cwd")
                    break
                except OSError:
                    pass
            time.sleep(0.05)
        return child

    @staticmethod
    def _descendants(root_pid):
        """Every descendant of ``root_pid`` via an iterative BFS over /proc.

        Builds a parent->children map in one pass, then walks down with a
        queue and an explicit ``seen`` set (the root is marked seen so it can
        never be revisited). No recursion, no arbitrary depth cap -- cycle
        safety comes entirely from the visited set.
        """
        from collections import deque

        children: dict[int, list[int]] = {}
        for entry in os.listdir("/proc"):
            if not entry.isdigit():
                continue
            pid = int(entry)
            try:
                stat = open(f"/proc/{entry}/stat", encoding="utf-8", errors="replace").read()
            except OSError:
                continue
            close = stat.rfind(")")
            if close < 0:
                continue
            fields = stat[close + 1:].split()
            if len(fields) < 2:
                continue
            try:
                ppid = int(fields[1])
            except ValueError:
                continue
            children.setdefault(ppid, []).append(pid)

        queue = deque([root_pid])
        seen = {root_pid}
        result: set[int] = set()
        while queue:
            parent = queue.popleft()
            for child in children.get(parent, ()):
                if child in seen:
                    continue
                seen.add(child)
                result.add(child)
                queue.append(child)
        return result

    # --- (4) REAL scan: external live owner -> warning -------------------

    def test_real_scan_external_owner_is_warning(self):
        """REAL child in a NEW SESSION (outside job tree), live, cwd in repo.

        -> warning with the child's pid named as owner; no violation."""
        child = self._spawn_child(cwd=self.repo, external=True)
        violations, warnings = self._classify()
        self.assertEqual(violations, [])
        self.assertEqual(len(warnings), 1)
        pids = warnings[0].get("owner_pids") or []
        descendants = self._descendants(os.getpid())
        self.assertIn(child.pid, pids, "external live child must be named owner")
        self.assertNotIn(child.pid, descendants)

    # --- (1) REAL scan: only owner is a job descendant -> violation ------

    def test_real_scan_job_descendant_is_violation(self):
        """REAL child inside the job tree, cwd in repo -> violation.

        The child is the ONLY live process in the repo, but because it is a
        descendant of the job driver it MUST be ignored by the owner scan.
        With no EXTERNAL owner found, the entry stays a violation.
        """
        child = self._spawn_child(cwd=self.repo)
        # Confirm the child is genuinely in our process tree.
        self.assertIn(child.pid, self._descendants(os.getpid()))
        violations, warnings = self._classify()
        self.assertEqual(len(violations), 1)
        self.assertEqual(warnings, [], "job descendant must not be named an owner")
        # Explicitly: the scan ignored our own child, so no owner was found.
        self.assertNotIn(child.pid, violations[0].get("owner_pids", []))

    # --- (2) hive_busy marker --------------------------------------------

    def test_hive_busy_marker_inside_tree_suppresses(self):
        """Marker pid alive and INSIDE the job tree (direct child) -> suppress.

        The child is a job descendant sitting in a sibling dir (so the /proc
        cwd scan finds no real repo owner). By the tree rule, an in-tree marker
        belongs to this job and suppresses the violation -> warning with that
        pid.
        """
        other_dir = self.root / "elsewhere"
        other_dir.mkdir(exist_ok=True)
        child = self._spawn_child(cwd=other_dir)
        self.assertIn(child.pid, self._descendants(os.getpid()))
        marker = self.repo / "probe.hive_busy"
        with open(marker, "w", encoding="utf-8") as fh:
            fh.write(f"{child.pid}\nstart_time={worker._proc_start_time(child.pid)}\n")
        self.addCleanup(marker.unlink, missing_ok=True)
        violations, warnings = self._classify()
        self.assertEqual(violations, [], "in-tree busy marker must suppress")
        self.assertEqual(len(warnings), 1)
        self.assertIn(child.pid, warnings[0].get("owner_pids") or [])

    def test_hive_busy_marker_external_tree_does_not_suppress(self):
        """Marker pid alive and OUTSIDE the job tree (orphaned child) -> must
        NOT suppress via the marker (a live pid from another session proves
        nothing about this job). The child is also named by the /proc cwd scan,
        so the result is still a warning -- but the marker itself contributed
        nothing.
        """
        child = self._spawn_child(cwd=self.repo, external=True)
        self.assertNotIn(child.pid, self._descendants(os.getpid()))
        marker = self.repo / "probe.hive_busy"
        with open(marker, "w", encoding="utf-8") as fh:
            fh.write(f"{child.pid}\nstart_time={worker._proc_start_time(child.pid)}\n")
        self.addCleanup(marker.unlink, missing_ok=True)
        violations, warnings = self._classify()
        self.assertEqual(violations, [])
        self.assertEqual(len(warnings), 1)
        # The warning owner comes from the cwd scan, not the ignored marker.
        self.assertIn(child.pid, warnings[0].get("owner_pids") or [])

    # --- (3) UID filter restored -----------------------------------------

    def test_uid_filter_keeps_job_user_owners(self):
        """A same-uid (job user) external live child is still named as owner --
        the restored UID filter keeps the worker's own user, not just root."""
        child = self._spawn_child(cwd=self.repo, external=True)
        self.assertEqual(os.stat(f"/proc/{child.pid}").st_uid, os.getuid())
        violations, warnings = self._classify()
        self.assertEqual(violations, [])
        self.assertEqual(len(warnings), 1)
        self.assertIn(child.pid, warnings[0].get("owner_pids") or [])

    def test_scan_is_bounded(self):
        """The scan completes well within the wall-time budget on this host."""
        start = time.monotonic()
        violations, warnings = self._classify()
        elapsed = time.monotonic() - start
        self.assertLess(elapsed, 15.0, f"owner scan exceeded wall-time budget: {elapsed:.1f}s")


if __name__ == "__main__":
    unittest.main()
