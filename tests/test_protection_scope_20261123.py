"""Protection scope: the worker must only inspect what the job could touch.

The arm64 build host (2026-11-23) ran a Codex-kind job while ANOTHER session
kept an unrelated git checkout (Sky1) under the same user home. The worker's
protection check attributed checkout movement inside the workspace root --
sibling job directories and the job's own clone -- to this job, producing
``protection_violation`` for work the job never touched.

These tests cover the fix in ``deploy/hive_worker.py`` against a CONTROLLED
fake home passed explicitly as ``projects_root`` -- never the real host's
``~/Projects``, so the result cannot depend on host state:

* ``_protected_repos`` / ``snapshot_protected_repos`` -- with BOTH scopes
  supplied, checkouts inside the workspace root or the job workspace are
  excluded from the scan; checkouts outside both scopes (another session's
  Sky1-style clone under the home) stay protected -- that is the escape
  defence. With EITHER scope missing the scan falls back to the legacy
  unscoped behaviour (a partial scope never silently narrows the scan).
* ``compare_protected_repos`` -- the post-run scan uses the same scoping,
  so with both scopes only outside moves are reported.
* ``filter_protected_moves`` -- in-scope entries are returned in the
  dropped list (never attributed to the job); outside entries stay
  violations; a partial or missing scope drops nothing. An entry with a
  missing/blank/non-string path is NEVER dropped (realpath of an empty
  path would resolve to the CWD inside the workspace and silently discard
  it), and entry paths expand '~' before realpath just like the scopes.
* ``_run_job_inner`` wiring -- the pre-run snapshot, the post-run compare
  and the defence-in-depth filter all receive
  ``workspace_root=WORKSPACE_ROOT`` and ``job_workspace=workdir``; dropping
  either argument from any of the three calls fails the wiring test.
* Tilde scope paths expand against HOME exactly like ``projects_root``.
* Outside-write protection -- a protected checkout moved outside both
  workspace scopes stays a violation, and becomes a warning when an
  external live owner is named (``classify_protection_moves``; the real
  /proc owner scan against live child processes is covered by
  ``test_protection_attribution_fix_20261120.py``).
* Protected-branch refusal -- ``assert_workdir_in_workspace`` still refuses
  any workdir that escapes out of WORKSPACE_ROOT.
"""

import importlib.util
import os
import subprocess
import sys
import tempfile
import types
import unittest
import uuid
from pathlib import Path
from unittest.mock import patch

import pytest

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

if os.path.isdir(os.path.join(_OPT, "hive")):
    _opt_hive = os.path.join(_OPT, "hive")
    if _opt_hive not in _hive_pkg.__path__:
        _hive_pkg.__path__.append(_opt_hive)

import hive_worker as worker  # noqa: E402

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


class ProtectionScopeTests(unittest.TestCase):
    """Fake home with an unrelated dirty checkout next to the job workspace.

    Layout (all git repos start on ``main`` with one commit)::

        home/
          Sky1/                        outside both scopes -> protected
          hive-workspaces/             <- workspace_root
            shared-checkout/           inside workspace root -> excluded
            <job_id>/                  <- job_workspace (itself a clone)
            99999999-.../Sky1-sibling/ sibling job dir -> excluded

    ``projects_root`` is always passed explicitly (the fake home or the
    workspace root), so no test ever scans the real host's ``~/Projects``.
    """

    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.home = Path(self._tmpdir.name)
        self.workspace_root = self.home / "hive-workspaces"
        self.job_id = "01a206c8-f32c-7034-9036-cf38809b61cb"
        self.job_workspace = self.workspace_root / self.job_id
        # In production the job workdir IS the clone, so the job workspace
        # itself is a git repo here too (depth 2 under the fake home, where
        # the bounded scan can reach it).
        self._init_repo(self.job_workspace)
        # An unrelated dirty checkout NEXT to the job workspace (sibling job
        # dir) -- lives inside the workspace root, so the job could reach it,
        # but it is not this job's.
        self.sibling_job = self.workspace_root / "99999999-9999-9999-9999-999999999999"
        self.sibling_repo = self.sibling_job / "Sky1-sibling"
        self._init_repo(self.sibling_repo)
        # A checkout directly under the workspace root (depth 2 under the
        # home): in scope, and reachable by the scan from the fake home.
        self.in_root_repo = self.workspace_root / "shared-checkout"
        self._init_repo(self.in_root_repo)
        # The Sky1 checkout under the user home, OUTSIDE the workspace root.
        self.sky1 = self.home / "Sky1"
        self._init_repo(self.sky1)

    def tearDown(self):
        try:
            self._tmpdir.cleanup()
        except Exception:
            pass

    def _init_repo(self, path: Path):
        path.mkdir(parents=True, exist_ok=True)
        (path / "f.txt").write_text("x\n")
        _git("-C", str(path), "init", "-q", "-b", "main")
        _git("-C", str(path), "add", "f.txt")
        _git("-C", str(path), "commit", "-qm", "init")

    def _moved(self, path: Path) -> dict:
        return {"path": str(path), "before": ("sha-a", "main"), "after": ("sha-b", "feature")}

    def _move(self, path: Path, branch: str = "moved"):
        _git("-C", str(path), "checkout", "-q", "-b", branch)
        (path / "f.txt").write_text("moved\n")
        _git("-C", str(path), "commit", "-qam", "move")

    def _snapshot(self, projects_root: Path, **scopes):
        return worker.snapshot_protected_repos(env=GIT_ENV, projects_root=str(projects_root), **scopes)

    def _both_scopes(self) -> dict:
        return {"workspace_root": str(self.workspace_root), "job_workspace": str(self.job_workspace)}

    # --- filter_protected_moves: path scoping ----------------------------

    def test_sibling_checkout_in_workspace_root_does_not_violate(self):
        """An unrelated dirty checkout next to the job workspace (inside the
        workspace root, outside the job's own dir) must NOT trigger
        protection_violation -- it is returned in the dropped list."""
        moved = [self._moved(self.sibling_repo)]
        violations, dropped = worker.filter_protected_moves(moved, **self._both_scopes())
        self.assertEqual(violations, [], "sibling checkout in workspace root must be ignored")
        self.assertEqual(dropped, moved, "the in-scope entry must be surfaced, not discarded")

    def test_outside_workspace_still_violates(self):
        """A write outside both the job workspace and the workspace root
        (the Sky1 checkout under the user home) still violates."""
        moved = [self._moved(self.sky1)]
        violations, dropped = worker.filter_protected_moves(moved, **self._both_scopes())
        self.assertEqual(len(violations), 1, "outside-write must stay a violation")
        self.assertEqual(violations[0]["path"], str(self.sky1))
        self.assertEqual(dropped, [])

    def test_job_workspace_move_is_not_a_violation(self):
        """The job's OWN checkout (inside the job workspace) is never a
        protected-path violation -- the job is allowed to work there."""
        inside = self.job_workspace / "repo"
        moved = [self._moved(inside)]
        violations, dropped = worker.filter_protected_moves(moved, **self._both_scopes())
        self.assertEqual(violations, [])
        self.assertEqual(dropped, moved)

    def test_filter_returns_dropped_entries_in_second_list(self):
        """The second tuple element carries the dropped in-scope entries
        (order preserved), not an unconditional empty list."""
        sibling_entry = self._moved(self.sibling_repo)
        inside_entry = self._moved(self.job_workspace / "repo")
        outside_entry = self._moved(self.sky1)
        moved = [sibling_entry, inside_entry, outside_entry]
        violations, dropped = worker.filter_protected_moves(moved, **self._both_scopes())
        self.assertEqual(violations, [outside_entry])
        self.assertEqual(dropped, [sibling_entry, inside_entry])

    def test_filter_partial_or_missing_scope_drops_nothing(self):
        """When EITHER scope is missing nothing is dropped: a partial scope
        never silently narrows the check (legacy behaviour)."""
        moved = [self._moved(self.sibling_repo), self._moved(self.sky1)]
        for scopes in (
            {},
            {"workspace_root": str(self.workspace_root)},
            {"job_workspace": str(self.job_workspace)},
        ):
            with self.subTest(scopes=sorted(scopes)):
                violations, dropped = worker.filter_protected_moves(moved, **scopes)
                self.assertEqual(violations, moved)
                self.assertIsNot(violations, moved, "must return a copy, not the input list")
                self.assertEqual(dropped, [])

    def test_filter_trailing_separator_on_scope_is_in_scope(self):
        """A scope supplied with a trailing separator still scopes correctly:
        containment is decided by ``commonpath``, not by string prefix, so
        ``workspace_root + os.sep`` doubling never misjudges the entry."""
        moved = [self._moved(self.sibling_repo), self._moved(self.sky1)]
        violations, dropped = worker.filter_protected_moves(
            moved,
            workspace_root=str(self.workspace_root) + os.sep,
            job_workspace=str(self.job_workspace) + os.sep,
        )
        self.assertEqual(dropped, [moved[0]], "the in-scope entry must still be dropped")
        self.assertEqual(violations, [moved[1]], "the outside entry must still violate")

    def test_filter_shared_prefix_sibling_is_not_in_scope(self):
        """A directory whose name merely shares the scope's prefix
        (``<workspace>-extra``) is NOT inside the scope and must violate."""
        lookalike_root = Path(str(self.workspace_root) + "-extra")
        lookalike_repo = lookalike_root / "checkout"
        self._init_repo(lookalike_repo)
        moved = [self._moved(lookalike_repo)]
        violations, dropped = worker.filter_protected_moves(moved, **self._both_scopes())
        self.assertEqual(dropped, [], "a shared-prefix sibling is not in scope")
        self.assertEqual(violations, moved)

    def test_filter_symlinked_entry_is_judged_by_its_target(self):
        """An entry reported at a symlink is resolved before judging: pointing
        inside the scope drops it, pointing outside the scope violates."""
        inside_target = self.workspace_root / "shared-checkout"
        link_in = self.home / "link-in"
        os.symlink(inside_target, link_in)
        link_out = self.home / "link-out"
        os.symlink(self.sky1, link_out)
        violations, dropped = worker.filter_protected_moves(
            [self._moved(link_in), self._moved(link_out)], **self._both_scopes()
        )
        self.assertEqual([e["path"] for e in dropped], [str(link_in)])
        self.assertEqual([e["path"] for e in violations], [str(link_out)])

    def test_within_root_root_directory_scope(self):
        """A ``/`` scope contains every absolute path; ``root + os.sep``
        would be ``//`` and the old prefix check would miss it."""
        self.assertTrue(worker._within_root(str(self.sky1), os.sep))
        self.assertTrue(worker._within_root(os.sep, os.sep))
        self.assertFalse(worker._within_root(str(self.sky1), str(self.workspace_root)))

    def test_within_root_symlinked_scope(self):
        """The scope itself may be reached through a symlink: both sides are
        resolved, so a real path under the target is inside the scope."""
        link_root = self.home / "link-workspace"
        os.symlink(self.workspace_root, link_root)
        self.assertTrue(worker._within_root(str(self.sibling_repo), str(link_root)))
        self.assertFalse(worker._within_root(str(self.sky1), str(link_root)))
    def test_filter_unusable_entry_path_is_never_dropped(self):
        """A missing/blank/non-string path must NEVER be dropped: realpath
        of an empty path resolves to the CWD, which during a job sits
        INSIDE the job workspace -- the pre-fix code silently discarded
        such entries as 'in scope'. They stay violations (fail-safe), and
        a valid outside entry keeps its place alongside them."""
        unusable = [{}, {"path": None}, {"path": ""}, {"path": "   "}, {"path": 123}, {"path": ["repo"]}]
        moved = [
            {**entry, "before": ("sha-a", "main"), "after": ("sha-b", "feature")} for entry in unusable
        ] + [self._moved(self.sky1)]
        old_cwd = os.getcwd()
        try:
            # The worker runs the driver with cwd=workdir: reproduce that
            # here so an empty path really does resolve inside both scopes.
            os.chdir(self.job_workspace)
            violations, dropped = worker.filter_protected_moves(moved, **self._both_scopes())
        finally:
            os.chdir(old_cwd)
        self.assertEqual(dropped, [], "an unusable path is never 'inside the workspace'")
        self.assertEqual(violations, moved, "every unusable-path entry stays a violation, order preserved")

    def test_filter_entry_tilde_path_expands_before_realpath(self):
        """Entry paths expand '~' against HOME before realpath, exactly like
        the scope arguments: an OUTSIDE tilde path must not be mistaken for
        a CWD-relative in-scope path, and an IN-SCOPE tilde path must still
        be recognized when the CWD lies outside the scopes."""
        outside = {"path": "~/Sky1", "before": ("sha-a", "main"), "after": ("sha-b", "feature")}
        inside = {
            "path": f"~/hive-workspaces/{self.job_id}/repo",
            "before": ("sha-a", "main"),
            "after": ("sha-b", "feature"),
        }
        old_cwd = os.getcwd()
        try:
            with patch.dict(os.environ, {"HOME": str(self.home)}):
                # CWD inside the job workspace: '~/Sky1' is OUTSIDE both
                # scopes once expanded -- it must stay a violation.
                os.chdir(self.job_workspace)
                violations, dropped = worker.filter_protected_moves([outside], **self._both_scopes())
                self.assertEqual(violations, [outside])
                self.assertEqual(dropped, [])
                # CWD outside the scopes: the in-scope tilde path must be
                # expanded, not resolved under a literal '~' dir at the CWD.
                os.chdir(self.home)
                violations, dropped = worker.filter_protected_moves([inside], **self._both_scopes())
                self.assertEqual(violations, [])
                self.assertEqual(dropped, [inside])
        finally:
            os.chdir(old_cwd)

    def test_filter_partial_scope_keeps_unusable_paths(self):
        """A partial, missing or blank scope must keep EVERY entry -- even
        unusable-path ones -- without raising: the per-entry scope checks
        guard against a None root (startswith(None) would be a TypeError),
        so the documented 'partial scope drops nothing' fail-safe holds at
        the entry level, not only via the early return."""
        unusable = [{}, {"path": None}, {"path": ""}, {"path": 123}]
        moved = [
            {**entry, "before": ("sha-a", "main"), "after": ("sha-b", "feature")} for entry in unusable
        ] + [self._moved(self.sky1), self._moved(self.sibling_repo)]
        for scopes in (
            {},
            {"workspace_root": None, "job_workspace": None},
            {"workspace_root": "", "job_workspace": ""},
            {"workspace_root": str(self.workspace_root)},
            {"job_workspace": str(self.job_workspace)},
            {"workspace_root": str(self.workspace_root), "job_workspace": None},
            {"workspace_root": None, "job_workspace": str(self.job_workspace)},
        ):
            with self.subTest(scopes=sorted(scopes)):
                violations, dropped = worker.filter_protected_moves(moved, **scopes)
                self.assertEqual(violations, moved, "partial scope keeps every entry, order preserved")
                self.assertEqual(dropped, [], "partial scope never drops, unusable paths included")

    # --- _protected_repos / snapshot_protected_repos: scan scoping -------

    def test_scan_excludes_in_scope_and_keeps_outside(self):
        """With both scopes and a CONTROLLED projects_root (the fake home),
        the snapshot lists only the outside Sky1 checkout: the job's own
        clone, the shared checkout and the sibling job dir are excluded.
        Nothing outside the fake home (in particular the real ~/Projects)
        is ever scanned."""
        snapshot = self._snapshot(self.home, **self._both_scopes())
        self.assertEqual(set(snapshot), {str(self.sky1)})
        self.assertEqual(snapshot[str(self.sky1)][1], "main")
        self.assertNotIn(str(self.job_workspace), snapshot)
        self.assertNotIn(str(self.in_root_repo), snapshot)
        self.assertNotIn(str(self.sibling_repo), snapshot)

    def test_scan_without_scopes_is_legacy(self):
        """No scopes: every repo the bounded depth-2 scan reaches under the
        fake home is inspected (the sibling repo sits at depth 3, beyond the
        glob, so it is not reached from the home)."""
        snapshot = self._snapshot(self.home)
        self.assertEqual(
            set(snapshot),
            {str(self.sky1), str(self.in_root_repo), str(self.job_workspace)},
        )

    def test_scan_single_scope_falls_back_to_legacy(self):
        """When EITHER scope is missing the scan does not exclude anything:
        a partial scope must never silently narrow the protection scan."""
        expected = {str(self.sky1), str(self.in_root_repo), str(self.job_workspace)}
        for scopes in (
            {"workspace_root": str(self.workspace_root)},
            {"job_workspace": str(self.job_workspace)},
        ):
            with self.subTest(scopes=sorted(scopes)):
                snapshot = self._snapshot(self.home, **scopes)
                self.assertEqual(set(snapshot), expected)

    def test_scan_with_projects_root_at_workspace_root(self):
        """Scoping also holds when projects_root IS the workspace root: the
        sibling job repo (depth 2 there) is excluded with both scopes, and
        inspected in the legacy unscoped scan."""
        scoped = self._snapshot(self.workspace_root, **self._both_scopes())
        self.assertEqual(scoped, {}, "every reachable repo is inside a scope")
        legacy = self._snapshot(self.workspace_root)
        self.assertEqual(
            set(legacy),
            {str(self.job_workspace), str(self.sibling_repo), str(self.in_root_repo)},
        )

    def test_protected_repos_direct_scoping(self):
        """_protected_repos itself applies the same contract (the snapshot
        and compare wrappers must not be the only scoped path)."""
        both = worker._protected_repos(str(self.home), **self._both_scopes())
        self.assertEqual(both, [str(self.sky1)])
        legacy = worker._protected_repos(str(self.home))
        self.assertEqual(set(legacy), {str(self.sky1), str(self.in_root_repo), str(self.job_workspace)})
        ws_only = worker._protected_repos(str(self.home), workspace_root=str(self.workspace_root))
        self.assertEqual(set(ws_only), set(legacy))
        job_only = worker._protected_repos(str(self.home), job_workspace=str(self.job_workspace))
        self.assertEqual(set(job_only), set(legacy))

    # --- compare_protected_repos: post-run scoping -----------------------

    def test_compare_scoped_reports_only_outside_move(self):
        """With both scopes, a move of the outside Sky1 checkout is reported
        while moves inside the workspace root / job workspace are not --
        even though all three repos really moved."""
        before = self._snapshot(self.home, **self._both_scopes())
        self.assertEqual(set(before), {str(self.sky1)})
        self._move(self.sky1)
        self._move(self.in_root_repo)
        self._move(self.job_workspace)
        entries = worker.compare_protected_repos(
            before, env=GIT_ENV, projects_root=str(self.home), **self._both_scopes()
        )
        self.assertEqual([e["path"] for e in entries], [str(self.sky1)])
        self.assertEqual(entries[0]["before"], before[str(self.sky1)])
        self.assertEqual(entries[0]["after"][1], "moved")
        self.assertNotEqual(entries[0]["before"][0], entries[0]["after"][0])

    def test_compare_legacy_and_partial_scope_report_in_scope_moves(self):
        """Without both scopes the comparison is unscoped: in-scope moves
        are reported too (legacy behaviour, incl. the single-scope
        fallback)."""
        before = self._snapshot(self.home)
        self._move(self.sky1)
        self._move(self.in_root_repo)
        self._move(self.job_workspace)
        expected = {str(self.sky1), str(self.in_root_repo), str(self.job_workspace)}
        for scopes in (
            {},
            {"workspace_root": str(self.workspace_root)},
            {"job_workspace": str(self.job_workspace)},
        ):
            with self.subTest(scopes=sorted(scopes)):
                entries = worker.compare_protected_repos(
                    before, env=GIT_ENV, projects_root=str(self.home), **scopes
                )
                self.assertEqual({e["path"] for e in entries}, expected)

    # --- tilde expansion of the scope arguments --------------------------

    def test_tilde_scope_paths_expand_like_projects_root(self):
        """'~/...' scope arguments expand against HOME before realpath, so
        they match the same paths projects_root='~' expands to (a literal
        '~' directory relative to the CWD must never be used instead)."""
        tilde_ws = "~/hive-workspaces"
        tilde_job = f"~/hive-workspaces/{self.job_id}"
        with patch.dict(os.environ, {"HOME": str(self.home)}):
            repos = worker._protected_repos("~", workspace_root=tilde_ws, job_workspace=tilde_job)
            self.assertEqual(repos, [str(self.sky1)])
            snapshot = worker.snapshot_protected_repos(
                env=GIT_ENV, projects_root="~", workspace_root=tilde_ws, job_workspace=tilde_job
            )
            self.assertEqual(set(snapshot), {str(self.sky1)})
            moved = [self._moved(self.sibling_repo), self._moved(self.sky1)]
            violations, dropped = worker.filter_protected_moves(
                moved, workspace_root=tilde_ws, job_workspace=tilde_job
            )
            self.assertEqual(violations, [moved[1]])
            self.assertEqual(dropped, [moved[0]])

    # --- classify_protection_moves: attribution of outside moves ---------

    def test_classify_external_owner_becomes_warning(self):
        """An outside move with a named external live owner is a warning
        carrying owner_pids, not a violation (module docstring contract)."""
        entry = self._moved(self.sky1)
        with (
            patch.object(worker, "_protected_repo_owner_pids", return_value=[4242]),
            patch.object(worker, "_protected_repo_busy_pid", return_value=None),
        ):
            violations, warnings = worker.classify_protection_moves([entry])
        self.assertEqual(violations, [])
        self.assertEqual(warnings, [{**entry, "owner_pids": [4242]}])

    def test_classify_without_owner_stays_violation(self):
        """No live external owner: the outside move keeps today's violation
        behaviour (fail-safe, never silently passed)."""
        entry = self._moved(self.sky1)
        with (
            patch.object(worker, "_protected_repo_owner_pids", return_value=[]),
            patch.object(worker, "_protected_repo_busy_pid", return_value=None),
        ):
            violations, warnings = worker.classify_protection_moves([entry])
        self.assertEqual(violations, [entry])
        self.assertEqual(warnings, [])

    def test_classify_scan_error_fails_safe_as_violation(self):
        """If the owner scan itself raises, the entry is a violation -- a
        busy marker must never rescue a failed scan into a warning."""
        entry = self._moved(self.sky1)
        with (
            patch.object(worker, "_protected_repo_owner_pids", side_effect=OSError("proc gone")),
            patch.object(worker, "_protected_repo_busy_pid", return_value=999),
        ):
            violations, warnings = worker.classify_protection_moves([entry])
        self.assertEqual(violations, [entry])
        self.assertEqual(warnings, [])

    def test_classify_busy_marker_owner_added_once(self):
        """A live busy-marker pid is added to the owners when new, and never
        duplicated when the /proc scan already named it."""
        entry = self._moved(self.sky1)
        with (
            patch.object(worker, "_protected_repo_owner_pids", return_value=[]),
            patch.object(worker, "_protected_repo_busy_pid", return_value=777),
        ):
            violations, warnings = worker.classify_protection_moves([entry])
        self.assertEqual(violations, [])
        self.assertEqual(warnings, [{**entry, "owner_pids": [777]}])
        with (
            patch.object(worker, "_protected_repo_owner_pids", return_value=[4242]),
            patch.object(worker, "_protected_repo_busy_pid", return_value=4242),
        ):
            violations, warnings = worker.classify_protection_moves([entry])
        self.assertEqual(violations, [])
        self.assertEqual(warnings, [{**entry, "owner_pids": [4242]}])

    def test_scoped_pipeline_attributes_outside_move_to_live_owner(self):
        """End to end on the controlled home: snapshot -> move -> compare ->
        filter -> classify. The sibling move never surfaces (excluded at the
        scan); the outside Sky1 move becomes a warning when an external live
        owner is named, and stays a violation when none is."""
        before = self._snapshot(self.home, **self._both_scopes())
        self._move(self.sky1)
        self._move(self.sibling_repo)
        moved = worker.compare_protected_repos(
            before, env=GIT_ENV, projects_root=str(self.home), **self._both_scopes()
        )
        self.assertEqual([e["path"] for e in moved], [str(self.sky1)])
        violations, dropped = worker.filter_protected_moves(moved, **self._both_scopes())
        self.assertEqual(dropped, [])
        self.assertEqual(len(violations), 1)
        with (
            patch.object(worker, "_protected_repo_owner_pids", return_value=[4242]),
            patch.object(worker, "_protected_repo_busy_pid", return_value=None),
        ):
            final_violations, warnings = worker.classify_protection_moves(violations)
        self.assertEqual(final_violations, [])
        self.assertEqual(len(warnings), 1)
        self.assertEqual(warnings[0]["path"], str(self.sky1))
        self.assertEqual(warnings[0]["owner_pids"], [4242])
        with (
            patch.object(worker, "_protected_repo_owner_pids", return_value=[]),
            patch.object(worker, "_protected_repo_busy_pid", return_value=None),
        ):
            final_violations, warnings = worker.classify_protection_moves(violations)
        self.assertEqual(len(final_violations), 1, "no owner: the outside move stays a violation")
        self.assertEqual(warnings, [])

    # --- escape refusal unchanged ----------------------------------------

    def test_protected_branch_refusal_outside_workspace_unchanged(self):
        """Escape refusal is intact: any workdir outside WORKSPACE_ROOT is
        refused, and the in-workspace job dir is accepted."""
        old_root = worker.WORKSPACE_ROOT
        try:
            worker.WORKSPACE_ROOT = str(self.workspace_root)
            # Escape out of the workspace: refused.
            with self.assertRaises(ValueError):
                worker.assert_workdir_in_workspace(str(self.sky1))
            # The job's own workspace is allowed.
            resolved = worker.assert_workdir_in_workspace(str(self.job_workspace))
            self.assertEqual(resolved, os.path.realpath(str(self.job_workspace)))
        finally:
            worker.WORKSPACE_ROOT = old_root


# --- _run_job_inner wiring: the scopes must reach all three calls ----------
#
# The scoping only works in production if _run_job_inner actually passes
# workspace_root=WORKSPACE_ROOT and job_workspace=workdir to the pre-run
# snapshot, the post-run compare AND the defence-in-depth filter. This test
# drives _run_job_inner with spies on those three functions (the driver
# subprocess is faked) and fails if any call loses either argument.


def test_run_job_inner_wires_scopes_into_protection_check(monkeypatch, tmp_path):
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "state"))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    monkeypatch.delenv("HIVE_PROTECT_ENFORCE", raising=False)
    for var in list(os.environ):
        if var.startswith("HIVE_WORKER_") or var in ("KEEP_WORKSPACE", "WORKSPACE_ROOT"):
            monkeypatch.delenv(var, raising=False)
    budget = types.ModuleType("hive_budget")
    budget.FAILURE_REASON = "budget_exceeded"
    provenance = types.ModuleType("provenance")
    provenance.STATIC_AGENT_MODELS = {}
    provenance.KNOWN_COST_TIERS = set()
    monkeypatch.setitem(sys.modules, "hive_budget", budget)
    monkeypatch.setitem(sys.modules, "provenance", provenance)
    for name in ("codex_delivery", "llm_roles", "push_policy", "review_evidence"):
        module = types.ModuleType("hive." + name)
        if name == "codex_delivery":
            module.fleet_git_env = lambda url, env=None, **kw: dict(env or os.environ)
        if name == "push_policy":
            module.argonas_url_for_slug = lambda slug: slug
        monkeypatch.setitem(sys.modules, "hive." + name, module)
    spec = importlib.util.spec_from_file_location("protection_wiring_worker", _HERE / "deploy" / "hive_worker.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    root = home / "hive-workspaces"
    root.mkdir()
    mod.WORKSPACE_ROOT = str(root)
    mod.WORKER_KIND = "codex"
    mod._terminal_posted.clear()

    # A real local bare remote: the clone path runs for real (hermetic).
    bare = tmp_path / "remote.git"
    seed = tmp_path / "seed"
    subprocess.run(["git", "init", "-q", "--bare", "-b", "main", str(bare)], check=True)
    subprocess.run(["git", "init", "-q", "-b", "main", str(seed)], check=True)
    for key, value in (("user.name", "T"), ("user.email", "t@example.invalid")):
        subprocess.run(["git", "-C", str(seed), "config", key, value], check=True)
    (seed / "README").write_text("base\n")
    subprocess.run(["git", "-C", str(seed), "add", "-A"], check=True)
    subprocess.run(["git", "-C", str(seed), "commit", "-q", "-m", "base"], check=True)
    subprocess.run(["git", "-C", str(seed), "remote", "add", "origin", str(bare)], check=True)
    subprocess.run(["git", "-C", str(seed), "push", "-q", "origin", "main"], check=True)

    job = {
        "id": str(uuid.uuid4()),
        "kind": "build",
        "repo": "t-repo",
        "head_branch": "main",
        "base_branch": "main",
        "description": "work",
    }
    monkeypatch.setattr(mod, "resolve_repo_url", lambda _job: str(bare))
    monkeypatch.setattr(mod, "private_remote_failure", lambda _job, _url: None)
    monkeypatch.setattr(mod, "workspace_space_error", lambda *a, **k: None)
    monkeypatch.setattr(mod, "_force_workspace_origin", lambda *a, **k: None)
    monkeypatch.setattr(mod, "patch_job", lambda *a, **k: True)
    monkeypatch.setattr(mod, "_job_clone_branches", lambda *a, **k: ["main"])
    monkeypatch.setattr(mod, "_http", lambda *a, **k: (200, {}))
    monkeypatch.setattr(mod, "_drop_alibaba_reservation", lambda _job: None)
    monkeypatch.setattr(mod, "codex_invocation", lambda *a, **k: ["fake-codex"])
    monkeypatch.setattr(mod, "_driver_deadlines", lambda *a, **k: (60, 90, 120))
    monkeypatch.setattr(mod, "_check_claim", lambda: None)
    monkeypatch.setattr(mod, "reap_workspace_processes", lambda _workdir: 0)
    monkeypatch.setattr(mod, "_communicate_job", lambda proc, **kw: ("", None))
    fake_proc = types.SimpleNamespace(pid=0, returncode=0, stdout=None)
    real_popen = subprocess.Popen

    def popen(cmd, *args, **kwargs):
        # Only the driver launch is faked; the real git clone/probe steps
        # keep using the real Popen.
        if isinstance(cmd, (list, tuple)) and cmd and cmd[0] == "fake-codex":
            return fake_proc
        return real_popen(cmd, *args, **kwargs)

    monkeypatch.setattr(mod.subprocess, "Popen", popen)

    calls = {}

    def spy(name, result):
        def _spy(*args, **kwargs):
            calls[name] = {"args": args, "kwargs": kwargs}
            return result

        return _spy

    snapshot_result = {}
    compare_result = []
    monkeypatch.setattr(mod, "snapshot_protected_repos", spy("snapshot", snapshot_result))
    monkeypatch.setattr(mod, "compare_protected_repos", spy("compare", compare_result))
    monkeypatch.setattr(mod, "filter_protected_moves", spy("filter", ([], [])))

    class ReachedClassify(Exception):
        pass

    def stop(violations, *args, **kwargs):
        calls["classify"] = {"args": (violations,), "kwargs": kwargs}
        raise ReachedClassify

    monkeypatch.setattr(mod, "classify_protection_moves", stop)
    with pytest.raises(ReachedClassify):
        mod._run_job_inner(job)

    workdir = os.path.realpath(os.path.join(str(root), job["id"]))
    assert set(calls) == {"snapshot", "compare", "filter", "classify"}
    for name in ("snapshot", "compare", "filter"):
        kwargs = calls[name]["kwargs"]
        assert kwargs.get("workspace_root") == mod.WORKSPACE_ROOT, f"{name} lost workspace_root=WORKSPACE_ROOT"
        assert kwargs.get("job_workspace") == workdir, f"{name} lost job_workspace=workdir"
    # The post-run chain really consumes the pre-run state: compare gets the
    # snapshot's dict, filter gets compare's list, classify gets filter's
    # violations -- a bypassed gate would break the chain.
    assert calls["compare"]["args"][0] is snapshot_result
    assert calls["filter"]["args"][0] is compare_result
    assert calls["classify"]["args"][0] == []


if __name__ == "__main__":
    unittest.main()
