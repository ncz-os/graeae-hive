"""The merge train must never queue a ``[refresh]`` for a branch whose delivered
head is already an ancestor of the target tip (2026-11-06).

Live evidence: ``hv/ty-review-verdict-20261105-p3`` was fast-forwarded into
``deploy/integrate-20261017`` (target tip ``88966115``), yet jobs
``01a1b223-7402`` and ``01a1b23f-5788`` were each submitted as refreshes of the
same branch and failed with ``loop_unresolved``.

The bug: ``merge()`` only knows the row's own recorded ``head_sha``. When that
head is an older delivered head on a branch that a *sibling* done job (or a
refresh) has since advanced and landed, the row's own head is not an ancestor
of the branch's current tip, so ``is_ancestor(target_tip, head)`` is False and
``_submit_refresh`` fires a refresh for work that is already merged.

The fix reads the branch tip the remote holds now (the head any sibling done
job pushed) and refuses with ``already_merged`` -- submitting nothing -- when
that tip, or the row's own head, is already contained in the target tip.
"""

from __future__ import annotations

import asyncio

from hive.cp import live_mergetrain


TARGET_TIP = "f" * 40  # the deploy/integrate-20261017 tip (88966115 in production)
JOB_HEAD = "a" * 40  # the row's own (older) delivered head
SIBLING_HEAD = "b" * 40  # the branch tip a sibling done job / refresh pushed


class _AncestryPort:
    """A port whose ancestry map is explicit: ``descendant -> {ancestors}``."""

    def __init__(self, *, tips: dict[str, str], contained: dict[str, set[str]], unreadable=()):
        self.calls: list[tuple] = []
        self._tips = tips
        self._contained = contained
        self._unreadable = set(unreadable)

    def current(self, repo, target):
        self.calls.append(("current", repo, target))
        if target in self._unreadable:
            raise live_mergetrain.PortUnavailable("ssh: connect to host: Connection refused")
        if target in self._tips:
            return self._tips[target]
        raise live_mergetrain.MergeConflict(f"no ref {target}")

    def is_ancestor(self, repo, ancestor, descendant):
        self.calls.append(("is_ancestor", repo, ancestor, descendant))
        return ancestor in self._contained.get(descendant, set())

    def suite_green(self, repo, tip):
        self.calls.append(("suite_green", repo, tip))
        return True

    def secrets_clean(self, repo, base, head):
        return True

    def fast_forward(self, repo, target, head, expected_old):  # pragma: no cover - never reached
        self.calls.append(("fast_forward", repo, target, head, expected_old))
        return head


class _Client:
    actor_urn = "urn:agent:test"

    def __init__(self):
        self.specs: list = []

    def submit_job(self, spec):
        self.specs.append(spec)
        return {"id": "refresh-1"}


def _entry(**overrides):
    entry = {
        "job_id": "01a1b223-7402",
        "rule": "base_is_target:merge",
        "action": "merge",
        "tier": "automatic",
        "inputs": {
            "repo": "graeae-hive",
            "base_branch": "deploy/integrate-20261017",
            "lane": "hive",
            "apply": True,
            "approved_by": "operator",
            "review_approved": True,
        },
        "outcome": {"target": "deploy/integrate-20261017"},
    }
    entry["inputs"].update(overrides.pop("inputs", {}))
    entry.update(overrides)
    return entry


def _row(**facts):
    return {"job_id": "01a1b223-7402", "head_sha": JOB_HEAD, "head_branch": "hv/ty-review-verdict-20261105-p3", **facts}


def _run(port, client, entry, row):
    live_mergetrain.set_port(port)
    try:
        return asyncio.run(live_mergetrain.merge(client, entry, row))
    finally:
        live_mergetrain.set_port(None)


def test_the_branch_tip_already_merged_is_settled_and_nothing_is_submitted():
    """A sibling done job advanced the branch and it landed: no refresh, the row is settled as merged."""
    port = _AncestryPort(
        tips={"deploy/integrate-20261017": TARGET_TIP, "hv/ty-review-verdict-20261105-p3": SIBLING_HEAD},
        # the target tip is NOT contained in the row's own (older) head -> merge() reaches the refresh path;
        # but the branch tip a sibling pushed IS already contained in the target tip -> already merged.
        contained={JOB_HEAD: set(), TARGET_TIP: {SIBLING_HEAD}},
    )
    client = _Client()
    out = _run(port, client, _entry(), _row())
    # 2026-11-11: settled, not refused -- a refusal left the row merge_ready and re-decided every tick
    assert out["merged_settled"] is True and out["already_merged"] is True and out["expected_old"] == TARGET_TIP
    assert "sha" not in out and "refresh_submitted" not in out
    assert client.specs == [], "a merged branch must never queue a refresh"
    assert ("current", "graeae-hive", "hv/ty-review-verdict-20261105-p3") in port.calls
    assert "fast_forward" not in [c[0] for c in port.calls]


def test_the_branch_tip_equal_to_the_target_tip_is_settled():
    """The production shape: the branch ref and the target tip are the SAME sha (88966115).

    ``git merge-base --is-ancestor X X`` is true (a commit is its own ancestor), so a branch
    pointing exactly at the target tip is merged and must never queue a refresh.
    """
    port = _AncestryPort(
        tips={"deploy/integrate-20261017": TARGET_TIP, "hv/ty-review-verdict-20261105-p3": TARGET_TIP},
        contained={JOB_HEAD: set(), TARGET_TIP: {TARGET_TIP}},
    )
    client = _Client()
    out = _run(port, client, _entry(), _row())
    assert out["merged_settled"] is True
    assert client.specs == []


def test_the_jobs_own_head_already_merged_is_settled():
    """Even without a readable branch ref, the row's own head proves the merge."""
    port = _AncestryPort(
        tips={"deploy/integrate-20261017": TARGET_TIP},
        contained={TARGET_TIP: {JOB_HEAD}},
    )
    client = _Client()
    out = _run(port, client, _entry(), _row())
    assert out["merged_settled"] is True and out["head"] == JOB_HEAD
    assert client.specs == []


def test_an_unmerged_branch_still_queues_its_refresh():
    """Neither the branch tip nor the row's head is in the target: a refresh is due."""
    port = _AncestryPort(
        tips={"deploy/integrate-20261017": TARGET_TIP, "hv/ty-review-verdict-20261105-p3": SIBLING_HEAD},
        contained={JOB_HEAD: set(), TARGET_TIP: set()},
    )
    client = _Client()
    out = _run(port, client, _entry(), _row())
    assert out["refresh_submitted"] is True and out["ok"] is True
    (spec,) = client.specs
    assert spec["head_branch"] == "hv/ty-review-verdict-20261105-p3"
    assert live_mergetrain.REFRESH_MARKER in spec["description"]


def test_a_missing_branch_ref_does_not_block_a_legitimate_refresh():
    """A deleted/unreadable branch ref is not proof of a merge: the refresh still fires."""
    port = _AncestryPort(
        tips={"deploy/integrate-20261017": TARGET_TIP},  # the branch ref is absent -> MergeConflict
        contained={JOB_HEAD: set()},
    )
    client = _Client()
    out = _run(port, client, _entry(), _row())
    assert out["refresh_submitted"] is True
    assert len(client.specs) == 1


def test_a_transport_error_reading_the_branch_does_not_block_a_refresh():
    """A PortUnavailable while reading the branch ref is unknown, never "merged": the refresh fires."""
    port = _AncestryPort(
        tips={"deploy/integrate-20261017": TARGET_TIP},
        contained={JOB_HEAD: set()},
        unreadable={"hv/ty-review-verdict-20261105-p3"},
    )
    client = _Client()
    out = _run(port, client, _entry(), _row())
    assert out["refresh_submitted"] is True
    assert len(client.specs) == 1


def test_submit_refresh_resolves_its_module_scope_names_without_imports():
    """``_submit_refresh``'s names are defined in its own module, not imported.

    A review of this change reported ``get_port`` (and ``MergeConflict`` /
    ``PortUnavailable``) as missing imports that would raise ``NameError`` at
    runtime. They are not imported because they do not need to be: all three
    are defined at module scope in ``hive.cp.live_mergetrain`` -- the module
    ``_submit_refresh`` lives in -- so an ``import`` of them would be a
    self-import. This pins that, so the report is answerable mechanically
    rather than by reading the file.

    ``symtable`` is the compiler's own scope analysis: a name the function
    reads as a global that is neither imported nor assigned at module scope is
    genuinely unbound, and this fails for it.
    """
    import builtins
    import symtable
    from pathlib import Path

    source_path = Path(live_mergetrain.__file__)
    table = symtable.symtable(source_path.read_text(), str(source_path), "exec")
    module_bound = {s.get_name() for s in table.get_symbols() if s.is_assigned() or s.is_imported()}
    function = next(scope for scope in table.get_children() if scope.get_name() == "_submit_refresh")
    free_globals = {s.get_name() for s in function.get_symbols() if s.is_global()}
    # builtins (str, dict, isinstance, ...) are provided by the module scope's
    # __builtins__, so they are bound; only a non-builtin is a real gap.
    unresolved = sorted(free_globals - module_bound - set(dir(builtins)))

    assert not unresolved, f"_submit_refresh reads names bound nowhere in its module: {unresolved}"
    for name in ("get_port", "MergeConflict", "PortUnavailable"):
        assert name in module_bound, f"{name} must be module scope in live_mergetrain"

    # ... and the objects really are there, reachable the way the function uses them
    assert callable(live_mergetrain.get_port)
    assert issubclass(live_mergetrain.MergeConflict, BaseException)
    assert issubclass(live_mergetrain.PortUnavailable, BaseException)
