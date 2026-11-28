"""A stale verify tip is re-pointed once, or re-reviewed -- never re-asked (2026-11-02).

Live evidence 2026-11-02 03:15Z: seven ``verify:build:zeroclaw`` jobs landed
``needs-review`` with ``failure_reason completion_evidence_missing`` and the
doctor logged "gates: 3 verify job(s) for <tip> finished with no valid verifier
record ... not re-requesting" (``verify_unreadable``) while the rows stayed in
the queue. The verifier had in fact answered "tip mismatch: origin/<branch> is
at X, requested Y" -- a readable VERDICT about the tip, filed as an
infrastructure error.

The two halves of the fix, in one place:

* the verifier returns a VALID record for a mismatch (``outcome``
  ``stale_tip``, ``current_tip`` X, no test run, no ``returncode``);
* the doctor, on ``stale_tip``, re-points the row's evidence at X ONLY when X
  descends from Y (or is verdict-only-descendant-safe per the doctor's own
  head-match rule), then re-requests verify for X ONCE; otherwise it re-reviews
  the new head and never marks Y green.

The three shapes the operator named: the tip moved by a reviewer fix commit,
the tip was force-pushed (non-descendant), and the tip did not move.
"""

# ruff: noqa: F811 -- `state` is an imported pytest fixture used as a parameter

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

os.environ.setdefault("HIVE_BUS_TOKEN", "test-bus-token")

import pytest

from hive.workers import doctor_remediation as dr
from hive.workers.doctor_state import DurableStateStore, MemoryBackend
from test_doctor_continuation_rounds_20261101 import (  # noqa: F401 -- table_only is an autouse fixture
    NOW,
    TIP,
    table_only,
    work_row,
)
from test_doctor_gates_provider_20261101 import (  # noqa: F401 -- state is a fixture
    BASE,
    REPO,
    Gated,
    state,
    strong,
    verify_job,
    verify_result,
)
from test_doctor_verifier_gates_20261101 import _finish

#: The stale record's shape, as the verifier now files it.
STALE = dr.STALE_TIP_OUTCOME


class Descent:
    """A real (tmp) git repo: the stale tip Y, and the branch's tip X.

    Commits are made with plumbing so each lands on a known sha: ``tip`` is Y,
    the sha the verify job asked for -- the row carries it (see ``row_at``).
    ``head_probe(a, b)`` answers with the repo when it holds BOTH commits (what
    ``mirror_checkout`` gives the doctor on the bus host) and None otherwise, so
    an unprovable descent stays unprovable instead of being guessed at."""

    def __init__(self, path: Path):
        self.path = path
        path.mkdir(parents=True)
        self.git("init", "-q", "-b", "hv/x")
        self.tip = self._commit({}, "the tip the doctor asked for", parents=[])

    def git(self, *args: str) -> str:
        env = {
            **os.environ,
            "GIT_AUTHOR_NAME": "t",
            "GIT_AUTHOR_EMAIL": "t@example.invalid",
            "GIT_COMMITTER_NAME": "t",
            "GIT_COMMITTER_EMAIL": "t@example.invalid",
        }
        return subprocess.run(
            ["git", *args], cwd=self.path, env=env, capture_output=True, text=True, check=True
        ).stdout.strip()

    def _commit(self, files: dict[str, str], msg: str, *, parents: list[str]) -> str:
        # A fresh index per commit: the tree is exactly ``files``.
        self.git("read-tree", "--empty")
        for rel, body in files.items():
            blob = subprocess.run(
                ["git", "hash-object", "-w", "--stdin"],
                cwd=self.path,
                input=body,
                capture_output=True,
                text=True,
                check=True,
            ).stdout.strip()
            self.git("update-index", "--add", "--cacheinfo", f"100644,{blob},{rel}")
        tree = self.git("write-tree")
        args = ["commit-tree", tree, "-m", msg]
        for parent in parents:
            args += ["-p", parent]
        sha = self.git(*args)
        self.git("update-ref", "refs/heads/hv/x", sha)
        return sha

    def fix_commit(self) -> str:
        """Shape 1: X descends from Y as ordinary code (a reviewer's fix commit)."""
        return self._commit({"app.py": "VALUE = 2\n"}, "reviewer fix", parents=[self.tip])

    def rewritten(self) -> str:
        """Shape 2: X does NOT descend from Y (a rewritten branch); both are held."""
        return self._commit({"app.py": "VALUE = 9\n"}, "rebuilt from scratch", parents=[])

    def holds(self, sha: str) -> bool:
        run = subprocess.run(
            ["git", "cat-file", "-e", f"{sha}^{{commit}}"], cwd=self.path, capture_output=True, text=True, check=False
        )
        return run.returncode == 0

    def probe(self):
        def head_probe(a: str, b: str) -> str | None:
            return str(self.path) if self.holds(a) and self.holds(b) else None

        return head_probe


@pytest.fixture
def descent(tmp_path):
    return Descent(tmp_path / "repo")


def stale_record(current: str, requested: str = TIP) -> dict:
    """The verifier's VALID record for "the branch is at ``current``"."""
    return {
        "outcome": STALE,
        "tests_run": False,
        "current_tip": current,
        "requested_tip": requested,
        "summary": "tip mismatch",
        "detail": f"tip mismatch: origin/hv/x is at {current}, requested {requested}",
        "import_preflight": {"clean": False, "detail": "not run: tip mismatch"},
        "base": BASE,
        "tip": requested,
        "repo": REPO,
        "runner": dr.VERIFY_RUNNER,
        "host": "hydra",
    }


def moved_row(row: dict, head: str) -> dict:
    """The row as the bus hands it over once its branch is at ``head``."""
    moved = json.loads(json.dumps(row))
    moved["head_sha"] = head
    moved["result"]["head_sha"] = head
    return moved


def stale_row(state, descent, *, current: str) -> tuple[dict, Gated]:
    """A row AT the repo's stale tip Y, whose verify job came back stale_tip.

    Y is a real commit in ``descent`` (the row's head and the verify job's
    requested tip), so the ancestry the doctor is asked to prove is real git
    ancestry -- not two strings."""
    row = moved_row(work_row(), descent.tip)
    current = current
    kw = {"probe": descent.probe()}
    g = Gated(state, strong(row), head_probe=kw["probe"])
    g.sweep([row])
    assert len(g.verifies) == 1
    _finish(g, 1, result=stale_record(current))
    return row, g


# ── the record itself ───────────────────────────────────────────────────────


def test_a_stale_tip_record_is_valid_evidence_about_the_tip_and_nothing_more():
    """Outcome + current_tip are what the doctor acts on; no returncode means
    it is NOT an unreadable job, so the unreadable retry path never sees it."""
    job = {**verify_job(stale_record(TIP)), "result": stale_record("a" * 40)}
    assert dr.verify_tip_stale(job) is True
    assert dr.stale_tip_current(job["result"]) == "a" * 40
    # ... and it is never GATE evidence, for the requested tip or for X.
    assert dr.read_verify_result(job, repo=REPO, base=BASE, tip=TIP) is None
    assert dr.read_verify_result(job, repo=REPO, base=BASE, tip="a" * 40) is None


# ── shape 1: the tip moved by a reviewer's fix commit ───────────────────────


def test_a_reviewer_fix_commit_retargets_the_row_and_verifies_the_new_tip_once(state, descent):
    """X descends from Y: re-point at X, ask for X -- ONCE -- never for Y again."""
    x = descent.fix_commit()
    row, g = stale_row(state, descent, current=x)

    summary = g.sweep([row])
    assert summary.get(dr.VERIFY_RETARGETED) == 1, summary
    assert len(g.verifies) == 2, "the stale tip is never re-asked; X is asked once"
    spec = json.loads(g.verifies[1]["description"].split("\n", 1)[0][len("VERIFY_SPEC ") :])
    assert spec["tip"] == x

    marker = state.value(dr.verify_marker_key(row["id"], descent.tip), None)
    assert marker["stale"] is True and marker["current_tip"] == x and marker["retargeted"] == x
    # Re-pointed, not made green: a stale tip never turns green on Y.
    assert dr.gate_record(state, repo=REPO, base=BASE, tip=descent.tip) is None
    assert g.mergeable == [] and dr.green_marker(state, row["id"]) is None
    assert g.escalated == []


def test_the_retargeted_row_is_verified_for_the_new_head_and_never_for_the_old(state, descent):
    """The NORMAL head logic carries on: the row's new head finds a gate record
    for X, goes green on X, and Y is still not green."""
    x = descent.fix_commit()
    row, g = stale_row(state, descent, current=x)
    g.sweep([row])
    moved = moved_row(row, x)
    g.children_of = strong(moved)
    _finish(g, 2, result=verify_result(x))
    summary = g.sweep([moved])
    assert summary.get(dr.GREEN) == 1, summary
    assert [jid for jid, _green in g.mergeable] == [moved["id"]]
    assert g.mergeable[0][1]["head"] == x
    assert dr.gate_record(state, repo=REPO, base=BASE, tip=descent.tip) is None


def test_a_retarget_never_spends_a_second_verify_request(state, descent):
    """The bounded "re-request verify for X ONCE" holds across sweeps."""
    x = descent.fix_commit()
    row, g = stale_row(state, descent, current=x)
    g.sweep([row])
    for _ in range(3):
        g.sweep([row])
    assert len(g.verifies) == 2


def test_a_retarget_whose_gates_are_already_recorded_asks_for_nothing(state, descent):
    """X's gates were proven by an earlier verify: only the evidence moves."""
    x = descent.fix_commit()
    rec = dr.read_verify_result(verify_job(verify_result(x)), repo=REPO, base=BASE, tip=x)
    dr.save_gate_record(state, rec, now=NOW)
    row, g = stale_row(state, descent, current=x)
    summary = g.sweep([row])
    assert summary.get(dr.VERIFY_RETARGETED) == 1, summary
    assert len(g.verifies) == 1
    assert state.value(dr.verify_marker_key(row["id"], descent.tip), None)["retargeted"] == x


# ── shape 2: the tip was force-pushed (non-descendant) ──────────────────────


def test_a_force_push_is_never_retargeted_and_the_new_head_is_re_reviewed(state, descent):
    """X does not descend from Y: what was proven about Y says nothing about X."""
    x = descent.rewritten()
    assert not doctor_head_match_is_ancestor(descent.path, descent.tip, x)
    row, g = stale_row(state, descent, current=x)
    summary = g.sweep([row])
    assert summary.get(dr.VERIFY_FORCED) == 1, summary
    assert len(g.verifies) == 1, "a rewritten branch is not re-asked for either tip"
    assert len(g.escalated) == 1 and "needs a review of" in g.escalated[0][1]
    marker = state.value(dr.verify_marker_key(row["id"], descent.tip), None)
    assert marker["stale"] is True and marker["forced"] is True
    assert "retargeted" not in marker, "a force push must never re-point the evidence"
    assert dr.gate_record(state, repo=REPO, base=BASE, tip=descent.tip) is None
    assert g.mergeable == [] and dr.green_marker(state, row["id"]) is None
    # Escalated ONCE: the row is not re-escalated on every sweep.
    for _ in range(3):
        assert g.sweep([row]).get(dr.VERIFY_FORCED) == 1
    assert len(g.escalated) == 1 and len(g.verifies) == 1


def doctor_head_match_is_ancestor(repo, a: str, b: str) -> bool:
    from hive.workers import doctor_head_match

    return doctor_head_match.is_ancestor_or_same(str(repo), a, b)


def test_the_fixture_branches_are_the_shapes_they_claim(descent):
    """Guard on the harness itself: git must agree with what each shape means."""
    fixed = descent.fix_commit()
    assert doctor_head_match_is_ancestor(descent.path, descent.tip, fixed)
    forced = descent.rewritten()
    assert not doctor_head_match_is_ancestor(descent.path, descent.tip, forced)
    # ... and the probe can still SEE both, so "not a descendant" is a proven
    # answer and not merely an unprovable graph.
    assert descent.holds(descent.tip) and descent.holds(forced)


# ── shape 3: the tip did not move ───────────────────────────────────────────


def test_a_stale_record_naming_the_requested_tip_is_not_a_repoint(state):
    """A contradictory record ("stale" but at the tip we asked for) is not stale."""
    job = {**verify_job(stale_record(TIP, requested=TIP)), "result": stale_record(TIP, requested=TIP)}
    assert dr.stale_tip_current(job["result"]) == ""
    assert dr.verify_tip_stale(job) is False
    row = work_row()
    g = Gated(state, strong(row))
    g.sweep([row])
    _finish(g, 1, result=stale_record(TIP, requested=TIP))
    summary = g.sweep([row])
    # Unreadable, so it keeps its ordinary bounded retries -- never a re-point.
    assert summary.get(dr.VERIFY_REQUESTED) == 1, summary
    assert state.value(dr.verify_marker_key(row["id"], TIP), None).get("stale") is None
    assert len(g.verifies) == 2


def test_an_unprovable_descent_is_not_a_rewrite(state):
    """No workspace holds both commits: nothing is re-pointed AND nothing is
    escalated as if the branch had been rewritten."""
    row = work_row()
    g = Gated(state, strong(row), head_probe=lambda _a, _b: None)
    g.sweep([row])
    _finish(g, 1, result=stale_record("b" * 40))
    summary = g.sweep([row])
    assert summary.get(dr.VERIFY_STALE) == 1, summary
    assert summary.get(dr.VERIFY_FORCED) is None
    assert g.verifies and len(g.verifies) == 1 and g.escalated == []
    assert state.value(dr.verify_marker_key(row["id"], TIP), None).get("retargeted") is None


# ── the production wiring ───────────────────────────────────────────────────


def test_the_doctor_wires_a_per_row_head_probe(monkeypatch):
    """The descent is proven in the ROW's repo, not in a global cache."""
    from hive.workers import doctor

    seen: list[str] = []
    monkeypatch.setattr(dr, "continuation_sweep", lambda rows, **kw: {"probe": kw.get("head_probe_for_row")})
    monkeypatch.setattr(doctor, "STATE", DurableStateStore(MemoryBackend(), refresh_secs=0.0))
    summary = doctor.run_continuation_sweep([], roster=[{"id": "x"}], now=NOW)
    resolve = summary["probe"]
    assert callable(resolve)
    monkeypatch.setattr(doctor, "_verify_head_probe_for", lambda row: seen.append(str(row.get("repo"))) or "probe")
    assert resolve({"repo": REPO}) == "probe" and seen == [REPO]


# ── the verifier's own half, on a real repo ─────────────────────────────────
# ``test_hive_verifier_20261101`` proves the record's SHAPE; this proves the
# doctor acts on that record for the shape the operator named: the branch moved
# past the requested tip and the verifier answered with the tip it is at.

from test_hive_verifier_20261101 import HEAD, FakeRepo  # noqa: E402 -- see above


@pytest.fixture
def verifier(tmp_path, monkeypatch):
    """``verify(spec, repo, job_id)`` running the real verifier on a fake host."""
    import sys

    from hive.workers import hive_verifier as hv

    monkeypatch.setattr(hv, "suite_python", lambda *_a, **_k: sys.executable)
    root = tmp_path / "hive-verify"

    def _verify(spec, fake, job_id="01a1d000-0000-7000-8000-0000000000ff"):
        out = hv.verify(
            spec,
            job_id=job_id,
            git_base=str(fake.git_base),
            root=root,
            cache=tmp_path / "cache",
            host="hydra",
            timeout=120,
        )
        assert not (root / job_id).exists()
        return out

    return _verify


def test_a_moved_branch_is_a_stale_record_the_doctor_accepts(state, tmp_path, verifier):
    """Shape 1, end to end on git: the branch gained a commit after the request."""
    repo = FakeRepo(tmp_path)
    requested = repo.tip
    repo.commit({"app.py": "VALUE = 2\n"}, "reviewer fix", branch=HEAD)
    out = verifier(repo.spec(tip=requested), repo)

    assert out["outcome"] == dr.STALE_TIP_OUTCOME
    assert out["current_tip"] == repo.tip and out["requested_tip"] == requested
    assert "returncode" not in out and out["tests_run"] is False
    # The doctor files it as a stale tip, never as an unreadable job.
    row = moved_row(work_row(), requested)
    g = Gated(state, strong(row))
    g.sweep([row])
    _finish(g, 1, result=out)
    summary = g.sweep([row])
    assert summary.get(dr.VERIFY_STALE) == 1, summary
    assert summary.get(dr.VERIFY_FORCED) is None
    assert state.value(dr.verify_marker_key(row["id"], requested), None)["current_tip"] == repo.tip


def test_a_non_forced_stale_marker_never_records_itself_as_forced(state, descent, monkeypatch):
    """The durable marker must record WHY it is stale, not a constant.

    ``_stale_verify`` marked the tip with a hardcoded ``forced=True``. The
    marker is durable evidence read by later sweeps, so writing ``forced`` for
    a tip that was merely unprovable would claim a rewrite that never happened.
    ``_retarget_target`` is stubbed to the (\"no target, not forced\") answer a
    PROBE FAILURE gives; the recorded flag must follow it."""
    row = moved_row(work_row(), descent.tip)
    g = Gated(state, strong(row), head_probe=descent.probe())
    g.sweep([row])

    monkeypatch.setattr(
        dr,
        "_retarget_target",
        lambda *a, **k: ("", "tip mismatch: the descent cannot be proven yet", False),
    )
    called: list[bool] = []
    real_mark = dr._mark_tip_stale

    def spy(*a, **kw):
        called.append(kw.get("forced", False))
        return real_mark(*a, **kw)

    monkeypatch.setattr(dr, "_mark_tip_stale", spy)
    out = dr._stale_verify(
        row,
        descent.tip,
        {"tip": descent.tip},
        state=state,
        now=NOW,
        dry_run=False,
        escalate=g.escalate,
        request_verify=g.request_verify,
        allow=True,
        head_probe=descent.probe(),
        head_is_verdict_only=None,
    )
    summary = out[0] if isinstance(out, tuple) else out
    assert summary.status == dr.VERIFY_STALE, summary
    # The unprovable path returns before marking at all -- and if it ever marks,
    # it must NOT claim a rewrite.
    assert called == [] or called[0] is False, f"a non-forced stale was recorded as forced: {called}"


def test_a_genuine_rewrite_is_still_recorded_as_forced(state, descent):
    """The counterpart: a real rewrite must still mark the tip forced."""
    row = moved_row(work_row(), descent.tip)
    g = Gated(state, strong(row), head_probe=descent.probe())
    g.sweep([row])
    _finish(g, 1, result=stale_record(descent.rewritten()))
    summary = g.sweep([row])
    assert summary.get(dr.VERIFY_FORCED) == 1, summary
    marker = state.value(dr.verify_marker_key(row["id"], descent.tip), None) or {}
    assert marker.get("forced") is True, f"a rewrite was not recorded as forced: {marker}"
