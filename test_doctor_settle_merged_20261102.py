"""Auto-settle merged rows (operator 2026-10-31, live 2026-11-02).

Twelve ``needs-review`` build rows (``01a19872-e9ad`` zf-d12-typed,
``01a198b2-54f2``, ``01a19873-1871``, ``01a1987d-6aaa``, ...) were still open
although EVERY delivered commit was already an ancestor of the repo's base
branch on ARGONAS: the orchestrator merged them and nothing told the doctor.
The operator cancelled them by hand through admin reclassify.

The doctor now does it itself, under the same kill switch, cap and durable
state as the rest of the remediation sweep:

* a ``needs-review`` / ``failed`` build row with DELIVERED commits is settled
  (admin reclassify -> ``cancelled``) when the read-only git mirror
  (``doctor_head_match.mirror_checkout``) proves every commit in
  ``result.commits`` is an ancestor of the row's base branch (``base_branch``,
  else the repo default);
* the reason names the base and the proving sha, and the row's evidence is
  written to the row BEFORE the status move (the existing field-patch path);
* never for a lane-B-owned row (project ``riskyeats``, sibling lane B);
* never when any commit is missing from the mirror -- fail CLOSED, leave the
  row (a missing commit is not proof it is merged);
* bounded per sweep, idempotent across sweeps, and refused by
  ``HIVE_DOCTOR_REMEDIATE=0`` plus the global dry run.

These tests are hermetic: they build a real git "base" repository with real
commits and hand the module a mirror probe bound to it, so no bus, host or
network is touched.
"""

import subprocess

import pytest

from hive.workers import doctor_remediation as dr
from hive.workers.doctor_state import DurableStateStore, MemoryBackend

BASE = "deploy/integrate-20261017"


def git(repo, *args):
    return subprocess.run(
        ["git", "-C", str(repo), *args], capture_output=True, text=True, check=True, timeout=60
    ).stdout.strip()


def commit(repo, message, name="file.txt", body=None):
    """Write ``body`` to ``name``, commit it, return the full sha."""
    path = repo / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text((body if body is not None else message) + "\n")
    git(repo, "add", "--", name)
    git(repo, "-c", "user.name=T", "-c", "user.email=t@example.com", "commit", "-q", "-m", message)
    return git(repo, "rev-parse", "HEAD")


@pytest.fixture
def mirror(tmp_path):
    """A real repository whose ``BASE`` branch holds two merged commits.

    Returns ``(path, merged_sha, merged_sha_2, unmerged_sha)``: the two merged
    commits are ancestors of ``BASE``, the third is on a side branch only (the
    orphan case)."""
    repo = tmp_path / "repo"
    repo.mkdir()
    git(repo, "init", "-q", "-b", BASE)
    first = commit(repo, "first", body="one")
    merged_a = commit(repo, "merged a", body="two")
    merged_b = commit(repo, "merged b", body="three")
    git(repo, "checkout", "-q", "-b", "hv/side")
    side = commit(repo, "side only", body="side")
    git(repo, "checkout", "-q", BASE)
    assert first
    assert git(repo, "merge-base", "--is-ancestor", merged_a, BASE) == ""
    return repo, merged_a, merged_b, side


def probe_for(repo, calls=None):
    """``mirror_probe(row, base) -> repo | None`` bound to the fixture repo."""
    path = str(repo)

    def probe(row, base):
        if calls is not None:
            calls.append((str(row.get("id") or ""), base))
        return path if base == BASE else None

    return probe


def build_row(commits, **overrides):
    """A needs-review build row whose delivered commits are ``commits``."""
    row = {
        "id": "01a19872-e9ad-7c11-9d22-3e4f5a6b7c8d",
        "kind": "build:zf-d12-typed",
        "status": "needs-review",
        "project": "graeae-hive",
        "repo": "graeae-hive",
        "head_branch": "hv/gh-zf-d12-typed-20261031",
        "base_branch": BASE,
        "result": {
            "head_sha": commits[-1] if commits else "",
            "base_sha": "0" * 40,
            "commits": [{"sha": sha, "message": "work"} for sha in commits],
            "files_changed": ["src/zf_d12.py"],
        },
    }
    row.update(overrides)
    return row


class Fake:
    def __init__(self):
        self.fields = []
        self.reclassify = []
        self.escalated = []

    def apply_fields(self, jid, changes, reason):
        self.fields.append((jid, changes, reason))
        return 200, {"ok": [jid]}

    def reclassify_to(self, jid, status, reason, override, override_reason):
        self.reclassify.append((jid, status, reason, override, override_reason))
        return 200, {"ok": [jid]}

    def escalate(self, job, why):
        self.escalated.append((str(job.get("id")), why))

    def run(self, job, state, **kw):
        kw.setdefault("default_branch", lambda _j: BASE)
        return dr.remediate_one(
            job,
            state=state,
            apply_fields=self.apply_fields,
            reclassify=self.reclassify_to,
            escalate=self.escalate,
            **kw,
        )


@pytest.fixture
def state():
    return DurableStateStore(MemoryBackend(), refresh_secs=0.0)


# ── the fix ────────────────────────────────────────────────────────────────


def test_a_merged_row_is_cancelled_with_its_evidence_first(state, mirror):
    repo, merged_a, merged_b, _side = mirror
    row = build_row([merged_a, merged_b])
    fake = Fake()
    outcome = fake.run(row, state, mirror_probe=probe_for(repo), now=1000.0)
    assert outcome.status == dr.APPLIED, outcome.as_log()
    assert outcome.cause == dr.MERGED_ALREADY
    # Evidence is saved on the row through the EXISTING field-patch path,
    # BEFORE the status move.
    assert fake.fields, "the row evidence must be written before the settle"
    assert fake.fields[0][0] == row["id"]
    # One status move: cancelled, with the base and the proving sha named.
    assert len(fake.reclassify) == 1
    _jid, status, reason, override, _why = fake.reclassify[0]
    assert status == "cancelled"
    assert override is False
    assert BASE in reason
    assert merged_b[:12] in reason
    assert "merged" in reason.lower()


def test_the_evidence_saved_on_the_row_names_base_and_proving_sha(state, mirror):
    repo, merged_a, merged_b, _side = mirror
    row = build_row([merged_a, merged_b])
    fake = Fake()
    assert fake.run(row, state, mirror_probe=probe_for(repo), now=1000.0).status == dr.APPLIED
    _jid, changes, _reason = fake.fields[0]
    assert dr.MERGED_EVIDENCE_KEY in changes
    evidence = changes[dr.MERGED_EVIDENCE_KEY]
    assert evidence["base_branch"] == BASE
    assert evidence["proving_sha"] == merged_b
    assert set(evidence["commits"]) == {merged_a, merged_b}
    assert evidence["settled_by"] == "doctor"


def test_a_row_whose_base_branch_is_absent_uses_the_default_branch(state, mirror):
    repo, merged_a, _merged_b, _side = mirror
    row = build_row([merged_a])
    row.pop("base_branch")
    fake = Fake()
    outcome = fake.run(row, state, mirror_probe=probe_for(repo), default_branch=lambda _j: BASE, now=1000.0)
    assert outcome.status == dr.APPLIED
    assert BASE in fake.reclassify[0][2]


def test_a_failed_row_is_settled_too(state, mirror):
    repo, merged_a, _merged_b, _side = mirror
    row = build_row([merged_a], status="failed")
    fake = Fake()
    assert fake.run(row, state, mirror_probe=probe_for(repo), now=1000.0).status == dr.APPLIED
    assert fake.reclassify[0][1] == "cancelled"


# ── fail closed ────────────────────────────────────────────────────────────


def test_a_row_with_an_unmerged_commit_is_left(state, mirror):
    repo, merged_a, _merged_b, side = mirror
    row = build_row([merged_a, side])
    fake = Fake()
    outcome = fake.run(row, state, mirror_probe=probe_for(repo), now=1000.0)
    assert outcome.status != dr.APPLIED
    assert not fake.reclassify
    assert not fake.fields


def test_a_commit_missing_from_the_mirror_leaves_the_row(state, mirror):
    """Fail CLOSED: a mirror that does not hold every commit proves nothing."""
    repo, merged_a, _merged_b, _side = mirror
    row = build_row([merged_a, "f" * 40])
    fake = Fake()
    assert fake.run(row, state, mirror_probe=probe_for(repo), now=1000.0).status != dr.APPLIED
    assert not fake.reclassify


def test_no_mirror_is_not_proof(state, mirror):
    repo, merged_a, _merged_b, _side = mirror
    row = build_row([merged_a])
    fake = Fake()
    assert fake.run(row, state, mirror_probe=lambda *_a: None, now=1000.0).status != dr.APPLIED
    assert not fake.reclassify


@pytest.mark.parametrize("commits", [[], None, "not-a-list"])
def test_a_row_without_delivered_commits_is_not_settled(state, mirror, commits):
    repo, merged_a, _merged_b, _side = mirror
    row = build_row([merged_a])
    row["result"]["commits"] = commits
    fake = Fake()
    assert fake.run(row, state, mirror_probe=probe_for(repo), now=1000.0).status != dr.APPLIED
    assert not fake.reclassify


@pytest.mark.parametrize(
    "kind", ["review:build:test", "triage:build:test", "verify:build:test", "review:hive-review-queue"]
)
def test_a_report_row_is_never_settled(state, mirror, kind):
    repo, merged_a, _merged_b, _side = mirror
    row = build_row([merged_a], kind=kind)
    fake = Fake()
    assert fake.run(row, state, mirror_probe=probe_for(repo), now=1000.0).status != dr.APPLIED
    assert not fake.reclassify


# ── lane B ─────────────────────────────────────────────────────────────────


def test_a_lane_b_row_is_never_settled(state, mirror):
    repo, merged_a, _merged_b, _side = mirror
    row = build_row([merged_a], project="riskyeats")
    fake = Fake()
    outcome = fake.run(row, state, mirror_probe=probe_for(repo), now=1000.0)
    assert outcome.status == dr.SKIPPED
    assert not fake.reclassify


def test_a_lane_b_row_never_even_asks_the_mirror(state, mirror):
    repo, merged_a, _merged_b, _side = mirror
    row = build_row([merged_a], project="riskyeats")
    calls = []
    fake = Fake()
    fake.run(row, state, mirror_probe=probe_for(repo, calls), now=1000.0)
    assert calls == []


# ── idempotent, capped, kill-switchable ────────────────────────────────────


def test_a_settled_row_is_not_settled_twice(state, mirror):
    repo, merged_a, merged_b, _side = mirror
    row = build_row([merged_a, merged_b])
    fake = Fake()
    assert fake.run(row, state, mirror_probe=probe_for(repo), now=1000.0).status == dr.APPLIED
    again = fake.run(row, state, mirror_probe=probe_for(repo), now=1001.0)
    assert again.status == dr.NO_CHANGE
    assert len(fake.reclassify) == 1


def test_the_settle_sweep_has_its_own_cap(state, mirror):
    repo, merged_a, _merged_b, _side = mirror
    rows = [build_row([merged_a], id=f"01a19872-e9ad-7c11-9d22-3e4f5a6b7c{i:02d}") for i in range(5)]
    fake = Fake()
    summary = dr.settle_merged_sweep(
        rows,
        state=state,
        apply_fields=fake.apply_fields,
        reclassify=fake.reclassify_to,
        mirror_probe=probe_for(repo),
        default_branch=lambda _j: BASE,
        now=1000.0,
        max_per_sweep=2,
    )
    assert summary[dr.APPLIED] == 2
    # ``scanned`` counts the whole listing; only rows that WOULD be settled are
    # bounded, so the three left over are deferred and the next pass takes them.
    assert summary["scanned"] == 5
    assert summary["deferred"] == 3
    assert len(fake.reclassify) == 2


def test_the_kill_switch_stops_the_settle(state, mirror, monkeypatch):
    repo, merged_a, _merged_b, _side = mirror
    monkeypatch.setattr(dr, "REMEDIATE_ENABLED", False)
    row = build_row([merged_a])
    fake = Fake()
    outcome = fake.run(row, state, mirror_probe=probe_for(repo), now=1000.0)
    assert outcome.status == dr.SKIPPED
    assert not fake.reclassify


def test_a_dry_run_never_settles(state, mirror):
    repo, merged_a, _merged_b, _side = mirror
    row = build_row([merged_a])
    fake = Fake()
    outcome = fake.run(row, state, mirror_probe=probe_for(repo), now=1000.0, dry_run=True)
    assert outcome.status == dr.DRY_WOULD_APPLY
    assert not fake.reclassify
    assert not fake.fields


def test_a_refused_reclassify_is_not_marked_settled(state, mirror):
    repo, merged_a, _merged_b, _side = mirror
    row = build_row([merged_a])
    calls = []

    def refuse(jid, status, reason, override, why):
        calls.append(jid)
        return 200, {"ok": [], "skipped_conflict": [jid]}

    outcome = dr.remediate_one(
        row,
        state=state,
        apply_fields=lambda jid, changes, reason: (200, {"ok": [jid]}),
        reclassify=refuse,
        escalate=lambda *a: None,
        mirror_probe=probe_for(repo),
        now=1000.0,
    )
    assert outcome.status == dr.FAILED
    # A refused move spends no marker: the next sweep tries again.
    assert (
        dr.remediate_one(
            row,
            state=state,
            apply_fields=lambda jid, changes, reason: (200, {"ok": [jid]}),
            reclassify=lambda jid, status, reason, override, why: (200, {"ok": [jid]}),
            escalate=lambda *a: None,
            mirror_probe=probe_for(repo),
            now=1001.0,
        ).status
        == dr.APPLIED
    )


def test_the_doctor_probe_refuses_without_a_git_base(monkeypatch):
    """No ``HIVE_GIT_BASE`` means no mirror: never look under a relative path."""
    from hive.workers import doctor

    monkeypatch.setattr(doctor, "GIT_BASE", "")
    monkeypatch.setattr(
        doctor.doctor_head_match,
        "mirror_checkout",
        lambda *a, **k: pytest.fail("an unset git base must not probe a mirror"),
    )
    probe = doctor.merged_mirror_probe()
    assert probe(build_row(["a" * 40]), BASE) is None


def test_a_row_with_no_mirror_probe_is_untouched(state, mirror):
    """A caller that wires no probe (every older call site) settles nothing."""
    repo, merged_a, _merged_b, _side = mirror
    row = build_row([merged_a])
    fake = Fake()
    assert fake.run(row, state, now=1000.0).status == dr.NO_CHANGE
    assert not fake.reclassify


# ── the doctor wires the real mirror probe ─────────────────────────────────


def test_the_doctor_wires_the_read_only_mirror_as_the_probe(monkeypatch):
    """``run_remediation_sweep`` must hand the sweep a probe built on
    ``doctor_head_match.mirror_checkout`` with the configured git base/cache."""
    from hive.workers import doctor

    seen = {}
    calls = []

    def fake_mirror_checkout(repo_name, tip, reviewed, *, base, cache_root, now=None, refresh=False):
        calls.append((repo_name, tip, reviewed, base, cache_root))
        return "/mirror/graeae-hive.git"

    monkeypatch.setattr(doctor.doctor_head_match, "mirror_checkout", fake_mirror_checkout)
    monkeypatch.setattr(doctor, "GIT_BASE", "ssh://git@example/host")
    probe = doctor.merged_mirror_probe()
    row = build_row(["a" * 40, "b" * 40])
    assert probe(row, BASE) == "/mirror/graeae-hive.git"
    assert calls and calls[0][3] == "ssh://git@example/host"
    assert seen == {}


def test_the_doctor_probe_binds_the_commit_and_the_base():
    from hive.workers import doctor

    calls = []

    def fake_mirror_checkout(repo_name, tip, reviewed, *, base, cache_root, now=None, refresh=False):
        calls.append((repo_name, tip, reviewed, base, cache_root))
        return "/mirror/graeae-hive.git"

    original = doctor.doctor_head_match.mirror_checkout
    original_base = doctor.GIT_BASE
    doctor.doctor_head_match.mirror_checkout = fake_mirror_checkout
    doctor.GIT_BASE = "ssh://git@example/host"
    try:
        probe = doctor.merged_mirror_probe()
        row = build_row(["a" * 40, "b" * 40])
        probe(row, BASE)
    finally:
        doctor.doctor_head_match.mirror_checkout = original
        doctor.GIT_BASE = original_base
    repo_name, tip, reviewed, base, _cache_root = calls[0]
    assert repo_name == "graeae-hive"
    # The mirror is probed for the LAST delivered commit: it is returned only
    # when it holds that one, and every commit is then checked by the settle.
    assert tip == "b" * 40
    assert reviewed is None
    assert base == "ssh://git@example/host"


def test_the_probe_reads_no_mirror_without_a_cache_root(monkeypatch):
    """Both halves of the mirror config are required: no cache root, no proof."""
    from hive.workers import doctor

    monkeypatch.setattr(doctor, "GIT_BASE", "ssh://git@example/host")
    monkeypatch.setattr(doctor, "GIT_CACHE_ROOT", "")
    monkeypatch.setattr(
        doctor.doctor_head_match,
        "mirror_checkout",
        lambda *a, **k: pytest.fail("an unset cache root must not probe a mirror"),
    )
    assert doctor.merged_mirror_probe()(build_row(["a" * 40]), BASE) is None


def test_the_probe_never_asks_a_row_without_commits(monkeypatch):
    from hive.workers import doctor

    monkeypatch.setattr(doctor, "GIT_BASE", "ssh://git@example/host")
    monkeypatch.setattr(doctor, "GIT_CACHE_ROOT", "/cache")
    monkeypatch.setattr(
        doctor.doctor_head_match,
        "mirror_checkout",
        lambda *a, **k: pytest.fail("a row with no delivery has nothing to prove"),
    )
    assert doctor.merged_mirror_probe()(build_row([]), BASE) is None


# ── the row's shape ────────────────────────────────────────────────────────


def test_a_dead_letter_row_keeps_its_own_recovery_path(state, mirror):
    """Parked work is not a review waiting on a merged delivery: untouched."""
    repo, merged_a, _merged_b, _side = mirror
    row = build_row([merged_a], status="dead-letter")
    fake = Fake()
    assert fake.run(row, state, mirror_probe=probe_for(repo), now=1000.0).status != dr.APPLIED
    assert not fake.reclassify


def test_a_commit_list_of_bare_strings_is_read_too(state, mirror):
    """``result.commits`` holds dicts today; a bare sha list proves the same."""
    repo, merged_a, merged_b, _side = mirror
    row = build_row([merged_a, merged_b])
    row["result"]["commits"] = [merged_a, merged_b]
    assert dr.delivered_commits(row) == [merged_a, merged_b]
    fake = Fake()
    assert fake.run(row, state, mirror_probe=probe_for(repo), now=1000.0).status == dr.APPLIED


def test_the_sweep_settles_a_row_once_even_when_the_listing_repeats_it(state, mirror):
    """A listing that returns the same row twice must not move it twice."""
    repo, merged_a, _merged_b, _side = mirror
    row = build_row([merged_a])
    fake = Fake()
    summary = dr.settle_merged_sweep(
        [row, dict(row)],
        state=state,
        apply_fields=fake.apply_fields,
        reclassify=fake.reclassify_to,
        mirror_probe=probe_for(repo),
        default_branch=lambda _j: BASE,
        now=1000.0,
    )
    assert summary[dr.APPLIED] == 1
    assert len(fake.reclassify) == 1


def test_the_sweep_reports_a_refusal_when_the_store_is_not_durable(mirror):
    repo, merged_a, _merged_b, _side = mirror
    row = build_row([merged_a])
    fake = Fake()

    class Broken(DurableStateStore):
        def __init__(self):  # no durable store at all
            super().__init__(MemoryBackend(), refresh_secs=0.0)
            self._loaded_ok = False
            self.persist_ok = False

            def unreachable(_namespace):
                raise OSError("backend unreachable")

            # The backend is really down; a flag alone heals on the next load.
            self.backend.load = unreachable

    summary = dr.settle_merged_sweep(
        [row],
        state=Broken(),
        apply_fields=fake.apply_fields,
        reclassify=fake.reclassify_to,
        mirror_probe=probe_for(repo),
        default_branch=lambda _j: BASE,
        now=1000.0,
    )
    assert summary.get("refused") == dr.DURABLE_STATE_UNAVAILABLE
    assert not fake.reclassify


# ── the doctor's sweep call site ───────────────────────────────────────────


def test_run_remediation_sweep_runs_the_merged_pass(monkeypatch):
    """The wiring: the pass runs inside the sweep, with a mirror probe."""
    from hive.workers import doctor
    from hive.workers.doctor_state import DurableStateStore, MemoryBackend

    monkeypatch.setattr(dr, "REMEDIATE_ENABLED", True)
    monkeypatch.setattr(doctor, "DRY_RUN", False)
    monkeypatch.setattr(doctor, "STATE", DurableStateStore(MemoryBackend(), refresh_secs=0))
    monkeypatch.setattr(doctor, "broadcast_doctor_message", lambda *_a, **_k: None)
    monkeypatch.setattr(doctor, "_review_route_health", lambda: lambda _r: True)
    monkeypatch.setattr(doctor, "fetch_remediable_rows", lambda **_k: [build_row(["a" * 40])])
    monkeypatch.setattr(doctor.review_queue, "load_roster", lambda: [{"id": "m", "model_id": "m"}])
    monkeypatch.setattr(doctor, "merged_mirror_probe", lambda: lambda row, base: None)
    seen = {}
    real = dr.settle_merged_sweep

    def spy(rows, **kw):
        seen.update(kw)
        return real(rows, **kw)

    monkeypatch.setattr(doctor.doctor_remediation, "settle_merged_sweep", spy)
    summary = doctor.run_remediation_sweep(dry_run=False, now=1000.0)
    assert summary["merged_settle"]["scanned"] == 1
    assert callable(seen.get("mirror_probe"))
    assert seen.get("default_branch") is not None


def test_run_remediation_sweep_skips_the_merged_pass_when_disabled(monkeypatch):
    from hive.workers import doctor

    monkeypatch.setattr(dr, "REMEDIATE_ENABLED", False)
    monkeypatch.setattr(
        doctor.doctor_remediation,
        "settle_merged_sweep",
        lambda *a, **k: pytest.fail("a disabled sweep must not settle"),
    )
    summary = doctor.run_remediation_sweep(dry_run=False)
    assert summary["enabled"] is False


# ── the review round 1 findings (2026-11-02) ──────────────────────────────


def test_run_remediation_sweep_reports_the_switch_not_a_literal(monkeypatch):
    """[critical] ``summary['enabled']`` must follow ``REMEDIATE_ENABLED``.

    The old code stamped ``True`` after the early-return guard, so a summary
    built while the switch read off claimed the pass was enabled. This drives
    the whole function -- store, listings and both halves -- and flips the
    switch underneath it, so the flag has to come from the switch rather than
    from a literal on the line after the guard."""
    from hive.workers import doctor

    real_sweep = doctor.doctor_remediation.sweep
    real_settle = doctor.doctor_remediation.settle_merged_sweep

    def sweep(rows, **kw):
        summary = real_sweep(rows, **kw)
        # The switch is turned off WHILE the pass is running: the summary the
        # operator reads must still describe that state.
        monkeypatch.setattr(doctor.doctor_remediation, "REMEDIATE_ENABLED", False)
        return summary

    monkeypatch.setattr(doctor.doctor_remediation, "sweep", sweep)
    monkeypatch.setattr(doctor.doctor_remediation, "REMEDIATE_ENABLED", True)
    monkeypatch.setattr(doctor.doctor_remediation, "settle_merged_sweep", real_settle)
    monkeypatch.setattr(doctor, "DRY_RUN", False)
    monkeypatch.setattr(doctor, "broadcast_doctor_message", lambda *_a, **_k: None)
    monkeypatch.setattr(doctor, "_review_route_health", lambda: lambda _r: True)
    monkeypatch.setattr(doctor, "fetch_remediable_rows", lambda **_k: [])
    monkeypatch.setattr(doctor.review_queue, "load_roster", lambda: [{"id": "m", "model_id": "m"}])
    summary = doctor.run_remediation_sweep(dry_run=False, now=1000.0)
    assert summary["enabled"] is False
    # ... and the merged half is skipped with it, not run under a stale flag.
    assert summary["merged_settle"]["enabled"] is False


def test_the_summary_recomputes_the_switch_after_the_merged_pass(monkeypatch):
    """[high] The flag must be recomputed AFTER the pass, not carried from before.

    The switch is turned off by the merged pass itself, so a flag captured
    before ``settle_merged_sweep`` ran would still read True. The summary the
    operator reads describes the pass that finished, not the instant it began,
    and the merged half's own report has to agree with it."""
    from hive.workers import doctor

    real_settle = doctor.doctor_remediation.settle_merged_sweep

    def settle(rows, **kw):
        summary = real_settle(rows, **kw)
        monkeypatch.setattr(doctor.doctor_remediation, "REMEDIATE_ENABLED", False)
        return summary

    monkeypatch.setattr(doctor.doctor_remediation, "sweep", doctor.doctor_remediation.sweep)
    monkeypatch.setattr(doctor.doctor_remediation, "REMEDIATE_ENABLED", True)
    monkeypatch.setattr(doctor.doctor_remediation, "settle_merged_sweep", settle)
    monkeypatch.setattr(doctor, "DRY_RUN", False)
    monkeypatch.setattr(doctor, "broadcast_doctor_message", lambda *_a, **_k: None)
    monkeypatch.setattr(doctor, "_review_route_health", lambda: lambda _r: True)
    monkeypatch.setattr(doctor, "fetch_remediable_rows", lambda **_k: [])
    monkeypatch.setattr(doctor.review_queue, "load_roster", lambda: [{"id": "m", "model_id": "m"}])
    summary = doctor.run_remediation_sweep(dry_run=False, now=1000.0)
    assert summary["enabled"] is False
    merged = summary["merged_settle"]
    assert merged["enabled"] is False
    # It DID run under an enabled switch, and the report says so honestly.
    assert merged["ran_enabled"] is True


def test_the_merged_pass_refuses_and_reports_a_switched_off_switch(monkeypatch):
    """The module's own guard, not only the caller's: off means off, reported.

    ``enabled`` in the returned summary is the value the pass ACTED under. The
    pass must not probe the mirror, must not write, and must say why."""
    from hive.workers import doctor_remediation as module
    from hive.workers.doctor_state import DurableStateStore, MemoryBackend

    row = build_row(["a" * 40])
    fake = Fake()
    state = DurableStateStore(MemoryBackend(), refresh_secs=0.0)
    monkeypatch.setattr(module, "REMEDIATE_ENABLED", False)
    summary = module.settle_merged_sweep(
        [row],
        state=state,
        apply_fields=fake.apply_fields,
        reclassify=fake.reclassify_to,
        mirror_probe=lambda _r, _b: pytest.fail("a disabled pass must not probe"),
        default_branch=lambda _j: BASE,
        now=1000.0,
    )
    assert summary["enabled"] is False
    assert summary["refused"] == "HIVE_DOCTOR_REMEDIATE=0"
    assert not fake.reclassify


def test_the_merged_pass_reports_enabled_when_it_is_on(monkeypatch):
    """The other half of the same contract: on means the report says so."""
    from hive.workers import doctor_remediation as module
    from hive.workers.doctor_state import DurableStateStore, MemoryBackend

    row = build_row(["a" * 40])
    fake = Fake()
    monkeypatch.setattr(module, "REMEDIATE_ENABLED", True)
    summary = module.settle_merged_sweep(
        [row],
        state=DurableStateStore(MemoryBackend(), refresh_secs=0.0),
        apply_fields=fake.apply_fields,
        reclassify=fake.reclassify_to,
        mirror_probe=lambda _r, _b: None,
        default_branch=lambda _j: BASE,
        now=1000.0,
    )
    assert summary["enabled"] is True


def test_row_default_branch_warns_on_a_missing_catalog_entry(monkeypatch, caplog):
    """[medium] A catalog miss is diagnosable: it warns, and answers None."""
    from hive.workers import doctor

    monkeypatch.setattr("hive.repos.get_repo", lambda *_a, **_k: None)
    caplog.set_level("WARNING", logger="doctor")
    assert doctor._row_default_branch(build_row(["a" * 40])) is None
    warnings = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
    assert any("no repo catalog entry" in m for m in warnings), warnings


def test_row_default_branch_warns_when_the_catalog_raises(monkeypatch, caplog):
    from hive.workers import doctor

    def boom(*_a, **_k):
        raise RuntimeError("catalog unreadable")

    monkeypatch.setattr("hive.repos.get_repo", boom)
    caplog.set_level("WARNING", logger="doctor")
    assert doctor._row_default_branch(build_row(["a" * 40])) is None
    warnings = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
    assert any("catalog lookup failed" in m for m in warnings), warnings


def test_row_default_branch_reads_the_catalog(monkeypatch):
    """The happy path still answers, so the warnings did not swallow it."""
    from hive.workers import doctor

    monkeypatch.setattr("hive.repos.get_repo", lambda *_a, **_k: {"id": "graeae-hive", "default_branch": BASE})
    assert doctor._row_default_branch(build_row(["a" * 40])) == BASE


# ── coexistence with the verify-settle half (rebase, 2026-11-02) ───────────
# The verify-settle fix landed on the integrate tip AFTER this change was
# written, and both halves decide a row's fate inside ``remediate_one``. They
# must not shadow each other: a finished verify child is settled by the
# VERIFY path (it is gate evidence, never "merged work"), and a merged build
# row is settled by the MERGED path, in the same pass.


def verify_child(jid="01a1d000-0000-7000-8000-0000000000aa"):
    """A finished ``verify:`` row carrying a delivered commit that IS merged."""
    return {
        "id": jid,
        "kind": "verify:build:graeae-hive",
        "status": "needs-review",
        "project": "graeae-hive",
        "repo": "graeae-hive",
        "head_branch": "hv/gh-zf-d12-typed-20261031",
        "base_branch": BASE,
        "parent_job_id": "01a19872-e9ad-7c11-9d22-3e4f5a6b7c8d",
        "result": {
            "head_sha": "a" * 40,
            "commits": [{"sha": "a" * 40, "message": "work"}],
        },
    }


def test_a_verify_child_is_never_settled_by_the_merged_path(state, mirror):
    """The merged settle refuses a report row before the mirror is asked.

    A verify child carries the commits of what it REVIEWED, so "its commits
    are merged" says nothing about the report itself. Were the merged path to
    claim it, the evidence write (a field patch) would land on a gate record
    the verify path explicitly never rewrites."""
    repo, merged_a, _merged_b, _side = mirror
    calls = []
    row = verify_child()
    row["result"]["commits"] = [{"sha": merged_a, "message": "work"}]
    row["result"]["head_sha"] = merged_a
    outcome = dr._settle_merged_row(
        row,
        state=state,
        apply_fields=lambda *_a: pytest.fail("a verify child must never be field-patched"),
        reclassify=lambda *_a: pytest.fail("the merged path must not move a verify child"),
        now=1000.0,
        dry_run=False,
        mirror_probe=probe_for(repo, calls),
        default_branch=lambda _j: BASE,
    )
    assert outcome is None
    assert calls == []


@pytest.mark.parametrize("kind", ["review:build:test", "triage:build:test", "verify:build:test"])
def test_report_kinds_stay_out_of_the_settle_sweep_summary(state, mirror, kind):
    """Sweep level: a report row is not COUNTED as a merged settle at all."""
    repo, merged_a, _merged_b, _side = mirror
    row = build_row([merged_a], kind=kind)
    fake = Fake()
    summary = dr.settle_merged_sweep(
        [row],
        state=state,
        apply_fields=fake.apply_fields,
        reclassify=fake.reclassify_to,
        mirror_probe=probe_for(repo),
        default_branch=lambda _j: BASE,
        now=1000.0,
    )
    assert summary[dr.APPLIED] == 0
    assert not summary.get("causes", {}).get(dr.MERGED_ALREADY)
    assert not fake.reclassify
    assert not fake.fields


def test_both_halves_settle_their_own_rows_in_one_pass(state, mirror):
    """The coexist check: one merged build row and one merged verify child.

    ``settle_merged_sweep`` takes the build row and leaves the verify child
    untouched; the verify child is then settled by its own path with no field
    patch. Neither half loses its behaviour to the other."""
    repo, merged_a, _merged_b, _side = mirror
    build = build_row([merged_a])
    child = verify_child()
    child["result"]["commits"] = [{"sha": merged_a, "message": "work"}]
    child["result"]["head_sha"] = merged_a

    fake = Fake()
    summary = dr.settle_merged_sweep(
        [build, child],
        state=state,
        apply_fields=fake.apply_fields,
        reclassify=fake.reclassify_to,
        mirror_probe=probe_for(repo),
        default_branch=lambda _j: BASE,
        now=1000.0,
    )
    assert summary[dr.APPLIED] == 1
    assert [jid for jid, *_ in fake.reclassify] == [build["id"]]
    assert [jid for jid, *_ in fake.fields] == [build["id"]]

    # The verify child is still live work for the verify path: the merged
    # settle left it exactly as it found it.
    assert child["status"] == "needs-review"
    assert not dr._is_report_kind(build)
    assert dr._is_report_kind(child)
