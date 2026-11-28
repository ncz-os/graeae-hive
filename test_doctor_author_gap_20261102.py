"""Doctor author gap (operator 2026-11-02): no row waits on an author nobody runs.

Live 2026-11-02 19:15 ET: 18 needs-review rows, the oldest 29 h, backlog SLO
firing. Root cause of the request_changes rows, from the doctor's own log:
``continuation: stall -- the same finding fingerprint survived the fix on
b227b2c12a89 (round 1)`` -- while the grind's fix job 01a19e32-5229 had already
pushed 36b5b5dd onto that branch. The row never adopted the fix, so every sweep
re-read the OLD head's findings. The replay of the live board
(tests/fixtures/author_gap_live_20261102.json) runs through the planner at the
end of this file.
"""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

os.environ.setdefault("HIVE_BUS_TOKEN", "test-bus-token")

import pytest

from hive.core import verification
from hive.workers import doctor_author_gap as ag
from hive.workers import doctor_autonomy
from hive.workers import doctor_closure as dc
from hive.workers import doctor_remediation as dr

FIXTURE = Path(__file__).parent / "tests" / "fixtures" / "author_gap_live_20261102.json"
NOW = 1_793_665_860.0
OLD, NEW = "a" * 40, "b" * 40


class State:
    loaded_ok = persist_ok = True

    def __init__(self):
        self.data: dict = {}

    def value(self, key, default=None):
        return self.data.get(key, default)

    def set_value(self, key, value, ttl=None):
        self.data[key] = value


def work_row(**over):
    row = {
        "id": "01a19dc2-a120-7e14-ba2c-e8adbbdd13e7",
        "status": "needs-review",
        "kind": "build:zeroclaw",
        "repo": "zoder",
        "project": "zoder",
        "head_branch": "hv/zf-d8-cooldown-20261031-r1",
        "base_branch": "master",
        "claimed_model": "deepseek-flash",
        "eligible_kinds": ["zeroclaw"],
        "result": {"head_sha": OLD, "commits": [OLD], "files_changed": ["x.rs"], "remote_verified": True},
    }
    row.update(over)
    return row


def fix_child(head=NEW, status="done", **over):
    child = {
        "id": "01a19e32-5229-7a55-8275-b11c65e877f2",
        "parent_job_id": "01a19dc2-a120-7e14-ba2c-e8adbbdd13e7",
        "kind": "build:zeroclaw",
        "status": status,
        "head_branch": "hv/zf-d8-cooldown-20261031-r1",
        "ended_at": NOW - 3600,
        "claimed_model": "deepseek-flash",
        "result": {"head_sha": head, "commits": [head], "pushed": True, "remote_verified": True},
    }
    child.update(over)
    return child


def objection(head=OLD, at=NOW - 7200, severity="high", model="muse-spark-1.3-contributor"):
    """A doctor-owned strong review on the row (the shape virtual_children reads back)."""
    return {
        "id": "doctor-review:f1c8",
        "kind": "review:doctor-owned",
        "status": "done",
        "parent_job_id": "01a19dc2-a120-7e14-ba2c-e8adbbdd13e7",
        "claimed_model": model,
        "ended_at": at,
        "result": {
            "head_sha": head,
            "reviewer": {"model": model, "models": [model], "verdict": "request_changes"},
            "verdict": {
                "verdict": "request_changes",
                "head": head,
                "findings": [
                    {"severity": severity, "file": "a.rs", "line": 3, "location": "a.rs:3", "title": "t", "body": "b"}
                ],
            },
        },
    }


ROUTING = {"minimax": "tight", "deepseek_peak": False, "codex": False}


def facts(**over):
    base = {
        "closure": "strong_request_changes",
        "children": [],
        "reviews": [objection()],
        "descends": {},
        "ledger": {},
        "routing": ROUTING,
        "valve": {"open": 0, "today": 0},
        "grind_gave_up": True,
    }
    base.update(over)
    return base


# ── A0: a delivered fix moves the row's head ────────────────────────────────


def test_a_delivered_descending_fix_is_adopted():
    row = work_row()
    got = ag.plan(row, facts(children=[fix_child()], descends={NEW: True}), now=NOW)
    assert got["action"] == ag.ADOPT
    up = ag.adoption_updates(row, got["adopt"], now=NOW)
    assert up["head_sha"] == NEW and up["commits"] == [OLD, NEW] and up["remote_sha"] == NEW
    assert up[ag.ADOPTED_FIELD][-1] == {"from": OLD, "to": NEW, "child": fix_child()["id"], "at": NOW}


@pytest.mark.parametrize("descends", [False, None])
def test_a_fix_git_does_not_prove_descends_is_never_adopted(descends):
    got = ag.plan(work_row(), facts(children=[fix_child()], descends={NEW: descends}), now=NOW)
    assert got["action"] != ag.ADOPT


def test_an_unpushed_or_unfinished_or_other_branch_fix_is_never_adopted():
    unpushed = fix_child(result={"head_sha": NEW, "commits": [NEW], "remote_verified": False})
    running = fix_child(status="running")
    other = fix_child(head_branch="hv/other")
    for child in (unpushed, running, other):
        got = ag.plan(work_row(), facts(children=[child], descends={NEW: True}), now=NOW)
        assert got["action"] != ag.ADOPT, child


# ── A: a strong request for changes nobody acts on gets ONE doctor fix ──────


def test_a_stopped_request_for_changes_dispatches_one_in_place_fix():
    got = ag.plan(work_row(), facts(), now=NOW)
    assert got["action"] == ag.DISPATCH and got["model"] == "qwen38" and got["attempt"] == 1
    spec = got["spec"]
    assert spec["head_branch"] == spec["base_branch"] == "hv/zf-d8-cooldown-20261031-r1"  # in place
    assert spec["preferred_models"] == ["qwen38"]
    assert spec["parent_job_id"] == work_row()["id"]
    assert spec["idempotency_key"] == f"doctor-authorgap:{work_row()['id']}:{OLD[:12]}:a1"
    assert "[high] a.rs:3" in spec["description"]


def test_the_grind_keeps_a_fresh_request_for_its_grace_period():
    got = ag.plan(work_row(), facts(reviews=[objection(at=NOW - 60)], grind_gave_up=False), now=NOW)
    assert got["action"] == ag.GRIND_GRACE and got["owner"] == "doctor"


def test_a_fix_in_flight_on_the_branch_blocks_a_second_one():
    got = ag.plan(work_row(), facts(children=[fix_child(status="claimed")]), now=NOW)
    assert got["action"] == ag.FIX_IN_FLIGHT


def test_the_ladder_climbs_per_attempt_and_respects_routing():
    attempts = [{"head": OLD, "model": "qwen38"}]
    got = ag.plan(work_row(), facts(ledger={"attempts": attempts}), now=NOW)
    assert got["model"] == "deepseek-flash"  # MiniMax tight, DeepSeek off-peak
    peak = {**ROUTING, "deepseek_peak": True}
    assert ag.plan(work_row(), facts(ledger={"attempts": attempts}, routing=peak), now=NOW)["model"] == (
        "mimo-v2.6-flash"
    )
    usable = {**ROUTING, "minimax": "usable"}
    two = [*attempts, {"head": OLD, "model": "MiniMax-M3.1-Flash"}]
    assert ag.plan(work_row(), facts(ledger={"attempts": two}, routing=usable), now=NOW)["model"] == "MiniMax-M3"


def test_codex_luna_only_with_its_gate_and_never_another_codex_model():
    assert ag.ladder({**ROUTING, "codex": False})[-1] != [ag.CODEX_MODEL]
    rungs = ag.ladder({**ROUTING, "codex": True})
    assert rungs[-1] == ["gpt-6-luna"]
    flat = [m for r in rungs for m in r]
    assert not any(m in flat for m in ("gpt-6-astra", "gpt-6-sol"))
    # coder and reviewer models are interchangeable (2026-11-03): of the EIH models only Nemotron-ultra may code
    assert {m for m in flat if "nemotron" in m} <= {ag.NEMOTRON_ULTRA}


def test_the_reviewers_family_never_fixes():
    deepseek_review = objection(model="deepseek-flash")
    row = work_row(claimed_model="qwen38")
    got = ag.plan(
        row, facts(reviews=[deepseek_review], ledger={"attempts": [{"head": OLD, "model": "qwen38"}]}), now=NOW
    )
    assert got["action"] == ag.DISPATCH and got["model"] == "mimo-v2.6-flash", got


def test_the_attempt_cap_hands_the_row_to_the_orchestrator_with_the_decision():
    attempts = [{"head": OLD, "model": m} for m in ("qwen38", "deepseek-flash", "deepseek-flash")]
    got = ag.plan(work_row(), facts(ledger={"attempts": attempts}), now=NOW)
    assert got["action"] == ag.EXHAUSTED and got["owner"] == "orchestrator"
    assert "decision:" in got["detail"]


def test_the_valve_and_the_daily_cap_hold_dispatch():
    for valve in ({"open": ag.MAX_OPEN, "today": 0}, {"open": 0, "today": ag.DAILY_MAX}):
        assert ag.plan(work_row(), facts(valve=valve), now=NOW)["action"] == ag.CAPPED


def test_a_weak_or_author_family_objection_is_not_acted_on():
    for review in (objection(model="cerberus-reviewer"), objection(model="deepseek-flash")):
        assert ag.plan(work_row(), facts(reviews=[review]), now=NOW)["action"] == ag.NONE


def test_lane_b_and_the_upstream_pr_repo_are_never_touched():
    riskyeats = work_row(project="riskyeats", repo="riskyeats")
    zeroclaw = work_row(repo="zeroclaw", project="zeroclaw")
    for row in (riskyeats, zeroclaw):
        assert ag.plan(row, facts(), now=NOW)["action"] == ag.NONE


# ── B: too_large is split_required with a proposal ──────────────────────────


def test_too_large_is_split_required_with_a_proposal():
    sizes = {"patches/common/8001-Add-APFS-driver.patch": 931930, "patches/common/1001-t2bce.patch": 448969}
    sr = {"state": dc.SR_TOO_LARGE, "head": OLD, "detail": "split_required: 1600000 diff bytes", "sizes": sizes}
    row = work_row(result={**work_row()["result"], "review_state": {"strong_review": sr}})
    got = ag.plan(row, facts(closure="too_large"), now=NOW)
    assert got["action"] == ag.SPLIT_REQUIRED and got["owner"] == "orchestrator"
    assert "8001-Add-APFS-driver.patch" in got["detail"] and "review apart" in got["detail"]


# ── D: the orchestrator's superseded_by marker ──────────────────────────────


def test_a_valid_superseded_marker_cancels_with_evidence():
    target = work_row(id="01a19dc2-9e63-7f41-a9a2-06f634da35b8", head_branch="hv/x-r1")
    row = work_row(result={**work_row()["result"], "superseded_by": {"job": target["id"], "reason": "redone"}})
    got = ag.plan(row, {"marker_target": target}, now=NOW)
    assert got["action"] == ag.SUPERSEDE and got["evidence"]["superseded_by"] == target["id"]


def test_an_invalid_marker_is_the_orchestrators():
    row = work_row(result={**work_row()["result"], "superseded_by": {"job": "missing"}})
    assert ag.plan(row, {"marker_target": None}, now=NOW)["action"] == ag.MARKER_INVALID
    other = work_row(id="x", repo="fleet-ops")
    row2 = work_row(result={**work_row()["result"], "superseded_by": {"job": "x"}})
    assert ag.plan(row2, {"marker_target": other}, now=NOW)["action"] == ag.MARKER_INVALID


# ── E: verify rows the doctor asked for, verification kinds ─────────────────


def verify_row(summary, repo="amd64-kernel-t2"):
    return {
        "id": "01a19e18-6dd5-71ed-8a99-b7426aae74e4",
        "kind": "verify:build:zeroclaw",
        "status": "needs-review",
        "repo": repo,
        "parent_job_id": "01a19c7e-3da4-7ef0-b805-8cbaac396067",
        "result": {"summary": summary, "repo": repo, "tip": OLD, "detail": "x", "returncode": -1},
    }


def test_no_suite_known_on_a_kind_none_repo_is_settled_not_applicable():
    got = ag.plan(verify_row("no suite known"), {"verify_parent": work_row(status="needs-review")}, now=NOW)
    assert got["action"] == ag.SETTLE_VERIFY and got["reason"] == "verify_not_applicable"
    assert ag.plan(verify_row("no suite known", repo="nope"), {"verify_parent": work_row()}, now=NOW)["action"] == ""


def test_base_run_incomplete_is_settled_and_asked_once_more():
    got = ag.plan(verify_row("base run incomplete", repo="mnemos"), {"verify_parent": work_row()}, now=NOW)
    assert got["action"] == ag.SETTLE_VERIFY and got["reset_tip"] == OLD


def test_the_kernel_repo_gates_are_not_applicable_with_the_justification():
    kind, why = verification.kind_for("amd64-kernel-t2")
    assert kind == "none" and "kernel" in why
    gates = dr.GateProvider(State()).for_row({"repo": "amd64-kernel-t2", "base_branch": "kb/x"}, OLD)
    assert gates["suite"]["clean"] is True and gates["suite"]["detail"].startswith("not applicable")
    assert verification.kind_for("mnemos") == ("python", "")


def test_a_none_kind_without_a_justification_is_refused(tmp_path):
    path = tmp_path / "v.json"
    path.write_text(json.dumps({"repos": {"r": {"kind": "none"}}}))
    assert verification.load(path) == {}


def test_a_failed_strong_review_names_its_cause_and_the_ladder():
    sr = {
        "state": dc.SR_FAILED,
        "attempt": 5,
        "max_attempts": 6,
        "ladder": ["meta-muse"],
        "tried": [
            {"family": "meta", "model_id": "muse-spark-1.3", "failure": "truncated", "detail": "finish_reason=length"}
        ],
    }
    row = work_row(result={**work_row()["result"], "review_state": {"strong_review": sr}})
    nxt = dc.doctor_next_for(row, {"closure": "strong_review_failed"})
    assert "finish_reason=length" in nxt["action"]
    assert "attempt 5/6" in nxt["action"] and "the only strong route" in nxt["action"]


# ── F: nothing sits past the age limit without an action ────────────────────


def test_an_old_waiting_row_with_no_action_becomes_the_orchestrators_decision():
    nxt = {"reason": "stale_base", "action": "newer row redoing", "owner": "author", "since": NOW - 30 * 3600}
    out = ag.enforce_age(nxt, work_row(), {}, now=NOW)
    assert out["owner"] == "orchestrator" and "decision:" in out["action"] and out["reason"] == "stale_base"
    recent = ag.enforce_age(nxt, work_row(), {"last_action_at": NOW - 60}, now=NOW)
    assert recent is nxt
    young = {**nxt, "since": NOW - 60}
    assert ag.enforce_age(young, work_row(), {}, now=NOW) is young


# ── Runner: writes only through the compare-and-set paths, capped ───────────


class Bus:
    def __init__(self):
        self.patched, self.submitted, self.cancelled, self.reclassified = [], [], [], []

    def patch(self, row, updates):
        self.patched.append((row["id"], updates))
        return True

    def submit(self, spec):
        self.submitted.append(spec)
        return 201, {"id": f"01a1fix{len(self.submitted)}"}

    def cancel(self, jid, fields, reason, expected):
        self.cancelled.append((jid, fields, expected))
        return 200, {"ok": [jid]}

    def reclassify(self, jid, status, reason, override, why):
        self.reclassified.append((jid, status, reason))
        return 200, {"ok": [jid]}


def runner(bus, state, *, children=(), reviews=(), descends=None, dry_run=False, lookup=None):
    return ag.Runner(
        state=state,
        children=lambda _row: list(children),
        reviews=lambda _row: list(reviews),
        descends=lambda _row, _old, new: (descends or {}).get(new),
        job_lookup=lookup or (lambda _jid: None),
        patch_result=bus.patch,
        submit=bus.submit,
        cancel=bus.cancel,
        reclassify=bus.reclassify,
        routing=lambda: dict(ROUTING),
        grind_gave_up=lambda _row: True,
        now=NOW,
        dry_run=dry_run,
    )


def test_the_runner_adopts_through_the_compare_and_set_patch():
    bus, state = Bus(), State()
    row = work_row()
    got = runner(bus, state, children=[fix_child()], descends={NEW: True}).pre(row)
    assert got["action"] == ag.ADOPT and bus.patched[0][1]["head_sha"] == NEW
    assert row["result"]["head_sha"] == NEW and state.value(ag.ledger_key(row["id"]))["adopted"]["to"] == NEW


def test_the_runner_dispatches_once_and_the_grind_then_defers():
    bus, state = Bus(), State()
    row = work_row()
    run = runner(bus, state, reviews=[objection()])
    nxt = run.post(row, closure="strong_request_changes", nxt={"reason": "request_changes", "owner": "doctor"})
    assert nxt["reason"] == "request_changes" and "doctor fix 1/3 on qwen38" in nxt["action"]
    assert len(bus.submitted) == 1 and ag.fixer_models(state, row["id"]) == ["qwen38"]
    assert ag.author_gap_open(state, row) is True
    out, spec = dr.continue_one(row, state=state, children=lambda _r: [objection()], submit=bus.submit, escalate=print)
    assert out.status == dr.NO_CHANGE and "author-gap fix in flight" in out.detail and spec is None
    assert len(bus.submitted) == 1


def test_the_runner_writes_nothing_in_a_dry_run_or_when_switched_off(monkeypatch):
    bus, state = Bus(), State()
    run = runner(bus, state, reviews=[objection()], children=[fix_child()], descends={NEW: True}, dry_run=True)
    assert run.pre(work_row())["action"] == ag.ADOPT
    run.post(work_row(), closure="strong_request_changes", nxt=None)
    assert not bus.patched and not bus.submitted and state.data == {}
    monkeypatch.setattr(ag, "ENABLED", False)
    live = runner(bus, state, reviews=[objection()], children=[fix_child()], descends={NEW: True})
    assert live.pre(work_row()) is None
    assert live.post(work_row(), closure="strong_request_changes", nxt=None) is None
    assert not bus.patched and not bus.submitted


def test_the_runner_reserves_the_daily_cap_and_frees_finished_slots():
    bus, state = Bus(), State()
    state.set_value(ag.day_key(NOW), {"n": ag.DAILY_MAX - 1})
    run = runner(bus, state, reviews=[objection()], lookup=lambda _jid: {"status": "done"})
    run.post(work_row(), closure="strong_request_changes", nxt=None)
    assert state.value(ag.day_key(NOW))["n"] == ag.DAILY_MAX and len(bus.submitted) == 1
    run2 = runner(bus, state, reviews=[objection()], lookup=lambda _jid: {"status": "done"})
    other = work_row(id="01a19873-2191-778d-ba50-c4bd85a009f6", head_branch="hv/bh-verify-harness-20261031")
    run2.post(other, closure="strong_request_changes", nxt=None)
    assert len(bus.submitted) == 1  # daily cap reached
    assert run2.release_finished() == 1 and ag.author_gap_open(state, work_row()) is False


def test_the_closure_sweep_adopts_before_reviewing_and_explains_it():
    bus, state = Bus(), State()
    row = work_row()
    gap = runner(bus, state, children=[fix_child()], descends={NEW: True})
    patched = []
    summary = dc.closure_sweep(
        [row],
        state=state,
        children=lambda _r: [],
        pick=lambda _r: [],
        submit=lambda *_a: "x",
        patch_result=lambda r, up: patched.append(up) or True,
        publish=lambda *_a: None,
        now=NOW,
        author_gap=gap,
    )
    assert summary["outcomes"].get(ag.ADOPT) == 1
    assert patched and patched[-1]["doctor_next"]["reason"] == "fix_delivered"


# ── C: the rebase brief carries the conflict hunks ──────────────────────────


def _git(cwd, *args):
    return subprocess.run(
        ["git", "-c", "user.email=t@e.invalid", "-c", "user.name=t", *args],
        cwd=cwd,
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()


def test_a_stale_base_conflict_carries_its_hunks_into_the_rebase_brief(tmp_path):
    repo = tmp_path / "r"
    repo.mkdir()
    _git(repo, "init", "-q", "-b", "main")
    (repo / "f.py").write_text("a = 1\n")
    _git(repo, "add", "f.py")
    _git(repo, "commit", "-q", "-m", "base")
    _git(repo, "checkout", "-q", "-b", "hv/w")
    (repo / "f.py").write_text("a = 2\n")
    _git(repo, "commit", "-q", "-am", "work")
    head = _git(repo, "rev-parse", "HEAD")
    _git(repo, "checkout", "-q", "main")
    (repo / "f.py").write_text("a = 3\n")
    _git(repo, "commit", "-q", "-am", "target moved")
    row = {
        "id": "r1",
        "repo": "x",
        "head_branch": "hv/w",
        "base_branch": "main",
        "result": {"head_sha": head, "commits": [head]},
    }
    check = doctor_autonomy.stale_base(str(repo / ".git"), row)
    assert check and check["stale"] and check["conflicts"] == ["f.py"]
    assert "<<<<<<<" in check["conflict_hunks"]["f.py"] and "a = 2" in check["conflict_hunks"]["f.py"]
    brief = doctor_autonomy.rebase_brief(row, check, head="hv/w-r1")
    assert "resolve exactly these" in brief and "a = 3" in brief


# ── The live board, replayed (2026-11-03T00:31Z) ────────────────────────────

#: closure outcome the doctor recorded for each row (its doctor_next reason).
_CLOSURE_OF = {
    "request_changes": "strong_request_changes",
    "too_large": "too_large",
    "stale_base": "stale_base",
    "strong_review_failed": "strong_review_failed",
    "merge_ready": "strong_approved",
    "upstream_pr_queue": "upstream_pr_queue",
}


def _chunk_outlook(sizes: dict[str, int]) -> str:
    """What the chunked plan does with these per-file sizes (the packing rule of ``diff_plan``)."""
    from hive.workers import doctor_review as rv

    if sum(sizes.values()) > rv.HARD_CAP_BYTES:
        return "split_required"
    budget = rv.DIFF_CAP_BYTES - 2000
    groups, used = 1, 0
    for n in sizes.values():
        for part in [budget] * (n // budget) + [n % budget] if n > rv.DIFF_CAP_BYTES else [n]:
            if used and used + part > rv.DIFF_CAP_BYTES:
                groups, used = groups + 1, 0
            used += part
    return "chunked" if groups <= rv.CHUNK_MAX_GROUPS else "split_required"


def replay() -> list[tuple[str, str, str, str, str]]:
    """``(row, branch, recorded reason, action, owner)`` for every live row, through the real planner."""
    from hive.workers import doctor_review

    doc = json.loads(FIXTURE.read_text())
    now = float(doc["captured_at"])
    out = []
    for row in doc["rows"]:
        jid = row["id"]
        kids = doc["children"].get(jid, [])
        nxt = dr.result_dict(row).get("doctor_next") or {}
        parent = next((r for r in doc["rows"] if r["id"] == row.get("parent_job_id")), None)
        f = {
            "closure": _CLOSURE_OF.get(str(nxt.get("reason") or ""), ""),
            "children": kids,
            "reviews": [
                *[k for k in kids if str(k.get("kind", "")).startswith("review:")],
                *doctor_review.virtual_children(row),
            ],
            "descends": doc["descends"].get(jid, {}),
            "ledger": {},
            "routing": doc["routing"],
            "valve": {"open": 0, "today": 0},
            "grind_gave_up": jid in doc["grind_gave_up"],
            "verify_parent": parent,
        }
        sr = dc.review_state_of(row).get(dc.STRONG_REVIEW_KEY) or {}
        if f["closure"] == "too_large" and not dc.too_large_is_current(sr):
            # Recorded by the whole-file plan: the closure plans it again with
            # the chunked plan first; only what that refuses is split_required.
            sizes = doc["diff_sizes"].get(jid) or {}
            if _chunk_outlook(sizes) == "chunked":
                out.append((jid[:13], str(row.get("head_branch"))[:36], "too_large", "chunked_review", "doctor"))
                continue
            row = {**row, "result": {**row["result"], "review_state": {"strong_review": {**sr, "sizes": sizes}}}}
        got = ag.plan(row, f, now=now)
        action, owner = got["action"], got["owner"]
        if not action and nxt:
            aged = ag.enforce_age(nxt, row, {}, now=now)
            if aged is not nxt:
                action, owner = ag.DECISION_NEEDED, aged["owner"]
        out.append(
            (
                jid[:13],
                str(row.get("head_branch") or row.get("kind"))[:36],
                str(nxt.get("reason") or "-"),
                action or "-",
                owner or "-",
            )
        )
    return out


def test_the_live_board_replay_gives_every_row_an_action_or_an_owner(capsys):
    first, second = replay(), replay()
    assert first == second  # deterministic
    with capsys.disabled():
        print("\nlive board 2026-11-03T00:31Z -> author-gap plan")
        for line in first:
            print("  " + " | ".join(line))
    plan = {row: action for row, _b, _r, action, _o in first}
    # The three request_changes rows whose fix landed but was never adopted.
    for jid in ("01a19dc2-a120", "01a19dc2-9e63", "01a1988a-7f27"):
        assert plan[jid] == ag.ADOPT, (jid, plan[jid])
    # Stalled request_changes rows with no delivered fix get a doctor fix.
    for jid in ("01a19873-2191", "01a19cc5-056c", "01a19d03-1a89"):
        assert plan[jid] == ag.DISPATCH, (jid, plan[jid])
    # Verify rows the doctor asked for are settled with their record kept.
    for jid in ("01a19e18-6dd5", "01a19e17-66f5", "01a19e16-5b75", "01a19e97-6d3b", "01a19e98-7bea", "01a19e99-8066"):
        assert plan[jid] == ag.SETTLE_VERIFY, (jid, plan[jid])
    # The 29 h stale-base row waiting on its sibling is the orchestrator's decision.
    assert plan["01a19562-f835"] == ag.DECISION_NEEDED
    # k74b (182 KB) is reviewed in chunks; the k74 port (1.6 MB) is split_required.
    assert plan["01a19c7e-3ffe"] == "chunked_review" and plan["01a19a28-8cc4"] == ag.SPLIT_REQUIRED
    # The branchless follow-up row still gets a fix on the branch its worker recorded.
    assert plan["01a19e1b-929d"] == ag.DISPATCH
    # Nothing is left with owner "author" and no action.
    assert all(owner != "author" or action != "-" for _j, _b, _r, action, owner in first)


def test_a_base_incomplete_settle_asks_again_under_a_fresh_key_once():
    bus, state = Bus(), State()
    parent = work_row(id="01a19dfb-5723-7150-8481-1121fa96baa2", repo="mnemos", base_branch="master")
    row = verify_row("base run incomplete", repo="mnemos")
    row["parent_job_id"] = parent["id"]
    got = runner(bus, state, lookup=lambda _jid: parent).pre(row)
    assert got["settled"] and bus.reclassified[0][:2] == (row["id"], "cancelled")
    out, spec = dr._request_verify(
        parent, OLD, state=state, request_verify=bus.submit, now=NOW, dry_run=False, allow=True
    )
    assert out.status == dr.VERIFY_REQUESTED and spec["idempotency_key"].endswith(":r1:reset1")
    # A second settle of the same (parent, tip) does not reset again.
    marker = state.value(dr.verify_marker_key(parent["id"], OLD))
    runner(bus, state, lookup=lambda _jid: parent).pre({**row, "id": "01a19e98-7bea-759c-9250-a1ac133ebaaa"})
    assert state.value(dr.verify_marker_key(parent["id"], OLD)) == marker


def test_failed_and_report_rows_cost_no_child_reads_and_keep_their_slo_age():
    calls = []
    run = ag.Runner(
        state=State(),
        children=lambda row: calls.append(row["id"]) or [],
        reviews=lambda _row: [],
        descends=lambda *_a: None,
        job_lookup=lambda _jid: None,
        patch_result=lambda *_a: True,
        submit=lambda _s: (500, None),
        cancel=lambda *_a: (500, None),
        reclassify=lambda *_a: (500, None),
        routing=lambda: dict(ROUTING),
        now=NOW,
    )
    failed = work_row(status="failed")
    review = work_row(kind="review:build:zeroclaw")
    old = {"reason": "failed", "action": "x", "owner": "doctor", "since": NOW - 30 * 3600}
    for row in (failed, review):
        assert run.pre(row) is None
        assert run.post(row, closure="strong_request_changes", nxt=old) is old
        assert run.age(row, old) is old
    assert calls == []
