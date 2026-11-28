"""Lane B review of the escalation ladder (2026-11-14): failures count, slots rotate, dry_run walks the ladder.

Every test here failed on a7cf0b67 and pins one finding of the review:

1. a raising action and a persistent gate refusal count toward the rung, so a row reaches the person rung;
2. a row whose action fails or is refused releases its slot and the next row gets it (no head-of-line block);
3. the retry spacing is longer than the recorder's hourly dedupe, so every try is recorded and a rung is called
   at most once an hour per row;
4. ``strong_only`` is enforced by the pick (``min_strength``), not left to the review policy;
5. ``dry_run`` walks the whole ladder with SIMULATED attempts (never counted live, never a real question);
and the low findings: the ladder's own fix child never closes its question, the self-target guard, the question
count, the ladder history surviving the decisions prune, the policy validation and its alert.
"""

from __future__ import annotations

import asyncio
import json
import sqlite3
from collections import Counter

import pytest

from hive.cp import alerts, closure_sweep, escalation, live_registry, loops, runner
from hive.cp import decision_logic as dl

NOW = 1_800_000_000.0
H = 3600.0
HEAD = "a" * 40
OLD_HEAD = "b" * 40


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    for name in (
        "HIVE_CP_ESCALATION",
        "HIVE_CP_ESCALATION_POLICY",
        "HIVE_CP_LIVE_EXCLUDE_REPOS",
        "HIVE_CP_SUPERSEDE",
        *escalation.CAP_ENVS.values(),
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("HIVE_REVIEW_POLICY", "off")
    import hive.review_policy as review_policy

    monkeypatch.setattr(
        review_policy, "strength", lambda model: {"deepseek-flash": 0.86, "gpt-oss-20b": 0.5}.get(str(model))
    )


def row(jid="01a1c000-0001", state="awaiting_review", age_h=4.0, repo="graeae-hive", **extra):
    base = {
        "job_id": jid,
        "state": state,
        "entered_at": NOW - age_h * H,
        "repo": repo,
        "head_branch": f"hv/{jid[-4:]}",
        "target_branch": "deploy/integrate-20261017",
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "claimed_model": "qwen3-coder-27b",
        "head_sha": HEAD,
        "delivered_head": HEAD,
        "review_rounds": 0,
        "review_child": "",
        "review_child_status": "",
        "review_verdict": "",
        "verdict_head": "",
        "review_model": "",
        "approve_models_at_head": [],
    }
    base.update(extra)
    return base


ROUTES = (("muse-contrib", "muse"), ("minimax-m3", "minimax"), ("deepseek-flash", "deepseek"))


def picker(*routes):
    def pick(
        r, *, exclude_routes=frozenset(), exclude_families=frozenset(), strong_only=False, floor=False, strong_min=0.0
    ):
        for name, family in routes:
            if name not in exclude_routes and family not in exclude_families:
                return {"route": name, "route_launch": name, "route_family": family, "authors": ["qwen3-coder-27b"]}
        return None

    return pick


# ---------------------------------------------------------------------------
# a small tick simulator: plan -> the executor's answer -> the recorder's hourly dedupe -> history
# ---------------------------------------------------------------------------


class Sim:
    """What the runner does per tick, for one row set: ``plan``, an executor ``answer``, the recorder's dedupe."""

    def __init__(self, rows, *, mode="on", answer=None, per_repo=2, per_tick=5, start=NOW, mod=escalation):
        self.mod = mod
        self.rows = rows
        self.mode = mode
        self.answer = answer or (lambda entry: {"executed": False, "error": "BusCallError: 500"})
        self.decisions: list[dict] = []
        self.calls: list[tuple[float, str, str]] = []  # (time, job, action) every handler call
        self.questions: list[tuple[float, str]] = []
        self.sim_records: list[tuple[float, str, str]] = []
        self.per_repo, self.per_tick, self.now = per_repo, per_tick, start
        self._recorded: dict[tuple, float] = {}
        self._observed: dict[tuple, float] = {}

    def tick(self):
        mod = self.mod
        policy, _ = mod.load_policy()
        entered = {r["job_id"]: r["entered_at"] for r in self.rows}
        ctx = mod.Context(
            now=self.now,
            policy=policy,
            mode=self.mode,
            history=mod.fold_history(self.decisions, entered),
            pick=picker(*ROUTES),
            children={},
            per_tick=self.per_tick,
            per_repo=self.per_repo,
            per_hour=10_000,
            questions_per_hour=10_000,
            questions_per_tick=10_000,
        )
        entries, _ = mod.plan(self.rows, ctx)
        for entry in entries:
            self._record(entry)

    def _record(self, entry):
        job, action, rule = entry["job_id"], entry["action"], entry["rule"]
        if self.mode == "on" and action not in ("ask_human",):
            self.calls.append((self.now, job, action))
            outcome = {**entry["outcome"], **self.answer(entry)}
            mode = "live" if outcome.get("executed") is True else "dry_run"
        else:
            outcome = {"dry_run": True, **entry["outcome"]}
            mode = "dry_run"
            if action == "ask_human":
                self.questions.append((self.now, job))
                action = "decision_pending"  # what the decision logic's intake turns the question into
            elif action == "decided":
                self.sim_records.append((self.now, job, rule))
        # the recorder's own dedupe (runner.record_decisions): one row per (job, rule, action) per hour; an
        # observation is also one row per (job, action) per hour whichever rule speaks
        key = (job, rule, action)
        if self._recorded.get(key, -1e18) >= self.now - H:
            return
        if action in ("decided", "decision_pending") and self._observed.get((job, action), -1e18) >= self.now - H:
            return
        self._recorded[key] = self.now
        self._observed[(job, action)] = self.now
        self.decisions.append(
            {
                "job_id": job,
                "rule": rule,
                "action": action,
                "mode": mode,
                "inputs": entry["inputs"],
                "outcome": outcome,
                "created_at": self.now,
            }
        )

    def run(self, hours, step_s=120.0):
        end = self.now + hours * H
        while self.now < end:
            self.tick()
            self.now += step_s


# 1 + 3 ----------------------------------------------------------------------------------------------------------


def test_a_raising_action_reaches_the_person_rung_and_is_called_once_an_hour():
    """The review's simulation: 48 h of 2-minute ticks against a bus answering 500 made 25 failed calls, 0 questions."""
    sim = Sim([row(age_h=4)], mode="on")
    sim.run(48)
    assert [job for _, job in sim.questions[:1]] == ["01a1c000-0001"], "the person is asked once the rungs fail"
    assert len(sim.questions) >= 1
    hourly = Counter(int(t // H) for t, _, _ in sim.calls)
    assert max(hourly.values()) <= 1, f"a handler call every tick inside the recorder's hour: {hourly}"
    assert len(sim.calls) <= 8, f"calls are bounded by the rungs' try budget, not by the clock: {len(sim.calls)}"


def test_a_persistent_gate_refusal_counts_toward_the_rung_and_a_transient_one_does_not():
    persistent = Sim(
        [row(age_h=4)],
        mode="on",
        answer=lambda e: {"executed": False, "live_refused": "action_not_allowed:submit_review"},
    )
    persistent.run(24)
    assert persistent.questions, "an allow-list that never names the action must end at a person"
    transient = Sim([row(age_h=4)], mode="on", answer=lambda e: {"executed": False, "live_refused": "budget_exhausted"})
    transient.run(24)
    assert transient.questions == [], "a spent hourly budget is not the rung's failure"
    switch = Sim([row(age_h=4)], mode="on", answer=lambda e: {"executed": False, "live_refused": "escalation_dry_run"})
    switch.run(6)
    folded = escalation.fold_history(switch.decisions, {"01a1c000-0001": NOW - 5 * H})
    assert not folded or not folded["01a1c000-0001"].refused, "the switch being off tried nothing"


def test_a_failed_try_waits_the_retry_window_and_it_is_longer_than_the_recorders_dedupe():
    policy, _ = escalation.load_policy()
    assert escalation.retry_s(policy) > loops.WINDOW_SECONDS, "every try must be recorded: the dedupe window passed"
    decision = {
        "job_id": "j",
        "rule": "escalation:waiting_for_review:r1",
        "action": "submit_review",
        "mode": "dry_run",
        "inputs": {},
        "outcome": {
            "ladder": {"row": "j", "rung": 1, "action": "submit_review", "class": "x", "would": False},
            "executed": False,
            "error": "boom",
        },
        "created_at": NOW - 600,
    }
    hist = escalation.fold_history([decision], {"j": NOW - 5 * H})
    assert hist["j"].refused == Counter({1: 1}) and hist["j"].last_fail_at == {1: NOW - 600}
    entries, summary = escalation.plan(
        [row("j", age_h=5)],
        escalation.Context(now=NOW, policy=policy, mode="on", history=hist, pick=picker(*ROUTES), children={}),
    )
    assert entries == [] and summary["waits"] == {"retrying": 1}


# 2 --------------------------------------------------------------------------------------------------------------


def test_refused_rows_release_their_slot_so_every_row_is_offered():
    """5 rows of one repo, the allow-list missing: the two oldest used to hold both repo slots for ever."""
    rows = [row(f"01a1c0{i:02d}-0001", age_h=40 - i) for i in range(5)]
    sim = Sim(rows, mode="on", answer=lambda e: {"executed": False, "live_refused": "action_not_allowed:submit_review"})
    sim.run(1, step_s=120)
    offered = {job for _, job, _ in sim.calls}
    assert offered == {r["job_id"] for r in rows}, f"head-of-line blocking: only {sorted(offered)} were ever offered"


def test_a_row_waiting_on_a_simulated_record_releases_its_slot_in_dry_run():
    rows = [row(f"01a1c0{i:02d}-0001", age_h=40 - i) for i in range(5)]
    sim = Sim(rows, mode="dry_run")
    sim.run(1)
    assert {job for _, job, _ in sim.sim_records} == {r["job_id"] for r in rows}


# 5 --------------------------------------------------------------------------------------------------------------


def test_dry_run_walks_rung1_rung2_and_the_person_record_with_simulated_attempts():
    sim = Sim([row(age_h=167)], mode="dry_run")
    sim.run(6)
    rules = [rule for _, _, rule in sim.sim_records]
    assert rules == [
        "escalation:waiting_for_review:r1",
        "escalation:waiting_for_review:r2",
        "escalation:waiting_for_review:person",
    ], rules
    assert sim.questions == []
    assert {d["action"] for d in sim.decisions} == {"decided"}, "dry_run never emits a real action or question"
    assert all(d["outcome"]["ladder"]["would"] for d in sim.decisions)
    assert all(d["outcome"]["ladder"].get("simulated") for d in sim.decisions), "simulated attempts are marked"


def test_simulated_attempts_never_count_toward_the_live_ladder():
    sim = Sim([row(age_h=167)], mode="dry_run")
    sim.run(6)
    hist = escalation.fold_history(sim.decisions, {"01a1c000-0001": NOW - 167 * H})["01a1c000-0001"]
    live = hist.for_mode("on")
    assert not live.executed and not live.asked and live.last_exec_at == 0.0
    policy, _ = escalation.load_policy()
    entries, _ = escalation.plan(
        [row(age_h=167)],
        escalation.Context(
            now=sim.now, policy=policy, mode="on", history={"01a1c000-0001": hist}, pick=picker(*ROUTES), children={}
        ),
    )
    assert [e["rule"] for e in entries] == ["escalation:waiting_for_review:r1"], "going live starts at rung 1"
    sim_view = hist.for_mode("dry_run")
    assert sim_view.executed[1] == 1 and sim_view.asked


# 4 --------------------------------------------------------------------------------------------------------------

ROSTER = [
    {"id": "r-weak", "model_id": "gpt-oss-20b", "family": "openai", "location": "hosted", "concurrency": 4},
    {"id": "r-strong", "model_id": "deepseek-flash", "family": "deepseek", "location": "hosted", "concurrency": 4},
]


def test_strong_only_is_enforced_by_the_pick_whatever_the_review_policy_says(monkeypatch):
    from hive.cp import routes as cp_routes

    routes = [cp_routes.route_from_roster(e, price_for=lambda m: None) for e in ROSTER]

    async def built(conn, now):
        return routes, True

    monkeypatch.setattr(closure_sweep, "ledger_routes", built)
    pick = asyncio.run(escalation._picker(None, NOW))
    target = row()
    weak_ok = pick(target, strong_only=False, strong_min=0.8)
    assert weak_ok is not None
    strong = pick(target, strong_only=True, strong_min=0.8)
    assert strong is not None and strong["route"] == "r-strong", "a 0.5-strength route is not a strong reviewer"
    only_weak = [routes[0]]

    async def built_weak(conn, now):
        return only_weak, True

    monkeypatch.setattr(closure_sweep, "ledger_routes", built_weak)
    pick = asyncio.run(escalation._picker(None, NOW))
    assert pick(target, strong_only=True, strong_min=0.8) is None


def test_the_adapter_hands_the_policys_strong_floor_to_the_pick():
    seen = {}

    def spy(r, **kw):
        seen.update(kw)
        return {"route": "x", "route_launch": "x", "route_family": "f", "authors": ["a"]}

    policy, _ = escalation.load_policy()
    escalation.plan(
        [row(age_h=7)],
        escalation.Context(
            now=NOW,
            policy=policy,
            mode="on",
            pick=spy,
            children={},
            strong_min=0.8,
            history={"01a1c000-0001": escalation.RowHistory(executed=Counter({1: 1}), last_exec_at=NOW - 2 * H)},
        ),
    )
    assert seen["strong_only"] is True and seen["strong_min"] == 0.8


# fix rung: a strong request_changes at an OLDER head is not at the current head ------------------------------------


def test_a_strong_request_changes_at_an_older_head_is_not_a_reason_to_fix_the_current_one():
    r = row(
        "01a1cf1d-70f9",
        "review_changes_requested",
        age_h=20,
        review_verdict="request_changes",
        verdict_head=OLD_HEAD,
        review_model="deepseek-flash",
    )
    policy, _ = escalation.load_policy()
    entries, summary = escalation.plan(
        [r], escalation.Context(now=NOW, policy=policy, mode="on", pick=picker(*ROUTES), children={}, strong_min=0.8)
    )
    assert all(e["action"] != "fix_round_same_branch" for e in entries)
    assert summary["skips"]["fix_round_same_branch:no_strong_request_changes_at_head"] == 1


# the supersede switch of the closure sweep's own refresh handler ---------------------------------------------------


def test_the_closure_sweeps_refresh_refuses_with_the_supersede_reason_while_the_core_does_not(monkeypatch):
    monkeypatch.setenv("HIVE_CP_SUPERSEDE", "dry_run")
    with pytest.raises(live_registry.Refused, match="supersede_dry_run"):
        asyncio.run(closure_sweep.request_refresh(object(), {"job_id": "j", "inputs": {}}, {}))
    monkeypatch.setenv("HIVE_CP_SUPERSEDE", "off")
    with pytest.raises(live_registry.Refused, match="supersede_off"):
        asyncio.run(closure_sweep.request_refresh(object(), {"job_id": "j", "inputs": {}}, {}))
    with pytest.raises(live_registry.Refused) as refused:  # the core runs its own guards instead
        asyncio.run(closure_sweep.request_refresh_core(object(), {"job_id": "j", "inputs": {}}, {}))
    assert "supersede" not in str(refused.value)


# low: the question count, the self-target guard, the ladder's own fix child -------------------------------------------


def test_the_hours_questions_count_the_ladders_question_once():
    decisions = [
        {
            "rule": "escalation:fix_in_progress:person",
            "action": "decision_pending",
            "mode": "dry_run",
            "outcome": {"ladder": {"would": False}},
            "created_at": NOW - 600,
        },
        # the decision logic's resolution row, recorded under the same loop
        {
            "rule": "decision_logic:ladder_person",
            "action": "ask_human",
            "mode": "live",
            "outcome": {"escalated": True},
            "created_at": NOW - 590,
        },
    ]
    assert escalation.hour_counts(decisions, NOW)["questions"] == 1


def test_a_self_targeting_row_in_the_target_is_not_dropped_silently():
    policy, _ = escalation.load_policy()
    r = row("01a1c000-0012", "merge_ready", age_h=5, head_merged_into_target=True, status="done")
    r["target_branch"] = r["head_branch"]  # the row IS the lane's branch: "merged into itself" proves nothing
    entries, summary = escalation.plan(
        [r],
        escalation.Context(
            now=NOW,
            policy=policy,
            mode="on",
            pick=picker(*ROUTES),
            children={},
            blockers={r["job_id"]: ("needs_approval", "x")},
        ),
    )
    assert "already_in_target" not in summary["ignored"]
    other = row("01a1c000-0013", "merge_ready", age_h=5, head_merged_into_target=True, status="done")
    _, summary = escalation.plan([other], escalation.Context(now=NOW, policy=policy, mode="on", children={}))
    assert summary["ignored"] == {"already_in_target": 1}


def test_the_ladders_own_fix_child_does_not_close_its_question_as_superseded():
    parent = {
        "id": "01a1a000-0000-7000-8000-000000000001",
        "kind": "build:zeroclaw",
        "status": "done",
        "repo": "graeae-hive",
        "head_branch": "hv/x",
        "base_branch": "main",
        "result": {"head_sha": HEAD},
    }
    fix = {
        **parent,
        "id": "01a1ffff-0000-7000-8000-000000000002",
        "status": "queued",
        "parent_job_id": parent["id"],
        "base_branch": "hv/x",
    }
    q = dl.Question(
        "escalation",
        parent["id"],
        "escalation:fix_in_progress:person",
        "decision_pending",
        NOW - 100,
        outcome={"question": "x y"},
    )
    cfg = dl.config({"HIVE_DECISION_LOGIC": "on", "HIVE_DECISION_HUMAN": "jperlow"})
    verdict = dl.deterministic(q, dl.build_facts([parent, fix], []), now=NOW, cfg=cfg)
    assert verdict is None or verdict.rule != "superseded"
    stranger = {
        **fix,
        "parent_job_id": None,
        "id": "01a1ffff-0000-7000-8000-000000000003",
        "base_branch": "main",
        "head_sha": "c" * 40,
    }
    verdict = dl.deterministic(
        dl.Question("disposition", parent["id"], "unknown", "ask_human", NOW - 100),
        dl.build_facts([parent, stranger], []),
        now=NOW,
        cfg=cfg,
    )
    assert verdict.rule == "superseded", "a genuinely newer row of the branch still supersedes"


# low: the ladder history survives the decisions prune --------------------------------------------------------------


class FakeClient:
    actor_urn = "urn:test"

    def __init__(self):
        self.reviews = []

    def submit_review(self, job_id, route, reason, *, expected_head=None):
        assert expected_head == HEAD
        self.reviews.append((job_id, route))
        return {"ok": True, "review_job_id": "review-child", "review_head_sha": expected_head}


def _store(path, rows):
    async def go():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            for r in rows:
                await conn.execute(
                    "INSERT INTO lifecycle (job_id, state, entered_at, target_branch, review_rounds, triage_class, inputs_json, updated_at) "
                    "VALUES (?, ?, ?, ?, ?, 'unknown', ?, ?)",
                    (
                        r["job_id"],
                        r["state"],
                        r["entered_at"],
                        r["target_branch"],
                        r["review_rounds"],
                        json.dumps({k: v for k, v in r.items() if k not in ("job_id", "state", "entered_at")}),
                        NOW,
                    ),
                )
                await conn.execute(
                    "INSERT INTO lifecycle_repo (job_id, repo, updated_at) VALUES (?, ?, ?)",
                    (r["job_id"], r["repo"], NOW),
                )
            await conn.execute(
                "INSERT OR REPLACE INTO loop_control (loop, mode, actions_per_hour, actions_in_window, updated_at) VALUES ('escalation', 'live', 50, 0, 0)"
            )
            await conn.commit()

    asyncio.run(go())


def _tick(path, now, client=None):
    async def go():
        async with runner.sqlite_connection(path) as conn:
            rows = await runner.lifecycle_rows(conn)
            entries, _ = await escalation.decide(conn, rows, now=now, bus=None, git_proof=None)
            await conn.commit()
            if client is not None:
                await runner.execute_live(conn, "escalation", entries, rows, client=client, now=now)
            else:
                await runner.record_decisions(conn, "escalation", entries, now=now)
            await conn.commit()
            return entries

    return asyncio.run(go())


@pytest.fixture
def live(monkeypatch):
    monkeypatch.setenv("HIVE_CP_ESCALATION", "on")
    monkeypatch.setenv("HIVE_CP_ACTOR_URN", "urn:test")
    monkeypatch.setenv(
        "HIVE_CP_LIVE_ACTIONS_ESCALATION", "submit_review,reroute_review,fix_round_same_branch,request_refresh"
    )
    escalation.register_handlers()

    async def fake_picker(conn, now):
        return picker(*ROUTES)

    monkeypatch.setattr(escalation, "_picker", fake_picker)


def test_pruned_decisions_do_not_re_fire_a_rung_or_re_ask(tmp_path, live):
    """A row stuck past the decisions retention (7 d) lost its history: rung 1 fired again and the person was re-asked."""
    path = str(tmp_path / "cp.db")
    _store(path, [row(age_h=167)])
    client = FakeClient()
    _tick(path, NOW, client)
    assert len(client.reviews) == 1
    _tick(path, NOW + 120, FakeClient())  # the next tick folds the executed rung into the ledger
    conn = sqlite3.connect(path)
    conn.execute("DELETE FROM decisions")  # the retention prune, 8 days later
    conn.commit()
    conn.close()
    later = FakeClient()
    entries = _tick(path, NOW + 8 * 86400.0, later)
    assert not [e for e in entries if e["rule"] == "escalation:waiting_for_review:r1"], "rung 1 must not repeat"
    assert [r[1] for r in later.reviews] == ["minimax-m3"], "the ladder goes on to rung 2, another family"


def test_the_ledger_forgets_a_row_that_entered_a_new_state(tmp_path, live):
    path = str(tmp_path / "cp.db")
    _store(path, [row(age_h=167)])
    _tick(path, NOW, FakeClient())
    _tick(path, NOW + 120, FakeClient())
    conn = sqlite3.connect(path)
    conn.execute("DELETE FROM decisions")
    conn.execute("UPDATE lifecycle SET entered_at = ? WHERE job_id = '01a1c000-0001'", (NOW + 100,))
    conn.commit()
    conn.close()
    client = FakeClient()
    _tick(path, NOW + 100 + 4 * H, client)
    assert len(client.reviews) == 1, "a new phase starts again at rung 1"


# low: the policy is validated, loudly ------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "mutate,fragment",
    [
        (lambda p: p["classes"]["waiting_for_review"].update(states=["awaiting_reviw"]), "unknown state"),
        (
            lambda p: p["classes"]["ready_to_merge"]["rungs"][0]["options"][0].update(when=["conflic"]),
            "unknown blocker",
        ),
        (
            lambda p: p["classes"]["review_again"]["rungs"][0]["options"][0].update(params={"fresh_famly": True}),
            "unknown param",
        ),
        (lambda p: p["caps"].update(per_tik=3), "unknown cap"),
        (lambda p: p["classes"]["fix_in_progress"].update(triage_class="code_chnge"), "unknown triage class"),
    ],
)
def test_a_typo_in_the_policy_fails_loudly_and_falls_back_to_the_defaults(
    tmp_path, monkeypatch, caplog, mutate, fragment
):
    raw = json.loads(json.dumps(escalation.DEFAULT_POLICY))
    mutate(raw)
    with pytest.raises(escalation.PolicyError, match=fragment):
        escalation.parse_policy(raw)
    path = tmp_path / "policy.json"
    path.write_text(json.dumps(raw))
    monkeypatch.setenv("HIVE_CP_ESCALATION_POLICY", str(path))
    with caplog.at_level("ERROR"):
        policy, error = escalation.load_policy()
    assert fragment in error and policy.class_of_state("awaiting_review") is not None
    assert any("policy" in r.message.lower() for r in caplog.records if r.levelname == "ERROR")


def test_an_invalid_policy_raises_an_alert_and_a_valid_one_clears_it(tmp_path, monkeypatch):
    path = str(tmp_path / "cp.db")

    async def go():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.execute(
                "INSERT OR REPLACE INTO loop_control (loop, mode, actions_per_hour, actions_in_window, updated_at) "
                "VALUES ('escalation', 'dry_run', 10, 0, 0)"
            )
            await conn.commit()
            bad = json.loads(json.dumps(escalation.DEFAULT_POLICY))
            bad["classes"]["waiting_for_review"]["states"] = ["awaiting_reviw"]
            p = tmp_path / "bad.json"
            p.write_text(json.dumps(bad))
            monkeypatch.setenv("HIVE_CP_ESCALATION_POLICY", str(p))
            rows = [row(age_h=1)]
            entries, _ = await escalation.decide(conn, rows, now=NOW, bus=None)
            await runner.record_decisions(conn, "escalation", entries, now=NOW)
            await conn.commit()
            return await alerts.escalation_policy_alerts(conn, now=NOW + 60)

    found = asyncio.run(go())
    assert [a["kind"] for a in found] == ["escalation_policy_invalid"] and found[0]["severity"] == "high"
    assert "escalation_policy_invalid" in alerts.KINDS


# ---------------------------------------------------------------------------
# mutants of this review's fixes: each is broken on purpose and a property must notice
# ---------------------------------------------------------------------------

import importlib.util  # noqa: E402
import shutil  # noqa: E402
import sys  # noqa: E402
from pathlib import Path  # noqa: E402


def review_properties(mod) -> dict[str, bool]:
    person = Sim([row(age_h=4)], mod=mod)
    person.run(30)
    hourly = Counter(int(t // H) for t, _, _ in person.calls)
    walk = Sim([row(age_h=167)], mode="dry_run", mod=mod)
    walk.run(6)
    hist = mod.fold_history(walk.decisions, {"01a1c000-0001": NOW - 167 * H})["01a1c000-0001"]
    return {
        "a failing action reaches the person": bool(person.questions),
        "one call an hour": bool(hourly) and max(hourly.values()) <= 1,
        "dry_run walks the ladder": [rule.rsplit(":", 1)[1] for _, _, rule in walk.sim_records]
        == ["r1", "r2", "person"],
        "simulated attempts stay out of the live ladder": not hist.for_mode("on").executed,
        "a persistent gate counts": mod._counts_against_rung("action_not_allowed:submit_review"),
        "a transient gate does not": not mod._counts_against_rung("budget_exhausted"),
        "retry is longer than the dedupe window": mod.retry_s(mod.load_policy()[0]) > loops.WINDOW_SECONDS,
    }


REVIEW_MUTANTS = {
    "failures never count": ("        elif failed or _counts_against_rung(refusal):", "        elif False:"),
    "no retry spacing": ("if failed_at and ctx.now - failed_at < retry:", "if False:"),
    "dry_run keeps no simulation": (
        "        if mode_ == MODE_ON:\n            return self",
        "        if True:\n            return self",
    ),
    "simulation leaks into the live ladder": (
        "        if mode_ == MODE_ON:\n            return self",
        "        if False:\n            return self",
    ),
    "every gate counts": ("return bool(text) and not text.startswith(TRANSIENT_REFUSALS)", "return bool(text)"),
    "no gate counts": ("return bool(text) and not text.startswith(TRANSIENT_REFUSALS)", "return False"),
    "retry inside the dedupe window": (
        'return max(float(policy.caps.get("retry_s", 0.0)), WINDOW_SECONDS + 60.0)',
        "return 60.0",
    ),
}


def test_the_real_module_keeps_the_review_properties():
    assert [name for name, ok in review_properties(escalation).items() if not ok] == []


@pytest.mark.parametrize("name", sorted(REVIEW_MUTANTS))
def test_a_broken_fix_is_noticed(name, tmp_path):
    old, new = REVIEW_MUTANTS[name]
    source = Path(escalation.__file__).read_text(encoding="utf-8")
    assert old in source, f"the mutation {name!r} no longer applies: update the table"
    mutant = tmp_path / "escalation_mutant.py"
    mutant.write_text(source.replace(old, new, 1), encoding="utf-8")
    shutil.copy(escalation.DEFAULT_POLICY_PATH, tmp_path / escalation.DEFAULT_POLICY_PATH.name)
    module_name = f"escalation_review_mutant_{abs(hash(name))}"
    spec = importlib.util.spec_from_file_location(module_name, mutant)
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    broken = [key for key, ok in review_properties(module).items() if not ok]
    assert broken, f"mutant {name!r} survived: no property noticed it"


def test_the_strong_floor_mutant_is_noticed(monkeypatch, tmp_path):
    """The floor is in the pick: remove it and a 0.5-strength route is offered for a strong-only rung."""
    from hive.cp import routes as cp_routes

    routes = [cp_routes.route_from_roster(e, price_for=lambda m: None) for e in ROSTER[:1]]

    async def built(conn, now):
        return routes, True

    monkeypatch.setattr(closure_sweep, "ledger_routes", built)
    source = Path(escalation.__file__).read_text(encoding="utf-8")
    old = "min_strength = max(float(min_strength or 0.0), float(strong_min or 0.0)) or None"
    assert old in source
    mutant = tmp_path / "escalation_floor_mutant.py"
    mutant.write_text(source.replace(old, "pass"), encoding="utf-8")
    shutil.copy(escalation.DEFAULT_POLICY_PATH, tmp_path / escalation.DEFAULT_POLICY_PATH.name)
    spec = importlib.util.spec_from_file_location("escalation_floor_mutant", mutant)
    module = importlib.util.module_from_spec(spec)
    sys.modules["escalation_floor_mutant"] = module
    spec.loader.exec_module(module)
    broken = asyncio.run(module._picker(None, NOW))(row(), strong_only=True, strong_min=0.8)
    honest = asyncio.run(escalation._picker(None, NOW))(row(), strong_only=True, strong_min=0.8)
    assert honest is None and broken is not None
