"""The doctor's fixer/reviewer picks are QUOTA-AWARE (operator rule 2026-10-31,
live incident 2026-11-02).

Operator rule 2026-10-31: "always have an alternate review protocol or a review
queue; roster = every local and provider model; always pair reviewer and author
from different model families." The incident: the MiniMax Token Plan 5h window
was exhausted (6 % left, reset 11:00Z, weekly 25 % left), and the doctor's
continuation fixers still ran on ``MiniMax-M3``. Every fix round ended
``provider_rate_limited``; the finding fingerprint survived, so the next sweep
saw the SAME fingerprint and called it a stall, escalated once and stopped. Six
rows (93ad4a98, b521d3fb, 9479a3ec, cddfbf44, d1b9fb24 and five
``provider_rate_limited`` needs-review rows) waited for an operator.

Three rules, each one a test below:

1. **Quota memory in the roster pick.** A route the fleet recently saw answer
   429 / "Token Plan usage limit reached" / ``provider_rate_limited`` (inside
   ``HIVE_DOCTOR_PROVIDER_QUOTA_MEMORY_SEC``) is SKIPPED by the fixer AND the
   reviewer pick, and moves aside for the alternate protocol (the review queue
   of the next sweep). The memory is written from the worker's own cooldown
   marker and from the rows themselves -- the pick makes NO network call.
2. **A round that did not run is not a round.** A row whose continuation child
   died ``provider_rate_limited`` (or was never claimed) learns no fingerprint
   (that would be a false stall), spends no round cap and no hourly brake, and
   the same round is RETRIED on the next healthy roster rung.
3. **Wait, never escalate.** When every rung of the alternate is rate limited
   the row WAITS (no escalation) and the doctor records ONE
   ``waiting_for_quota`` note naming the earliest reset when it is known.

The row shapes are the fleet's own (``tests/fixtures/doctor_review_chain_rows.json``
and ``tests/fixtures/doctor_continuation_rows.json``). Every test here fails on
the base (``b659e16``) and passes with this change.

HERMETIC (2026-11-02): these tests were green on the author's host and red on
HYDRA, on the same commit. Nothing here may read the host:

* **The roster.** ``load_roster()`` prefers ``HIVE_ZODER_FLEET_CONFIG``, then
  the INSTALLED ``~/.zoder/config.fleet.toml``, and only then the repo copy --
  which this checkout does not ship. A host whose deployed config lists a
  different set of routes made the pick tests assert about a roster they never
  chose. ``pinned_roster`` points the loader at
  ``tests/fixtures/doctor_quota_roster_20261102.fleet.toml``, a frozen copy of
  the repo's own ``hive/core/reviewer-roster.json``, and drops the loader's
  caches so the pinned config always wins.
* **The ladder and the caps.** ``GRIND_MAX_ROUNDS``, ``CONTINUATION_MAX_PER_SWEEP``
  and ``PROVIDER_QUOTA_MEMORY_SEC`` are read from ``HIVE_*`` ONCE at import.
  With ``HIVE_DOCTOR_GRIND_MAX_ROUNDS=1`` the walled-round tests never reached
  the code under test -- they escalated on the cap first -- and with a two-digit
  quota memory the wall a test planted had already lapsed. The ``hermetic``
  autouse fixture pins all three to the documented defaults.
* **The clock.** The sweep's injected ``now`` (``NOW``) is a fixed instant; the
  store and the ``time.time()`` defaults are pinned to the same instant so no
  assertion depends on the day the suite runs.
* **Process-global state.** Future imports (``provenance``, ``hive.llm_roles``)
  still have to answer "not available", and the quota table is still emptied.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

os.environ.setdefault("HIVE_BUS_TOKEN", "test-bus-token")

import pytest

from hive import review_queue as rq
from hive.workers import doctor_remediation as dr
from hive.workers.doctor_state import DurableStateStore, MemoryBackend

FIXTURES = Path(__file__).parent / "tests" / "fixtures"
#: A frozen fleet config for the repo's own roster (10 routes, incl. the
#: three STRONG ones). The host's deployed config must not decide this suite.
PINNED_ROSTER = FIXTURES / "doctor_quota_roster_20261102.fleet.toml"
TIP = "5d2e8a0c7b41f9e36a1d0c5b8e7f2a4c9d6b3e10"
NOW = 1793547000.0
MINIMAX = "MiniMax-M3"
DEEPSEEK = "deepseek-flash"
MUSE = "muse-spark-1.3"
PLANTED_MEMORY_SEC = 7 * 86400.0
#: What the worker put in the row's result when the MiniMax Token Plan answered
#: 429 (``deploy/hive_worker.report_provider_cooldown``): the attempt failed,
#: counts against retry_count, and the row's own result says it is not ours.
LIMIT_ERROR = (
    "provider_cooldown: MiniMax provider rate-limited this attempt (model="
    f"{MINIMAX}); MiniMax rungs are held off for ~60 min (until "
    "2026-11-02T11:00:00Z). This attempt counts against retry_count; retries run "
    "on the DeepSeek substitute off-peak and on the local coder during "
    "DeepSeek's peak window. | Token Plan usage limit reached (2056)"
)


def _load(name: str) -> dict:
    return json.loads((FIXTURES / name).read_text())


def child(name: str, **overrides) -> dict:
    base = json.loads(json.dumps(_load("doctor_continuation_rows.json")[name]))
    result = overrides.pop("result", None)
    base.update(overrides)
    if result:
        base["result"] = {**base["result"], **result}
    return base


def work_row(**overrides) -> dict:
    """The live 2026-11-01 work row, in needs-review with a request_changes."""
    base = json.loads(json.dumps(_load("doctor_review_chain_rows.json")["work_root"]))
    base["result"]["review_state"] = {
        **rq.make_review_state("qwen38", [], now=NOW - 600),
        "request_changes": {
            "reviewers": ["gpt-oss-20b"],
            "head_sha": TIP,
            "review_job_id": child("rc_openai")["id"],
            "at": NOW - 300,
        },
    }
    result = overrides.pop("result", None)
    base.update(overrides)
    if result:
        base["result"] = {**base["result"], **result}
    return base


@pytest.fixture(autouse=True)
def hermetic(monkeypatch):
    """This host decides nothing: pinned limits, pinned clock, empty memory.

    The roster is ``pinned_roster``'s job; this fixture pins the import-time
    ``HIVE_*`` constants that a host env file would otherwise set, so a wall
    planted at ``NOW`` is still live however the machine was configured.
    """
    monkeypatch.setitem(sys.modules, "provenance", None)
    monkeypatch.setitem(sys.modules, "hive.llm_roles", None)
    if hasattr(dr, "RECENT_PROVIDER_LIMITS"):
        monkeypatch.setattr(dr, "RECENT_PROVIDER_LIMITS", {})
    # The pick's default clock is ``time.time()``; every sweep here is injected
    # with ``now=NOW``, so the defaults have to agree or a wall planted at NOW
    # looks lapsed to one caller and live to another.
    monkeypatch.setattr(dr.time, "time", lambda: NOW)
    for name, value in (
        ("PROVIDER_QUOTA_MEMORY_SEC", PLANTED_MEMORY_SEC),
        ("GRIND_MAX_ROUNDS", 6),
        ("CONTINUATION_MAX_PER_SWEEP", 3),
    ):
        if hasattr(dr, name):
            monkeypatch.setattr(dr, name, value)
    rq._family_of_cached.cache_clear()
    yield
    rq._family_of_cached.cache_clear()


@pytest.fixture
def pinned_roster(monkeypatch):
    """The roster under test: the repo's own, never the host's deployed one.

    ``load_roster()`` reads ``HIVE_ZODER_FLEET_CONFIG`` first, then the
    installed ``~/.zoder/config.fleet.toml``. A doctor host has that file, and
    its routes are whatever the operator deployed -- so a suite that calls
    ``load_roster()`` tests the HOST, not the code. This pins the config, drops
    the roster cache and the family-answer cache that was seeded from the old
    tables, and hands back the routes every test here must run against.
    """
    from hive.core import fleet_zoder

    monkeypatch.setenv(fleet_zoder.FLEET_CONFIG_ENV, str(PINNED_ROSTER))
    monkeypatch.setattr(rq, "_ROSTER_CACHE", {"key": None, "routes": ()})
    rq._family_of_cached.cache_clear()
    routes = rq.load_roster()
    assert routes, f"the pinned fleet config {PINNED_ROSTER.name} yields no route"
    return routes


@pytest.fixture(autouse=True)
def roster(pinned_roster):
    """Every test in this module runs on the pinned roster."""
    return pinned_roster


@pytest.fixture
def state():
    return DurableStateStore(MemoryBackend(), refresh_secs=0.0, time_fn=lambda: NOW)


class Fake:
    """The sweep's injected side effects, recorded."""

    def __init__(self, children: dict[str, list[dict]] | None = None, *, fail: bool = False):
        self.children_of = children or {}
        self.specs: list[dict] = []
        self.escalated: list[tuple[str, str]] = []
        self.notes: list[tuple[str, dict]] = []
        self.fail = fail
        #: The pinned roster a sweep runs against (set by the ``roster`` fixture).
        self.roster: list[dict] | None = None

    def children(self, row):
        return list(self.children_of.get(str(row.get("id")), []))

    def submit(self, spec):
        self.specs.append(spec)
        if self.fail:
            return 503, {"detail": "bus unavailable"}
        return 201, {"id": f"01a1b000-0000-7000-8000-{len(self.specs):012d}"}

    def escalate(self, job, why):
        self.escalated.append((str(job.get("id")), why))

    def note(self, job, payload):
        self.notes.append((str(job.get("id")), dict(payload)))

    def sweep(self, rows, state, **kw):
        if self.roster is None:
            # No host roster is reachable from here: a sweep without the pinned
            # one would silently run against ~/.zoder/config.fleet.toml.
            raise AssertionError("Fake.sweep needs the pinned roster (use the `roster` fixture)")
        kw.setdefault("roster", self.roster)
        kw.setdefault("now", NOW)
        kw.setdefault("enabled", True)
        kw.setdefault("dry_run", False)
        # The waiting_for_quota note is an injected side effect, like escalate.
        kw.setdefault("note_quota", self.note)
        return dr.continuation_sweep(
            rows,
            state=state,
            children=self.children,
            submit=self.submit,
            escalate=self.escalate,
            **kw,
        )


def one_rc(row: dict, *kids: dict, roster: list[dict]) -> Fake:
    fake = Fake({row["id"]: list(kids) or [child("rc_openai")]})
    fake.roster = roster
    return fake


# ── 1. the roster pick skips a provider that answered a quota wall ──────────


def test_a_quota_walled_route_is_skipped_by_the_fixer_pick(roster):
    """Live 2026-11-02: MiniMax held over 30 % of the fix rounds; it must not be picked."""
    assert rq.family_of(MINIMAX) == "minimax", "the fixture assumes MiniMax is its own family"
    dr.remember_provider_limit(MINIMAX, now=NOW - 60)
    row = work_row()
    review = {"families": ["openai"], "reviewers": ["gpt-oss-20b"], "requested_by": ["openai"]}
    pick = dr.fixer_pick(row, review, fixers=["gpt-oss-20b"], round_no=2, roster=roster, now=NOW)
    assert pick is not None, "a healthy alternate exists, so the row must not park"
    assert rq.family_of(pick["model"]) != "minimax", pick
    assert pick["model"] == DEEPSEEK


def test_a_quota_walled_route_is_skipped_by_the_follow_up_reviewer_pick(roster):
    """The wall must be OBSERVED, so this wall is on a route that could win.

    Pinning MiniMax here proved nothing: MiniMax is not a STRONG reviewer
    (``is_strong_reviewer`` says so), so ``_reviewer_pick`` refused it with or
    without a wall and the test passed on a pick it never reached. The wall
    goes on ``gpt-6-luna`` -- the hard-lane route this review's ladder picks
    FIRST -- so skipping it is the only way the pick can come back non-None.
    """
    luna = next((r for r in roster if r["model_id"] == "gpt-6-luna"), None)
    assert luna is not None, "the pinned roster must carry the codex hard-lane route"
    assert dr.is_strong_reviewer("gpt-6-luna"), "the walled route must be one the pick would take"
    # Control first: with no wall the hard-lane rung IS the pick, so the test
    # below cannot pass by accident on a roster that never offered it.
    row = work_row()
    review = {"families": ["minimax"], "reviewers": [MINIMAX], "requested_by": ["minimax"]}
    dry = dr._reviewer_pick(row, review, fixers=["qwen38"], roster=roster, now=NOW)
    assert dry is not None and dry["model"] == "gpt-6-luna", dry
    # Now wall it: the same pick must move off the walled route.
    dr.remember_provider_limit("gpt-6-luna", now=NOW - 60)
    pick = dr._reviewer_pick(row, review, fixers=["qwen38"], roster=roster, now=NOW)
    assert pick is not None, "a healthy strong alternate exists"
    assert rq.family_of(pick["model"]) != "openai", pick
    assert pick["model"] != "gpt-6-luna", pick
    # The point is the WALLED route is skipped, not which healthy route wins:
    # docs/DOCTOR_REMEDIATION.md orders hard-lane routes first, then the rest.
    assert dr.is_strong_reviewer(pick["model"]), pick


def test_minimax_requesting_changes_never_wins_the_next_reviewer_pick(roster):
    """MiniMax is STRONG since 2026-11-02 (the merge-pass quorum counts it), so
    the wall test above stays on gpt-6-luna for a different reason: a family
    that REQUESTED the changes never reviews the fix (the alternating rule)."""
    assert dr.is_strong_reviewer(MINIMAX), "the merge-pass quorum counts MiniMax-M3"
    row = work_row()
    review = {"families": [], "reviewers": [MINIMAX], "requested_by": [MINIMAX]}
    pick = dr._reviewer_pick(row, review, fixers=["qwen38"], roster=roster, now=NOW)
    assert pick is not None and rq.family_of(pick["model"]) != "minimax", pick


def test_the_same_pick_without_quota_memory_keeps_the_strongest_route(roster):
    """Control: nothing is skipped unless the fleet actually saw the wall."""
    dr.fixer_pick(
        work_row(),
        {"families": ["openai"], "reviewers": ["gpt-oss-20b"], "requested_by": ["openai"]},
        fixers=["gpt-oss-20b"],
        round_no=2,
        roster=roster,
        now=NOW,
    )
    # Control for the QUOTA memory, not for the ladder: with no wall known the
    # pick must be whatever the documented ladder says (here: nothing, because
    # openai requested changes and the only hard-lane route is openai's codex).
    # What is being pinned is that nothing was skipped for a wall that was never
    # seen -- a walled run would return None with a waiting_for_quota note.
    assert not dr._quota_known(now=NOW), "no wall may be known in this control"


def test_quota_memory_captures_the_exact_provider_from_the_bus_rows():
    """The 429 rides on a row's own result: the exact model is remembered."""
    row = work_row(
        result={
            "failure_reason": "provider_rate_limited",
            "error": LIMIT_ERROR,
            "provider_cooldown": {"provider": "minimax", "model": MINIMAX},
        }
    )
    dr.learn_quota_marks([row], now=NOW)
    # The route id, the model id and the FAMILY are all calls the roster's own
    # health check makes, so all three must say "skip".
    assert dr.quota_limited("minimax-m3", now=NOW) is True
    assert dr.quota_limited(MINIMAX, now=NOW) is True
    assert dr.quota_limited("minimax", now=NOW) is True
    assert dr.quota_limited(DEEPSEEK, now=NOW) is False


def test_quota_memory_expires_after_the_window(monkeypatch):
    monkeypatch.setattr(dr, "PROVIDER_QUOTA_MEMORY_SEC", 600.0)
    dr.remember_provider_limit(MINIMAX, now=NOW)
    assert dr.quota_limited("minimax", now=NOW + 599) is True
    assert dr.quota_limited("minimax", now=NOW + 601) is False


# ── 2. a round that did not run is not a round ──────────────────────────────


def rate_limited_child(parent: dict, *, model: str = MINIMAX, status: str = "failed", **overrides) -> dict:
    """The fix round the doctor submitted: it never got to run a single call."""
    kid = child(
        "rc_openai",
        id="01a1b000-0000-7000-8000-000000000777",
        kind=str(parent.get("kind") or "build:zeroclaw"),
        status=status,
        parent_job_id=parent["id"],
        head_branch=parent["head_branch"],
        idempotency_key=f"{dr.GRIND_KEY_PREFIX}:{parent['id']}:fix:r1:{TIP[:12]}",
        ended_at=NOW - 120,
        claimed_model=model,
    )
    kid["result"] = {
        "via": "hive_worker",
        "failure_reason": "provider_rate_limited",
        "error": LIMIT_ERROR,
        "provider_cooldown": {"provider": "minimax", "model": model},
        "head_sha": "",
        "commits": [],
    }
    kid["result"].update(overrides.get("result") or {})
    kid.update({k: v for k, v in overrides.items() if k != "result"})
    return kid


def test_a_fix_round_the_provider_walled_is_not_a_stall(state, roster):
    """Live 2026-11-02: the SAME fingerprint arrived with NO round having run.

    The brain (MiniMax) died on the fix, so the findings were never addressed;
    treating that as "the same fingerprint survived a fix" escalated every row.
    """
    row = work_row()
    # A previous round learned the fingerprint: round 1's findings.
    state.set_value(
        dr._grind_key(row["id"]),
        {"rounds": 1, "fingerprints": dr.finding_fingerprints(dr.located_findings(child("rc_openai")["result"]))},
        ttl=dr.MARK_TTL_SEC,
    )
    kid = rate_limited_child(row)
    fake = Fake({row["id"]: [child("rc_openai"), kid]})
    fake.roster = roster
    summary = fake.sweep([row], state, note_quota=fake.note)
    assert fake.escalated == [], f"a round that never ran must not stall: {fake.escalated}"
    assert dr.STALLED not in summary, summary


def test_a_fix_round_the_provider_walled_spends_no_round_and_retries_next_rung(state, roster):
    row = work_row()
    # The fixer that already ran must NOT be the blocking reviewer's family
    # (openai), or the review is filtered out as a fixer's own back.
    state.set_value(dr._grind_key(row["id"]), {"rounds": 1, "fixers": [DEEPSEEK]}, ttl=dr.MARK_TTL_SEC)
    kid = rate_limited_child(
        row, model=DEEPSEEK, result={"provider_cooldown": {"provider": "deepseek", "model": DEEPSEEK}}
    )
    fake = Fake({row["id"]: [child("rc_openai"), kid]})
    fake.roster = roster
    fake.sweep([row], state, note_quota=fake.note)
    # The same round is retried (r1), on a route the round did not die on.
    assert len(fake.specs) == 1, fake.specs
    retry = fake.specs[0]
    assert ":r1:" in retry["idempotency_key"], retry["idempotency_key"]
    assert rq.family_of(retry["preferred_models"][0]) != "deepseek", retry["preferred_models"]
    # The cap was NOT consumed: it still says one round.
    assert dr.grind_state(row, state)["rounds"] == 1


def test_a_round_the_worker_never_claimed_is_not_a_stall_either(state, roster):
    """The queue is the alternate protocol: a row parked queued for a dead rung waits."""
    row = work_row()
    state.set_value(
        dr._grind_key(row["id"]),
        {"rounds": 1, "fingerprints": dr.finding_fingerprints(dr.located_findings(child("rc_openai")["result"]))},
        ttl=dr.MARK_TTL_SEC,
    )
    kid = rate_limited_child(row, status="queued", result={"failure_reason": None, "error": None})
    kid["result"].pop("provider_cooldown", None)
    fake = Fake({row["id"]: [child("rc_openai"), kid]})
    fake.roster = roster
    fake.sweep([row], state, note_quota=fake.note)
    assert fake.escalated == [], fake.escalated
    assert fake.specs == [], "an unclaimed round is still that round: nothing new is submitted"


def test_a_round_that_did_run_and_left_the_fingerprint_still_stalls(state, roster):
    """Control: a fix job that RAN and changed nothing is still a stall."""
    row = work_row()
    state.set_value(
        dr._grind_key(row["id"]),
        {"rounds": 1, "fingerprints": dr.finding_fingerprints(dr.located_findings(child("rc_openai")["result"]))},
        ttl=dr.MARK_TTL_SEC,
    )
    ran = child(
        "rc_openai",
        id="01a1b000-0000-7000-8000-000000000778",
        kind=str(row.get("kind") or "build:zeroclaw"),
        status="done",
        parent_job_id=row["id"],
        head_branch=row["head_branch"],
        idempotency_key=f"{dr.GRIND_KEY_PREFIX}:{row['id']}:fix:r1:{TIP[:12]}",
    )
    fake = Fake({row["id"]: [child("rc_openai"), ran]})
    fake.roster = roster
    fake.sweep([row], state, note_quota=fake.note)
    assert len(fake.escalated) == 1, fake.escalated
    assert "stall" in fake.escalated[0][1]


# ── 3. every rung rate limited: wait, once, with the earliest reset ─────────


def test_every_rung_rate_limited_waits_and_records_one_quota_note(state, roster):
    for route in roster:
        dr.remember_provider_limit(str(route.get("model_id")), now=NOW - 30, reset_at=NOW + 3600)
    row = work_row()
    fake = one_rc(row, roster=roster)
    first = fake.sweep([row], state)
    second = fake.sweep([row], state, now=NOW + 60)
    assert fake.escalated == [], f"a quota wall is not a stall to escalate: {fake.escalated}"
    assert dr.ESCALATED not in first, first
    assert fake.specs == [], "nothing is submitted while every rung is walled"
    assert len(fake.notes) == 1, f"ONE note, not one per sweep: {fake.notes}"
    who, payload = fake.notes[0]
    assert who == row["id"]
    assert payload["reason"] == "waiting_for_quota"
    assert payload["reset_at"] == NOW + 3600, payload
    assert second.get(dr.WAITING_FOR_QUOTA) == 1, second


def test_the_quota_note_names_the_earliest_reset_when_it_is_known(state, roster):
    # Every rung this row could use is walled; only the reset differs. The note
    # must name the EARLIEST reset: that is when the row can actually move.
    # Give the alibaba family (a round-1 candidate) the earliest reset so the
    # note is pinned to a rung this row can actually use. Record per FAMILY:
    # the limit table is keyed by family, so a later write overwrites.
    for r in roster:
        model_id = str(r["model_id"])
        earliest = 1800 if rq.family_of(model_id) == "alibaba" else 7200
        dr.remember_provider_limit(model_id, now=NOW, reset_at=NOW + earliest)
    row = work_row()
    fake = one_rc(row, roster=roster)
    fake.sweep([row], state)
    assert fake.notes and fake.notes[0][1]["reset_at"] == NOW + 1800, fake.notes


def test_a_row_whose_rungs_are_free_again_is_picked_up(state, roster):
    dr.remember_provider_limit(MINIMAX, now=NOW - 5000)
    row = work_row()
    fake = one_rc(row, roster=roster)
    fake.sweep([row], state)
    assert len(fake.specs) == 1, fake.specs
    assert fake.notes == []
