"""The lifetime cap must not exhaust a HEALTHY head, and its place in the gate is pinned (sixth review, 2026-11-13).

``infra_failures`` counted every infrastructure failure a head ever had, including those from before its successful
measurements: a head with one transient fault per target move and a green measurement after each was exhausted at the
6th fault (5 h into a 48 h simulation, then ``ask_human`` for the rest).  Only failures finished AFTER the head's
newest measurement (any target) count toward the lifetime cap and toward ``MAX_UNATTRIBUTED_INFRA``.  A persistent
fault never produces a measurement, so the storm bound (6) is unchanged.

Gate order, pinned here: knows/row gate -> measured (verified_once) -> open -> moved -> per-key final -> lifetime cap
-> per-target infra (3) -> backoff -> submit.
"""

from __future__ import annotations

import hive.cp.runner  # noqa: F401 - imported first: live_verifier and runner import each other

# isort: split
from hive.cp import live_verifier, verify_ledger

NOW = 1_794_066_000.0
HEAD = "b893d75571c1" + "0" * 28
OTHER = "a" * 40
TIP = "e3c946efa0" + "1" * 30
OLD = "9b4069e5e3" + "2" * 30
HOUR = 3600.0
DAY = 24 * HOUR
MAX = verify_ledger.MAX_INFRA_ATTEMPTS
CAP = verify_ledger.MAX_INFRA_LIFETIME


class FakeBus:
    hosts_ok = True

    def host_rows(self, *, now=0.0):
        return [{"host": "hydra"}, {"host": "cerberus"}]


def _entry(
    child_id,
    *,
    status="failed",
    target="",
    infra=True,
    reason="lost",
    at=NOW - 10 * HOUR,
    head=HEAD,
    repo="fleet-ops",
    policy="1",
    finished=None,
    submitted=None,
):
    return verify_ledger.Entry(
        child_id=child_id,
        repo=repo,
        head_sha=head,
        target_sha=target,
        policy=policy,
        status=status,
        infra=infra,
        failure_reason=reason,
        host="hydra",
        submitted_at=at - 600 if submitted is None else submitted,
        finished_at=at if finished is None else finished,
    )


def _fails(n, *, target="", start=NOW - 40 * HOUR, **kw):
    return [_entry(f"f{target[:2]}{start:.0f}{i}", target=target, at=start + i * HOUR, **kw) for i in range(n)]


def _measured(target=TIP, at=NOW - HOUR, *, tests_head=None, head=HEAD, **kw):
    e = _entry(f"m{at:.0f}", status="measured", infra=False, reason="", target=target, at=at, head=head, **kw)
    if tests_head is not None:
        e = verify_ledger.Entry(**{**e.__dict__, "tests_base": {"passed": 10, "failed": 0}, "tests_head": tests_head})
    return e


def _seen(at, target=TIP, head=OTHER):
    return _entry(f"s{at:.0f}{target[:2]}", status="measured", infra=False, reason="", target=target, at=at, head=head)


def _gate(*entries, target=TIP, now=NOW):
    ledger = verify_ledger.Ledger(entries=list(entries), now=now)
    return live_verifier._ledger_gate(ledger, {"job_id": "r1"}, repo="fleet-ops", head=HEAD, target=target, now=now)


# ---- only the failures after the newest measurement count -------------------------------------------------------


def test_failures_before_the_newest_measurement_do_not_count_toward_the_lifetime_cap():
    before = _fails(CAP, target=OLD, start=NOW - 40 * HOUR)
    rule, _ = _gate(*before, _measured(target=OLD, at=NOW - 20 * HOUR), _seen(NOW - 2 * HOUR))
    assert rule == "", "6 old faults then a green: the head is healthy, the new target is simply unmeasured"


def test_failures_after_the_newest_measurement_do_count():
    after = _fails(CAP, target=OLD, start=NOW - 15 * HOUR)
    rule, facts = _gate(_measured(target=OLD, at=NOW - 20 * HOUR), *after)
    assert rule == "verification_exhausted" and "lifetime" in facts["human"]


def test_a_failure_at_the_same_instant_as_the_measurement_is_not_after_it():
    at = NOW - 10 * HOUR
    same = [_entry(f"x{i}", target=OLD, at=at) for i in range(CAP)]
    assert _gate(*same, _measured(target=OLD, at=at), _seen(NOW - HOUR))[0] == ""


def test_the_newest_measurement_of_the_head_at_any_target_is_the_cutoff():
    """A measurement at another target resets the count; one from another head, repo or policy does not."""
    fails = _fails(CAP, target=OLD, start=NOW - 30 * HOUR)
    other_head = _measured(target=OLD, at=NOW - 5 * HOUR, head=OTHER)
    other_repo = _measured(target=OLD, at=NOW - 5 * HOUR, repo="mnemos")
    other_policy = _measured(target=OLD, at=NOW - 5 * HOUR, policy="2")
    rule, _ = _gate(*fails, other_head, other_repo, other_policy)
    assert rule == "verification_exhausted", "none of those is this head's measurement"
    assert _gate(*fails, _measured(target="7" * 40, at=NOW - 5 * HOUR))[0] == ""


def test_the_untargeted_cap_also_counts_only_failures_after_the_newest_measurement():
    """6 target-less faults, then a green at an old target, then a first sighting of the new one."""
    fails = _fails(verify_ledger.MAX_UNATTRIBUTED_INFRA, start=NOW - 40 * HOUR)
    rule, _ = _gate(*fails, _measured(target=OLD, at=NOW - 20 * HOUR), _seen(NOW - 2 * HOUR))
    assert rule == "", "released by the new target's first sighting; the pre-measurement faults no longer cap it"


def test_a_persistent_untargeted_fault_is_still_capped_at_the_untargeted_bound():
    fails = _fails(verify_ledger.MAX_UNATTRIBUTED_INFRA, start=NOW - 20 * HOUR)
    assert _gate(*fails, _seen(NOW - HOUR))[0] == "verification_exhausted"


# ---- the gate's order -------------------------------------------------------------------------------------------


def test_a_measurement_at_the_current_target_beats_the_lifetime_cap_green_or_red():
    """The ledger answers verified_once before it counts failures: ``measured()`` stays ahead of the cap.

    The faults are AFTER the measurement (so they do count toward the cap) and the measurement is still inside the
    reuse window: only the gate order keeps the head from reading exhausted.
    """
    failures = _fails(CAP, target=OLD, start=NOW - 15 * HOUR)
    for tests_head in ({"passed": 10, "failed": 0}, {"passed": 10, "failed": 3}):
        rule, facts = _gate(*failures, _measured(target=TIP, at=NOW - 20 * HOUR, tests_head=tests_head))
        assert rule == live_verifier.RULE_VERIFIED_ONCE, tests_head
        assert facts["measured_target"] == TIP


def test_an_open_child_comes_before_the_lifetime_cap():
    running = _entry("run", status="open", infra=False, reason="", at=NOW - 60, finished=0.0)
    rule, _ = _gate(*_fails(CAP, target=OLD, start=NOW - 15 * HOUR), running)
    assert rule == live_verifier.RULE_OPEN_LEDGER


def test_a_moved_head_comes_before_the_lifetime_cap():
    moved = _entry(
        "mv", status="measured", infra=False, reason="", target=TIP, at=NOW - HOUR, head=OTHER, repo="fleet-ops"
    )
    moved = verify_ledger.Entry(**{**moved.__dict__, "requested_head": HEAD})
    rule, _ = _gate(*_fails(CAP, target=OLD, start=NOW - 15 * HOUR), moved)
    assert rule == live_verifier.RULE_HEAD_MOVED


def test_a_final_failure_comes_before_the_lifetime_cap():
    final = _entry("fin", infra=False, reason="no_verify_suite", at=NOW - HOUR)
    rule, _ = _gate(*_fails(CAP, target=OLD, start=NOW - 15 * HOUR), final)
    assert rule == live_verifier.RULE_FAILED_FINAL


def test_the_lifetime_cap_comes_before_the_per_target_bound():
    """Six faults of which three are at the current target: the answer is the lifetime one."""
    entries = [*_fails(MAX, target=OLD, start=NOW - 20 * HOUR), *_fails(MAX, target=TIP, start=NOW - 10 * HOUR)]
    rule, facts = _gate(*entries)
    assert rule == "verification_exhausted" and "lifetime" in facts["human"]


def test_the_per_target_bound_still_answers_below_the_lifetime_cap():
    rule, facts = _gate(*_fails(MAX, target=TIP, start=NOW - 10 * HOUR))
    assert rule == "verification_exhausted" and "lifetime" not in facts["human"]


def test_the_lifetime_cap_counts_target_less_failures_released_by_a_new_sighting():
    """3 targeted at the old target + 3 target-less that the new target's first sighting released: still 6."""
    old = _fails(MAX, target=OLD, start=NOW - 30 * HOUR)
    loose = _fails(MAX, start=NOW - 20 * HOUR)
    rule, facts = _gate(*old, *loose, _seen(NOW - 2 * HOUR))
    assert rule == "verification_exhausted" and "lifetime" in facts["human"]


def test_the_lifetime_cap_does_not_count_another_repo():
    """The same head sha in another repo: the ledger knows the head here (one fault) and must count only that one."""
    foreign = _fails(CAP, target=OLD, start=NOW - 15 * HOUR, repo="mnemos")
    own = _entry("own", target=OLD, at=NOW - 3 * HOUR)
    assert _gate(own, *foreign)[0] == ""


# ---- healthy heads in long simulations --------------------------------------------------------------------------


def _simulate_healthy(*, hours: float, move_every: float, flakes_per_target: int = 1, targeted_flakes: bool = False):
    """A healthy head: each new target costs ``flakes_per_target`` transient faults, then a green measurement.

    60 s ticks; children run 300 s.  Returns (exhausted_ticks, submissions, verified_once_after_each_measurement).
    """
    entries: list[verify_ledger.Entry] = []
    pending: list[tuple[float, str, str, bool]] = []  # (finishes_at, child_id, target, will_succeed)
    flakes_left = 0
    exhausted = submissions = 0
    verified_after: list[bool] = []
    probes: list[tuple[float, str]] = []
    target = TIP
    now = NOW
    end = NOW + hours * HOUR
    next_move = NOW
    n_target = 0
    run_s = 300.0
    while now < end:
        if now >= next_move:
            n_target += 1
            target = f"{n_target:040x}"
            entries.append(_seen(now, target=target))  # a sibling head is measured at each new tip
            flakes_left = flakes_per_target
            next_move += move_every
        for done in [p for p in pending if p[0] <= now]:
            pending.remove(done)
            entries = [e for e in entries if e.child_id != done[1]]
            if done[3]:
                entries.append(_measured(target=done[2], at=done[0]))
                entries[-1] = verify_ledger.Entry(**{**entries[-1].__dict__, "child_id": done[1]})
                probes.append((done[0] + 1800.0, done[2]))
            else:
                entries.append(
                    _entry(
                        done[1],
                        at=done[0],
                        finished=done[0],
                        submitted=done[0] - run_s,
                        target=done[2] if targeted_flakes else "",
                    )
                )
        while probes and probes[0][0] <= now:
            _, probe_target = probes.pop(0)
            rule, _ = live_verifier._ledger_gate(
                verify_ledger.Ledger(entries=entries, now=now),
                {"job_id": "r1"},
                repo="fleet-ops",
                head=HEAD,
                target=probe_target,
                now=now,
            )
            verified_after.append(rule == live_verifier.RULE_VERIFIED_ONCE)
        ledger = verify_ledger.Ledger(entries=entries, now=now)
        rule, _ = live_verifier._ledger_gate(
            ledger, {"job_id": "r1"}, repo="fleet-ops", head=HEAD, target=target, now=now
        )
        if rule == "verification_exhausted":
            exhausted += 1
        if not rule:
            submissions += 1
            child = f"sub{submissions}"
            ok = flakes_left <= 0
            if not ok:
                flakes_left -= 1
            pending.append((now + run_s, child, target, ok))
            entries.append(_entry(child, status="open", infra=False, reason="", at=now, submitted=now, finished=0.0))
        now += 60.0
    return exhausted, submissions, verified_after


def test_a_healthy_head_with_a_flake_per_target_move_is_never_exhausted_over_48_hours():
    exhausted, submissions, verified_after = _simulate_healthy(hours=48, move_every=HOUR)
    assert exhausted == 0
    assert verified_after and all(verified_after), "verified_once after every measurement"
    assert submissions >= 2 * 48 - 2, "two children per target: one flake, one green"


def test_the_same_with_a_targeted_flake_per_move():
    exhausted, _, verified_after = _simulate_healthy(hours=48, move_every=HOUR, targeted_flakes=True)
    assert exhausted == 0 and verified_after and all(verified_after)


def test_a_healthy_head_over_14_days_with_the_target_moving_every_2_days():
    exhausted, _, verified_after = _simulate_healthy(hours=14 * 24, move_every=2 * DAY)
    assert exhausted == 0 and verified_after and all(verified_after)


def test_two_flakes_per_target_move_are_still_healthy():
    exhausted, _, verified_after = _simulate_healthy(hours=48, move_every=HOUR, flakes_per_target=2)
    assert exhausted == 0 and all(verified_after)


def test_the_end_state_of_a_healthy_head_is_verified_once():
    """Stop 30 minutes after the last measurement: the ledger answers verified_once."""
    _, _, verified_after = _simulate_healthy(hours=47.4, move_every=HOUR)
    assert verified_after[-1] is True
