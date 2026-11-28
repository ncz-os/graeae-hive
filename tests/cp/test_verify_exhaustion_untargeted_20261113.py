"""Target-less infrastructure failures no longer exhaust a head for ever -- but a persistent fault still ends (2026-11-13).

A failed verify child reports no ``base_sha``, so its ledger entry has no target and ``Ledger.failures`` counted it
against EVERY target tip: three of them (``MAX_INFRA_ATTEMPTS``) made ``verification_exhausted`` permanent -- the
real reason 17 merge_ready rows (14 graeae-hive, 3 mnemos) stayed refused ``suite_unknown`` after their verification
had been tried and failed on build hosts days earlier, while the target moved on under them.

Rules now (review of the first cut, which aged failures out by clock: 24 submissions per head in a 48 h simulation of
a persistent fault, hourly cap 0):

* a target-less infrastructure failure stops counting only on EVIDENCE the target moved after it: the CURRENT target
  first appears in the repo's ledger (an entry naming it, submitted) strictly after the failure -- and no earlier
  entry names it.  (Third review: "a later entry naming another target" missed a head that failed under X when the
  last entry naming X finished before it, and let a long job against an old target release a head on a static one.)
* at most ``MAX_UNATTRIBUTED_INFRA`` (2 * MAX_INFRA_ATTEMPTS) of them per (repo, head, policy), ever: then the head
  is exhausted for good, as before;
* failures that name a target keep exact matching and never age out; final failures stand for ever; ``no_counts`` /
  ``tests_failed`` say something about the head, not the host or the tree, and never age out;
* the hosts of the aged-out failures stay in ``avoid_hosts``.
"""

from __future__ import annotations

import hive.cp.runner  # noqa: F401 - imported first: live_verifier and runner import each other

# isort: split
from hive.cp import live_verifier, verify_ledger

NOW = 1_794_066_000.0
HEAD = "b893d75571c1" + "0" * 28
OTHER_HEAD = "a" * 40
TIP = "e3c946efa0" + "1" * 30
OLD = "9b4069e5e3" + "2" * 30
HOUR = 3600.0
MAX = verify_ledger.MAX_INFRA_ATTEMPTS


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
    host="hydra",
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
        host=host,
        submitted_at=at - 600 if submitted is None else submitted,
        finished_at=at if finished is None else finished,
    )


def _fails(n, *, start=NOW - 20 * HOUR, **kw):
    """``n`` target-less infrastructure failures, an hour apart, oldest first."""
    return [_entry(f"f{i}", at=start + i * HOUR, **kw) for i in range(n)]


def _seen(at=NOW - HOUR, target=TIP, **kw):
    """An entry that NAMES ``target`` (a sibling head's measurement), submitted at ``at``: the target is seen then."""
    kw.setdefault("head", OTHER_HEAD)
    kw.setdefault("finished", at + 600)
    kw.setdefault("submitted", at)
    return _entry("seen", status="measured", infra=False, reason="", target=target, at=at, **kw)


def _row():
    return {
        "job_id": "r1",
        "state": "merge_ready",
        "kind": "build:zeroclaw",
        "repo": "fleet-ops",
        "head_branch": "hv/x-20261107",
        "target_branch": "main",
        "head_sha": HEAD,
        "delivered_head": HEAD,
        "target_sha": TIP,
    }


def _decide(*entries, now=NOW):
    ledger = verify_ledger.Ledger(entries=list(entries), now=now)
    decisions, _ = live_verifier.decide_verifier([_row()], now=now, bus=FakeBus(), ledger=ledger)
    return decisions[0]


def _decide_on(target, *entries, now=NOW):
    ledger = verify_ledger.Ledger(entries=list(entries), now=now)
    row = {**_row(), "target_sha": target}
    return live_verifier.decide_verifier([row], now=now, bus=FakeBus(), ledger=ledger)[0][0]


# ---- the end state: the current target never first appeared after the failures -----------------------------------


def test_no_entry_naming_the_current_target_means_no_evidence():
    assert _decide(*_fails(MAX))["rule"] == "verification_exhausted"


def test_an_entry_naming_the_target_from_before_the_failures_is_a_static_target():
    """The target did not move: it was already seen before the head failed."""
    assert _decide(*_fails(MAX), _seen(at=NOW - 30 * HOUR))["rule"] == "verification_exhausted"


def test_the_current_target_first_appearing_after_them_lets_the_head_try_again():
    out = _decide(*_fails(MAX), _seen(at=NOW - HOUR))
    assert out["action"] == "submit_verification", out["rule"]
    assert out["inputs"]["verify_once"]["attempt"] == 0


def test_an_earlier_sighting_of_the_target_outweighs_a_later_one():
    """'No earlier entry names it': the target was already there when the head failed."""
    out = _decide(*_fails(MAX), _seen(at=NOW - 30 * HOUR), _seen(at=NOW - HOUR))
    assert out["rule"] == "verification_exhausted"


def test_the_failing_hosts_stay_in_avoid_hosts_after_they_age_out():
    out = _decide(*_fails(MAX, host="hydra"), _seen())
    assert out["inputs"]["verify_once"]["avoid_hosts"] == ["hydra"]


def test_a_head_that_failed_under_x_is_verifiable_again_once_the_target_is_y():
    """The review's realistic miss: the last entry naming X finished BEFORE the failures, then the target moved."""
    x, y = "1" * 40, "2" * 40
    failed = _fails(MAX)  # target-less, NOW-20h .. NOW-18h, while the target was X
    last_x = _seen(at=NOW - 30 * HOUR, target=x)
    first_y = _seen(at=NOW - 10 * HOUR, target=y)
    ledger = verify_ledger.Ledger(entries=[*failed, last_x, first_y], now=NOW)
    row = {**_row(), "target_sha": y}
    out = live_verifier.decide_verifier([row], now=NOW, bus=FakeBus(), ledger=ledger)[0][0]
    assert out["action"] == "submit_verification", out["rule"]
    on_x = {**_row(), "target_sha": x}
    out = live_verifier.decide_verifier([on_x], now=NOW, bus=FakeBus(), ledger=ledger)[0][0]
    assert out["rule"] == "verification_exhausted", "still on X, the failures still speak"


def test_a_fix_commit_that_moves_the_target_releases_a_head_that_failed_on_the_bad_tree():
    bad, fixed = "1" * 40, "2" * 40
    entries = [*_fails(MAX), _seen(at=NOW - 25 * HOUR, target=bad), _seen(at=NOW - 2 * HOUR, target=fixed)]
    ledger = verify_ledger.Ledger(entries=entries, now=NOW)
    assert ledger.failures("fleet-ops", HEAD, fixed) == []
    assert len(ledger.failures("fleet-ops", HEAD, bad)) == MAX


def test_a_long_job_against_an_old_target_does_not_release_a_head_on_a_static_one():
    """LOW1: another head's job, submitted against Y BEFORE the failures, finishing AFTER them, is no evidence."""
    x, y = "1" * 40, "2" * 40
    long_y = _seen(at=NOW - 22 * HOUR, target=y, finished=NOW - 17 * HOUR)  # finishes after the last failure
    seen_x = _seen(at=NOW - 30 * HOUR, target=x)
    out = _decide_on(x, *_fails(MAX), seen_x, long_y)
    assert out["rule"] == "verification_exhausted"


def test_an_entry_naming_only_another_target_is_no_evidence():
    assert _decide(*_fails(MAX), _seen(target=OLD))["rule"] == "verification_exhausted"


def test_an_entry_in_another_repo_is_not_evidence():
    assert _decide(*_fails(MAX), _seen(repo="mnemos"))["rule"] == "verification_exhausted"


def test_an_entry_of_another_policy_is_not_evidence():
    assert _decide(*_fails(MAX), _seen(policy="2"))["rule"] == "verification_exhausted"


def test_an_earlier_sighting_in_another_repo_or_policy_does_not_count_as_earlier():
    """Only the repo's own ledger dates the target: a sighting elsewhere must not mask the real first one."""
    noise = [_seen(at=NOW - 30 * HOUR, repo="mnemos"), _seen(at=NOW - 30 * HOUR, policy="2")]
    assert _decide(*_fails(MAX), *noise, _seen(at=NOW - HOUR))["action"] == "submit_verification"


def test_only_a_strictly_later_sighting_counts():
    t = NOW - 20 * HOUR
    failed = [_entry(f"f{i}", at=t) for i in range(MAX)]  # all finished at the same instant
    assert _decide(*failed, _seen(at=t))["rule"] == "verification_exhausted", "the same instant"
    assert _decide(*failed, _seen(at=t - 1))["rule"] == "verification_exhausted", "before it"
    assert _decide(*failed, _seen(at=t + 1))["action"] == "submit_verification"


def test_the_sighting_is_dated_by_its_submission_not_its_finish():
    """LOW1: a sighting submitted before the failure, finished after it, is not later."""
    t = NOW - 20 * HOUR
    failed = [_entry(f"f{i}", at=t) for i in range(MAX)]
    assert _decide(*failed, _seen(at=t - 100, finished=t + 100))["rule"] == "verification_exhausted"


def test_each_failure_ages_out_on_its_own_evidence():
    """The target first appears between the 2nd and the 3rd failure: only the first two are released."""
    failed = _fails(MAX)
    out = _decide(*failed, _seen(at=failed[1].finished_at + 1))
    assert out["action"] == "submit_verification"
    assert out["inputs"]["verify_once"]["attempt"] == 1


def test_an_undated_sighting_cannot_prove_the_target_is_new():
    assert _decide(*_fails(MAX), _seen(at=0.0, finished=0.0, submitted=0.0))["rule"] == "verification_exhausted"


def test_a_future_dated_sighting_is_clamped_to_now():
    """LOW2: an undated failure is 'now'; a sighting stamped in the future must not be later than 'now'."""
    undated = [_entry(f"n{i}", finished=0.0, submitted=0.0) for i in range(MAX)]
    future = _seen(at=NOW + 50 * HOUR)
    assert _decide(*undated, future)["rule"] == "verification_exhausted"


def test_a_future_dated_entry_for_another_head_does_not_release_a_static_target():
    """LOW2: it finishes 'after every failure' only by lying about the clock; the target was seen long before."""
    skewed = _seen(at=NOW - 2 * HOUR, finished=NOW + 50 * HOUR, head=OTHER_HEAD)
    out = _decide(*_fails(MAX), _seen(at=NOW - 30 * HOUR), skewed)
    assert out["rule"] == "verification_exhausted"


def test_a_future_dated_failure_is_never_released():
    future = [_entry(f"f{i}", at=NOW + 10 * HOUR) for i in range(MAX)]
    assert _decide(*future, _seen(at=NOW - HOUR))["rule"] == "verification_exhausted"


# ---- the lifetime bound ---------------------------------------------------------------------------------------


def test_the_lifetime_cap_is_twice_the_attempt_bound():
    assert verify_ledger.MAX_UNATTRIBUTED_INFRA == 2 * verify_ledger.MAX_INFRA_ATTEMPTS


def test_at_the_lifetime_cap_the_head_is_exhausted_for_good_whatever_the_evidence():
    cap = verify_ledger.MAX_UNATTRIBUTED_INFRA
    assert _decide(*_fails(cap), _seen())["rule"] == "verification_exhausted"
    below = _decide(*_fails(cap - 1), _seen())
    assert below["action"] == "submit_verification", "one below the cap the evidence still frees the head"


def test_the_lifetime_cap_counts_policy_and_head_separately():
    cap = verify_ledger.MAX_UNATTRIBUTED_INFRA
    other_head = _fails(cap, head=OTHER_HEAD)
    other_policy = _fails(cap, policy="2")
    assert _decide(*other_head, *other_policy, *_fails(MAX), _seen())["action"] == "submit_verification"


def _simulate(*, moving: bool, targeted: bool = False, run_s: float = 30.0, hours: float = 48.0) -> int:
    """60 s ticks for ``hours`` of a persistent infrastructure fault; the submissions made.

    ``moving``: the target changes every hour and a sibling head is first measured against each new tip;
    otherwise the target is static (a sibling measured it once, before the head ever failed).
    ``targeted``: a failed child names the target it ran against (a base_sha reached the ledger) instead of none.
    ``run_s``: how long a child runs before it fails (it is open in the ledger until then).
    """
    entries: list[verify_ledger.Entry] = []
    pending: list[tuple[float, str, str]] = []  # (finishes_at, child_id, target at submission)
    submissions = 0
    now = NOW
    end = NOW + hours * HOUR
    tick = 0
    target = TIP
    entries.append(_seen(at=now - HOUR))  # the target is already known when the head first fails
    while now < end:
        if moving and tick % 60 == 0 and tick:
            target = f"{tick:040x}"
            entries.append(_seen(at=now, target=target))
        for done in [p for p in pending if p[0] <= now]:
            pending.remove(done)
            entries = [e for e in entries if e.child_id != done[1]]
            entries.append(
                _entry(
                    done[1], at=done[0], finished=done[0], submitted=done[0] - run_s, target=done[2] if targeted else ""
                )
            )
        ledger = verify_ledger.Ledger(entries=entries, now=now)
        rule, _facts = live_verifier._ledger_gate(ledger, _row(), repo="fleet-ops", head=HEAD, target=target, now=now)
        if not rule:
            submissions += 1
            child = f"sub{submissions}"
            pending.append((now + run_s, child, target))
            entries.append(_entry(child, status="open", infra=False, reason="", at=now, submitted=now, finished=0.0))
        now += 60.0
        tick += 1
    return submissions


def test_a_persistent_fault_is_bounded_even_while_the_target_keeps_moving():
    """The 48 h storm: 24 submissions with the clock window; the lifetime cap makes it 6 for ever."""
    assert _simulate(moving=True) == verify_ledger.MAX_UNATTRIBUTED_INFRA


def test_a_persistent_fault_on_a_static_target_stops_at_the_attempt_bound():
    assert _simulate(moving=False) == MAX


# ---- what never ages out ---------------------------------------------------------------------------------------


def test_failures_that_name_the_target_never_age_out():
    attributed = [_entry(f"t{i}", target=TIP, at=NOW - 100 * HOUR - i) for i in range(MAX)]
    assert _decide(*attributed, _seen())["rule"] == "verification_exhausted"


def test_failures_at_another_target_do_not_count():
    elsewhere = [_entry(f"t{i}", target=OLD, at=NOW - HOUR - i) for i in range(MAX)]
    assert _decide(*elsewhere)["action"] == "submit_verification"


def test_a_final_failure_without_a_target_still_stands_for_ever():
    final = _entry("f1", infra=False, reason="no_verify_suite", at=NOW - 100 * HOUR)
    assert _decide(final, _seen())["rule"] == live_verifier.RULE_FAILED_FINAL


def test_no_counts_and_tests_failed_say_something_about_the_head_and_never_age_out():
    for reason in ("no_counts", "tests_failed"):
        failed = [_entry(f"{reason}{i}", reason=reason, at=NOW - 20 * HOUR + i * HOUR) for i in range(MAX)]
        assert _decide(*failed, _seen())["rule"] == "verification_failed_final", reason


def test_without_a_known_target_every_failure_still_counts():
    ledger = verify_ledger.Ledger(entries=[*_fails(MAX), _seen()], now=NOW)
    assert len(ledger.failures("fleet-ops", HEAD)) == MAX
    assert ledger.failures("fleet-ops", HEAD, TIP) == []


# ---- NULL timestamps ---------------------------------------------------------------------------------------------


def test_a_failure_with_no_finished_at_is_dated_by_its_submission():
    """``finished_at`` NULL loads as 0.0: that must not read as 'older than any evidence'."""
    failed = [_entry(f"n{i}", finished=0.0, submitted=NOW - 20 * HOUR + i * HOUR) for i in range(MAX)]
    assert _decide(*failed, _seen(at=NOW - 30 * HOUR))["rule"] == "verification_exhausted", "target seen before them"
    assert _decide(*failed, _seen(at=NOW - HOUR))["action"] == "submit_verification"


def test_a_failure_with_no_timestamps_at_all_counts_as_now_and_is_never_aged():
    failed = [_entry(f"n{i}", finished=0.0, submitted=0.0) for i in range(MAX)]
    assert _decide(*failed, _seen(at=NOW - HOUR))["rule"] == "verification_exhausted"


# ---- the lifetime cap covers TARGETED infrastructure failures too (fifth review) ---------------------------------


def test_a_moving_target_with_a_persistent_targeted_fault_stops_at_the_cap_whatever_the_run_time():
    """144 children (300 s runs) / 88 (1800 s runs) in 48 h before the cap: each is a full suite run."""
    for run_s in (300.0, 1800.0):
        assert _simulate(moving=True, targeted=True, run_s=run_s) == verify_ledger.MAX_INFRA_LIFETIME, run_s


def test_a_static_target_with_a_persistent_targeted_fault_stops_at_the_attempt_bound():
    for run_s in (300.0, 1800.0):
        assert _simulate(moving=False, targeted=True, run_s=run_s) == MAX, run_s


def test_a_moving_target_with_a_persistent_untargeted_fault_is_still_bounded_with_long_runs():
    for run_s in (300.0, 1800.0):
        assert _simulate(moving=True, run_s=run_s) <= verify_ledger.MAX_UNATTRIBUTED_INFRA, run_s


def test_the_lifetime_cap_counts_infra_failures_at_every_target():
    """No single target holds more than 3: only the head's lifetime total (6) can stop it."""
    other = "7" * 40

    def at(target, n, start):
        return [_entry(f"{target[:2]}{i}", target=target, at=NOW - start * HOUR + i * HOUR) for i in range(n)]

    five = [*at(OLD, 3, 30), *at(other, 1, 20), *at(TIP, 1, 10)]
    assert _decide(*five)["action"] == "submit_verification", "5 in all: below the cap"
    six = [*at(OLD, 3, 30), *at(other, 2, 20), *at(TIP, 1, 10)]
    assert _decide(*six)["rule"] == "verification_exhausted", "6 in all, 1 at the current target"


def test_the_lifetime_cap_is_per_head_and_per_policy():
    cap = verify_ledger.MAX_INFRA_LIFETIME
    other = [_entry(f"h{i}", target=OLD, head=OTHER_HEAD, at=NOW - HOUR - i) for i in range(cap)]
    other += [_entry(f"p{i}", target=OLD, policy="2", at=NOW - HOUR - i) for i in range(cap)]
    assert _decide(*other)["action"] == "submit_verification"


def test_head_faults_and_final_failures_do_not_count_toward_the_lifetime_cap():
    """no_counts / tests_failed are head faults (their own rule); the cap counts infrastructure only."""
    cap = verify_ledger.MAX_INFRA_LIFETIME
    faults = [_entry(f"n{i}", target=OLD, reason="no_counts", at=NOW - 30 * HOUR + i) for i in range(cap)]
    assert _decide(*faults)["rule"] == live_verifier.RULE_FAILED_FINAL


def test_the_lifetime_cap_is_the_untargeted_cap():
    assert verify_ledger.MAX_INFRA_LIFETIME == 2 * verify_ledger.MAX_INFRA_ATTEMPTS


def test_final_failures_at_another_target_do_not_count_toward_the_lifetime_cap():
    cap = verify_ledger.MAX_INFRA_LIFETIME
    finals = [
        _entry(f"x{i}", target=OLD, infra=False, reason="no_verify_suite", at=NOW - 30 * HOUR + i) for i in range(cap)
    ]
    assert _decide(*finals)["action"] == "submit_verification"
