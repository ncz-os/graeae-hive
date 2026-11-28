"""How a measurement is dated as the lifetime caps' cutoff (lane B v2 review, 2026-11-14).

``_after_measurement`` dated a measurement with ``_when``, which clamps to now and reads an undated entry as now: a
future-dated (worker clock skew) or undated MEASUREMENT made the cutoff equal now every tick, so later failures were
never 'after' it and the caps never fired (88 submissions in a +48 h skew simulation).  An undated measurement is
dated 0.0 (it cannot reset anything); a future-dated one falls back to its submission, else 0.0.  Plus three
properties that no test pinned: a red measurement resets the count too, the failure's FINISH is compared to the
cutoff (not its submission), and an open child is not a measurement.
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


# ---- dating a measurement ---------------------------------------------------------------------------------------


def test_an_undated_measurement_cannot_reset_the_cap():
    undated = _entry("m0", status="measured", infra=False, reason="", target=OLD, finished=0.0, submitted=0.0)
    rule, facts = _gate(undated, *_fails(CAP, target=OLD, start=NOW - 15 * HOUR))
    assert rule == "verification_exhausted" and "lifetime" in facts["human"]


def test_a_future_dated_measurement_is_dated_by_its_submission():
    """Clock skew: finished 48 h ahead, submitted before the faults -> the faults are after it."""
    skewed = _entry(
        "m1", status="measured", infra=False, reason="", target=OLD, finished=NOW + 48 * HOUR, submitted=NOW - 30 * HOUR
    )
    rule, _ = _gate(skewed, *_fails(CAP, target=OLD, start=NOW - 15 * HOUR))
    assert rule == "verification_exhausted"


def test_a_future_dated_measurement_submitted_before_the_faults_still_resets_nothing_after_it():
    """...and one submitted AFTER some faults resets only the faults before its submission."""
    skewed = _entry(
        "m2", status="measured", infra=False, reason="", target=OLD, finished=NOW + 48 * HOUR, submitted=NOW - 12 * HOUR
    )
    fails = _fails(CAP, target=OLD, start=NOW - 15 * HOUR)  # -15 .. -10 h: 3 before it, 1 at the same instant, 2 after
    ledger = verify_ledger.Ledger(entries=[skewed, *fails], now=NOW)
    assert len(ledger.infra_failures("fleet-ops", HEAD)) == 2


def test_a_future_dated_measurement_with_no_usable_submission_is_ignored():
    for submitted in (0.0, NOW + 10 * HOUR):
        skewed = _entry(
            "m3", status="measured", infra=False, reason="", target=OLD, finished=NOW + 48 * HOUR, submitted=submitted
        )
        rule, _ = _gate(skewed, *_fails(CAP, target=OLD, start=NOW - 15 * HOUR))
        assert rule == "verification_exhausted", submitted


def test_a_normally_dated_measurement_still_resets():
    ok = _entry("m4", status="measured", infra=False, reason="", target=OLD, at=NOW - 10 * HOUR)
    ledger = verify_ledger.Ledger(entries=[ok, *_fails(CAP, target=OLD, start=NOW - 30 * HOUR)], now=NOW)
    assert ledger.infra_failures("fleet-ops", HEAD) == []


def test_a_measurement_with_only_a_submission_is_dated_by_it():
    ok = _entry("m5", status="measured", infra=False, reason="", target=OLD, finished=0.0, submitted=NOW - 10 * HOUR)
    ledger = verify_ledger.Ledger(entries=[ok, *_fails(CAP, target=OLD, start=NOW - 30 * HOUR)], now=NOW)
    assert ledger.infra_failures("fleet-ops", HEAD) == []


def _storm_with_skewed_measurement(hours: float = 48.0) -> int:
    """A persistent targeted fault on a moving target, with one worker-clock-skewed measurement in the ledger."""
    entries = [
        _entry(
            "skew",
            status="measured",
            infra=False,
            reason="",
            target=OLD,
            finished=NOW + 48 * HOUR,
            submitted=NOW - HOUR,
        )
    ]
    pending: list[tuple[float, str, str]] = []
    submissions, now, tick, target = 0, NOW, 0, TIP
    while now < NOW + hours * HOUR:
        if tick % 60 == 0 and tick:
            target = f"{tick:040x}"
            entries.append(_seen(now, target=target))
        for done in [p for p in pending if p[0] <= now]:
            pending.remove(done)
            entries = [e for e in entries if e.child_id != done[1]]
            entries.append(_entry(done[1], at=done[0], finished=done[0], submitted=done[0] - 300, target=done[2]))
        ledger = verify_ledger.Ledger(entries=entries, now=now)
        rule, _ = live_verifier._ledger_gate(
            ledger, {"job_id": "r1"}, repo="fleet-ops", head=HEAD, target=target, now=now
        )
        if not rule:
            submissions += 1
            child = f"sub{submissions}"
            pending.append((now + 300, child, target))
            entries.append(_entry(child, status="open", infra=False, reason="", at=now, submitted=now, finished=0.0))
        now += 60.0
        tick += 1
    return submissions


def test_a_skewed_measurement_does_not_lift_the_storm_bound():
    """88 submissions in 48 h before the fix; the lifetime cap holds at 6."""
    assert _storm_with_skewed_measurement() == CAP


# ---- the three properties no test pinned -------------------------------------------------------------------------


def test_a_red_measurement_resets_the_count_too():
    """A red measurement is still a measurement: the head ran to completion, the fault was not the build route."""
    red = _measured(target=OLD, at=NOW - 10 * HOUR, tests_head={"passed": 10, "failed": 4})
    ledger = verify_ledger.Ledger(entries=[red, *_fails(CAP, target=OLD, start=NOW - 30 * HOUR)], now=NOW)
    assert ledger.infra_failures("fleet-ops", HEAD) == []
    assert _gate(red, *_fails(CAP, target=OLD, start=NOW - 30 * HOUR))[0] == ""


def test_the_failures_finish_not_its_submission_is_compared_to_the_cutoff():
    """Submitted before the measurement, finished after it: it is after it."""
    at = NOW - 10 * HOUR
    late = [_entry(f"l{i}", target=OLD, submitted=at - HOUR, finished=at + HOUR + i) for i in range(CAP)]
    ledger = verify_ledger.Ledger(entries=[_measured(target=OLD, at=at), *late], now=NOW)
    assert len(ledger.infra_failures("fleet-ops", HEAD)) == CAP


def test_an_open_child_is_not_a_measurement():
    """Only measured entries reset the count: a newer open child must not hide the faults before it."""
    running = _entry("run", status="open", infra=False, reason="", at=NOW - HOUR, finished=0.0, submitted=NOW - HOUR)
    ledger = verify_ledger.Ledger(entries=[running, *_fails(CAP, target=OLD, start=NOW - 30 * HOUR)], now=NOW)
    assert len(ledger.infra_failures("fleet-ops", HEAD)) == CAP
