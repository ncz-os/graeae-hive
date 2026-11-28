import pytest

from hive.cp import runner, live_verifier, verify_ledger

HEAD = 'a' * 40
TIP = 'b' * 40
NOW = 1800000000.0


def row():
    return dict(job_id='j', state='merge_ready', kind='build:zeroclaw', repo='fleet-ops', head_branch='feature', head_sha=HEAD, target_sha=TIP)


def child(status='done', target=TIP, reason=''):
    return dict(id='v', kind='verify:build:zeroclaw', repo='fleet-ops', head_branch='feature', status=status, started_at=NOW-1000, description=f'[verify] verification of {HEAD}', result=dict(head_sha=HEAD, base_sha=target, failure_reason=reason, tests_base={'passed': 10, 'failed': 0}, tests_head={'passed': 10, 'failed': 0}))


class Bus:
    hosts_ok = True
    def __init__(self, children):
        self.bus_job_rows = children
    def host_rows(self, *, now):
        return [{'host': 'worker'}]


@pytest.mark.parametrize('children', [
    [child('cancelled')] * 3,
    [child('failed', reason='lost')] * 3,
    [child(target='c' * 40)] * 3,
])
def test_non_attempts_and_other_targets_do_not_consume_cap(children):
    decisions, _ = live_verifier.decide_verifier([row()], now=NOW, bus=Bus(children))
    assert decisions[0]['action'] == 'submit_verification'


@pytest.mark.parametrize('status', ['queued', 'running'])
def test_open_bus_child_serializes_head(status):
    decisions, _ = live_verifier.decide_verifier([row()], now=NOW, bus=Bus([child(status)]))
    assert decisions[0]['action'] == 'wait'


@pytest.mark.parametrize('reason', ['no_counts', 'tests_failed'])
def test_head_fault_is_final(reason):
    fields = verify_ledger._observe(child('failed', reason=reason))
    assert fields['infra'] == 0
    entry = verify_ledger.Entry(child_id='v', repo='fleet-ops', head_sha=HEAD, target_sha=TIP, policy='1', status=fields['status'], infra=bool(fields['infra']), failure_reason=fields['failure_reason'], host='', submitted_at=NOW-1000, finished_at=NOW-900)
    ledger = verify_ledger.Ledger([entry], NOW)
    decisions, _ = live_verifier.decide_verifier([row()], now=NOW, bus=Bus([]), ledger=ledger)
    assert decisions[0]['rule'] == live_verifier.RULE_FAILED_FINAL


@pytest.mark.parametrize('green', [True, False, None])
def test_cap_allows_existing_green_candidate(monkeypatch, green):
    import asyncio
    from hive.cp import live_mergetrain

    class Port:
        def current(self, repo, ref):
            return 'c' * 40
        def suite_green(self, repo, sha):
            return green

    monkeypatch.setattr(live_mergetrain, 'needs_merged_verification', lambda *args: True)
    monkeypatch.setattr(live_mergetrain, 'tiered_enabled', lambda: False)
    monkeypatch.setattr(live_mergetrain, 'get_port', lambda: Port())
    blocked = asyncio.run(live_mergetrain.verification_cap_blocks(None, 'fleet-ops', 'main', row()))
    assert blocked is (green is not True)


@pytest.mark.parametrize("attempt", [child(), child("failed", reason="tests_failed")])
def test_real_attempts_at_same_tip_consume_cap(attempt):
    decisions, _ = live_verifier.decide_verifier([row()], now=NOW, bus=Bus([attempt] * 3))
    assert decisions[0]['rule'] == live_verifier.RULE_HEAD_DAILY_CAP


@pytest.mark.parametrize('reason', ['no_counts', 'tests_failed'])
def test_legacy_head_fault_blocks_after_target_moves(reason):
    entry = verify_ledger.Entry(child_id='v', repo='fleet-ops', head_sha=HEAD, target_sha='c' * 40, policy='1', status='failed', infra=True, failure_reason=reason, host='', submitted_at=NOW-1000, finished_at=NOW-900)
    decisions, _ = live_verifier.decide_verifier([row()], now=NOW, bus=Bus([]), ledger=verify_ledger.Ledger([entry], NOW))
    assert decisions[0]['rule'] == live_verifier.RULE_FAILED_FINAL


def test_head_fault_is_not_hidden_by_previous_measurement():
    fault = verify_ledger.Entry(child_id='fault', repo='fleet-ops', head_sha=HEAD, target_sha=TIP, policy='1', status='failed', infra=True, failure_reason='tests_failed', host='', submitted_at=NOW-500, finished_at=NOW-400)
    measured = verify_ledger.Entry(child_id='old', repo='fleet-ops', head_sha=HEAD, target_sha=TIP, policy='1', status='measured', infra=False, failure_reason='', host='', submitted_at=NOW-1000, finished_at=NOW-900)
    decisions, _ = live_verifier.decide_verifier([row()], now=NOW, bus=Bus([]), ledger=verify_ledger.Ledger([measured, fault], NOW))
    assert decisions[0]['rule'] == live_verifier.RULE_FAILED_FINAL


@pytest.mark.parametrize(('target', 'policy', 'attempt'), [('c' * 40, '1', 0), (TIP, '2', 0), (TIP, '1', 1)])
def test_active_dedup_key_serializes_the_head(target, policy, attempt):
    assert verify_ledger.idempotency_key('fleet-ops', HEAD, target, policy, attempt) == verify_ledger.idempotency_key('fleet-ops', HEAD, TIP, '1', 0)


@pytest.mark.parametrize('head_counts', [{'hard_failed': ['compile']}, {'passed': 0, 'failed': 0, 'hard_failed': ['compile']}])
def test_completed_hard_failure_is_recorded_as_a_final_head_fault(head_counts):
    job = child()
    job['result']['tests_head'] = head_counts
    fields = verify_ledger._observe(job)
    assert (fields['status'], fields['regression']) == ('measured', 1)
    assert verify_ledger._load_counts(fields['tests_head'])['hard_failed']


def test_legacy_hard_failed_measurement_does_not_expire_into_retry():
    old = verify_ledger.Entry(child_id='old', repo='fleet-ops', head_sha=HEAD, target_sha=TIP, policy='1', status='measured', infra=False, failure_reason='', host='', submitted_at=NOW-100000, finished_at=NOW-99900, tests_base={'passed': 10, 'failed': 0}, tests_head={'passed': 0, 'failed': 0, 'hard_failed': True})
    decisions, _ = live_verifier.decide_verifier([row()], now=NOW, bus=Bus([]), ledger=verify_ledger.Ledger([old], NOW))
    assert decisions[0]['rule'] == live_verifier.RULE_FAILED_FINAL
