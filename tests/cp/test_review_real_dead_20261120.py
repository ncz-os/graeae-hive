import pytest

from hive.cp import review_timers as timers
from hive.cp import runner
from hive.bus.domain import review_dispatch as dispatch

HEAD = 'a' * 40

@pytest.mark.parametrize('age', [1801, 2160, 14760])
def test_default_ttl_outlives_worker_deadline(age):
    child = {'kind': 'review:build', 'status': 'running', 'claimed_at': 100, 'id': 'child'}
    assert timers.ttl_expired(child, 100 + age, timers.config({})) is None

@pytest.mark.parametrize('reason,counts', [
    ('report_consumed', False), ('report_dead', False), ('failed_row_report', False),
    ('review_unverified', False), ('review_ttl_expired', True), ('', False),
])
def test_cancelled_dead_review_budget(reason, counts):
    child = {'kind': 'review:build', 'status': 'cancelled', 'result': {'failure_reason': reason}}
    assert bool(timers.dead_reviews_for_head([child], HEAD)) is counts
    assert bool(dispatch.dead_reviews_for_head([child], HEAD)) is counts

@pytest.mark.parametrize('word', ['approve', 'request_changes'])
@pytest.mark.parametrize('include_stale', [False, True])
def test_recorded_failed_sibling_does_not_hide_valid_verdict(word, include_stale):
    parent = {'id': 'p', 'result': {'head_sha': HEAD, 'auto_review_job_id': 'new'}}
    old = {'id': 'old', 'parent_job_id': 'p', 'kind': 'review:build', 'status': 'done',
           'result': {'verdict': {'verdict': word, 'head_sha': HEAD}}}
    new = {'id': 'new', 'parent_job_id': 'p', 'kind': 'review:build', 'status': 'failed', 'started_at': 2}
    stale = {**old, 'id': 'stale', 'started_at': 1, 'result': {'verdict': {'verdict': word, 'head_sha': 'b' * 40}}}
    rows = [parent, old, new] + ([stale] if include_stale else [])
    assert runner.review_children(rows)['p']['id'] == 'old'

@pytest.mark.parametrize('cap', ['row', 'head', 'dead'])
def test_cap_evidence_reaches_no_quorum_decision(cap, monkeypatch):
    evidence = {'cap': cap, 'count': 12, 'limit': 12, 'head': HEAD, 'reason': 'review cap reached'}
    parent = {'result': {'head_sha': HEAD, 'review_cap': evidence}}
    monkeypatch.setattr(dispatch, 'MAX_REVIEWS_PER_ROW', 12 if cap == 'row' else 100)
    monkeypatch.setattr(dispatch, 'MAX_REVIEWS_PER_HEAD', 12 if cap == 'head' else 100)
    monkeypatch.setattr(dispatch, 'MAX_DEAD_REVIEW_RETRIES', 12 if cap == 'dead' else 100)
    children = [{'kind': 'review:build', 'status': 'failed' if cap == 'dead' else 'done',
                 'description': f"review at HEAD {'b' * 40 if cap == 'row' else HEAD}"} for _ in range(12)]
    result = runner.review_cap_no_quorum(parent, children, HEAD)
    assert result is not None and result['cap'] == cap and result['count'] == 12
    assert runner.review_cap_no_quorum(parent, [], HEAD) is None
    assert runner.review_cap_no_quorum(parent, [], 'b' * 40) is None

@pytest.mark.parametrize('word', ['approve', 'request_changes'])
def test_finished_report_is_not_a_dead_review(word):
    child = {'kind': 'review:build', 'status': 'needs-review',
             'result': {'review_evidence': {'reviewers': [{'model': 'model', 'verdict': word}], 'head_sha': HEAD}}}
    assert not timers.dead_reviews_for_head([child], HEAD)
    assert not dispatch.dead_reviews_for_head([child], HEAD)
