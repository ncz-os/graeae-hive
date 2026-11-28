"""Exercise the deployed worker's delivery gate with real local Git state."""
import importlib.util
import os
import subprocess
import sys
import types
from pathlib import Path

import pytest


@pytest.fixture
def worker(monkeypatch):
    # These deployed sidecars are absent from this checkout. Delivery itself
    # uses real Git below; only unrelated import-time dependencies are stubbed.
    budget = types.ModuleType('hive_budget')
    budget.FAILURE_REASON = 'budget_exceeded'
    provenance = types.ModuleType('provenance')
    provenance.STATIC_AGENT_MODELS = {}
    provenance.KNOWN_COST_TIERS = set()
    monkeypatch.setitem(sys.modules, 'hive_budget', budget)
    monkeypatch.setitem(sys.modules, 'provenance', provenance)
    for name in ('codex_delivery', 'llm_roles', 'push_policy', 'review_evidence'):
        module = types.ModuleType('hive.' + name)
        if name == 'codex_delivery':
            module.fleet_git_env = lambda *a, **kw: {}
        if name == 'push_policy':
            module.argonas_url_for_slug = lambda slug: slug
        monkeypatch.setitem(sys.modules, 'hive.' + name, module)
    spec = importlib.util.spec_from_file_location('terra_worker', Path('deploy/hive_worker.py'))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_worker_delivery_accepts_untracked_but_rejects_tracked_changes(worker, tmp_path, capsys):
    repo = tmp_path / 'work'
    remote = tmp_path / 'remote.git'
    repo.mkdir()
    def git(*args):
        return subprocess.check_output(['git', '-C', str(repo), *args], stderr=subprocess.STDOUT, text=True).strip()
    subprocess.check_call(['git', 'init', '--bare', str(remote)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    git('init')
    git('config', 'user.name', 'Test')
    git('config', 'user.email', 'test@example.invalid')
    (repo / 'tracked').write_text('base')
    git('add', 'tracked')
    git('commit', '-m', 'base')
    base = git('rev-parse', 'HEAD')
    git('checkout', '-b', 'task')
    (repo / 'tracked').write_text('delivered')
    git('commit', '-am', 'deliver')
    git('remote', 'add', 'origin', str(remote))
    git('push', '-u', 'origin', 'task')
    (repo / 'scratch').write_text('leftover')
    proof = worker.completion_evidence(str(repo), base, os.environ.copy())
    assert worker.completion_ready(proof)
    assert proof['untracked_files'] == ['scratch']
    assert proof['pushed'] and proof['remote_sha'] == proof['head_sha']
    assert worker.verify_delivery(str(repo), base) == 0
    assert '"delivery_ready": true' in capsys.readouterr().out
    (repo / 'tracked').write_text('uncommitted')
    assert not worker.completion_ready(worker.completion_evidence(str(repo), base, os.environ.copy()))
    assert worker.verify_delivery(str(repo), base) == 1
    git('checkout', '--', 'tracked')
    (repo / 'tracked').write_text('local only')
    git('commit', '-am', 'local only')
    assert worker.verify_delivery(str(repo), base) == 1


def test_worker_preflight_reconnects_and_continues_when_daemon_is_down_then_up(worker, tmp_path, monkeypatch):
    """The daemon socket faults at claim (down), then connects inside the bounded
    wait (up): the job is never failed nor released -- it continues to the repo
    stage, and the reconnect pass must actually re-probe (2 probes)."""
    monkeypatch.setenv('HOME', str(tmp_path))
    monkeypatch.setattr(worker, 'WORKER_KIND', 'zeroclaw')
    monkeypatch.setattr(worker, 'release_without_retry', lambda *a, **kw: pytest.fail('release'))
    failures, releases = [], []
    monkeypatch.setattr(worker, 'patch_job', lambda *args: failures.append(args))
    monkeypatch.setattr(worker, 'resolve_repo_url', lambda job: None)
    monkeypatch.setattr(worker, 'release_job', lambda *args: releases.append(args))
    calls = []
    class Socket:
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def settimeout(self, timeout): pass
        def connect(self, path):
            calls.append(path)
            if len(calls) == 1:  # the initial preflight: the daemon is down
                raise OSError(103, 'Connection aborted')
    monkeypatch.setattr(worker.socket, 'socket', lambda *args: Socket())
    worker.run_job({'id': '01234567-89ab-cdef-0123-456789abcdef'})
    assert failures == []
    assert releases[0][1] == 'no_repo_mapping'  # reached the repo stage, not a daemon failure path
    assert len(calls) == 2  # initial probe + the one reconnect


def test_worker_preflight_releases_job_and_cools_host_when_daemon_is_permanently_down(worker, tmp_path, monkeypatch):
    """Socket refused on every probe: the job is released back to the queue (not
    failed -- no retry budget burned) and the host's zoder route is cooled."""
    monkeypatch.setenv('HOME', str(tmp_path))
    monkeypatch.setenv('HIVE_WORKER_ZODER_DAEMON_RECONNECT_SECS', '2')
    monkeypatch.setattr(worker, 'WORKER_KIND', 'zeroclaw')
    failures, releases, armd, holds = [], [], [], []
    monkeypatch.setattr(worker, 'patch_job', lambda *args: failures.append(args))
    monkeypatch.setattr(worker, 'release_job', lambda *args: releases.append(args))
    monkeypatch.setattr(worker, 'release_without_retry',
                        lambda job_id, result, reason: releases.append((job_id, result, reason)) or True)
    monkeypatch.setattr(worker, 'arm_zoder_route_cooldown', lambda *a, **kw: armd.append(a) or {'expires_at': 1e10})
    monkeypatch.setattr(worker, 'zoder_route_hold', lambda now=None: holds.append(now) or {'expires_at': 1e10})
    probes = []
    class Socket:
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def settimeout(self, timeout): pass
        def connect(self, path):
            probes.append(path)
            raise OSError(104, 'Connection reset by peer')
    monkeypatch.setattr(worker.socket, 'socket', lambda *args: Socket())
    worker.run_job({'id': '01234567-89ab-cdef-0123-456789abcdef'})
    assert failures == []  # never failed; retry budget untouched
    assert len(releases) == 1
    assert len(probes) == 2  # initial probe + the one reconnect attempt
    job_id, result, reason = releases[0]
    assert job_id == '01234567-89ab-cdef-0123-456789abcdef'
    assert result['failure_reason'] == 'daemon_lost'
    assert result['review_iterations'] == 0
    assert 'Connection reset by peer' in result['error']
    assert result.get('zoder_route_unavailable_until')  # cooldown expiry recorded on the row
    assert reason.startswith('daemon_unavailable:')
    assert armd  # the host route was cooled


def test_worker_preflight_lets_a_cold_daemon_through(worker, tmp_path, monkeypatch):
    """No socket file = idle host whose zoder cold-starts the daemon. It must
    not fail the job as daemon_lost (the 2026-10-28 queue churn)."""
    monkeypatch.setenv('HOME', str(tmp_path))
    monkeypatch.setattr(worker, 'WORKER_KIND', 'zeroclaw')
    failures, releases = [], []
    monkeypatch.setattr(worker, 'patch_job', lambda *args: failures.append(args))
    monkeypatch.setattr(worker, 'resolve_repo_url', lambda job: None)
    monkeypatch.setattr(worker, 'release_job', lambda *args: releases.append(args))
    class Socket:
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def settimeout(self, timeout): pass
        def connect(self, path): raise FileNotFoundError(2, 'No such file or directory')
    monkeypatch.setattr(worker.socket, 'socket', lambda *args: Socket())
    worker.run_job({'id': '01234567-89ab-cdef-0123-456789abcdef'})
    assert failures == []
    assert releases[0][1] == 'no_repo_mapping'


def test_worker_preflight_accepts_connectable_socket(worker, tmp_path, monkeypatch):
    monkeypatch.setenv('HOME', str(tmp_path))
    monkeypatch.setattr(worker, 'WORKER_KIND', 'zeroclaw')
    releases = []
    monkeypatch.setattr(worker, 'resolve_repo_url', lambda job: None)
    monkeypatch.setattr(worker, 'release_job', lambda *args: releases.append(args))
    class Socket:
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def settimeout(self, timeout): pass
        def connect(self, path): pass
    monkeypatch.setattr(worker.socket, 'socket', lambda *args: Socket())
    worker.run_job({'id': '01234567-89ab-cdef-0123-456789abcdef'})
    assert releases[0][1] == 'no_repo_mapping'
