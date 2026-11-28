"""The live merge train (INBOX 25): every gate, and the CAS.

The handler never touches git itself: a fake port stands in for ARGONAS. Each
gate is refused without a call; a success is one compare-and-swap of the
target to the delivered head.
"""

from __future__ import annotations

import asyncio

import pytest

from hive.cp import live_mergetrain, live_registry

NOW = 1_800_000_000.0
OLD = "a" * 40
HEAD = "b" * 40


class FakePort:
    def __init__(self, *, current=OLD, ancestor=True, green=True, conflict=False, sha=HEAD):
        self.calls = []
        self._current = current
        self._ancestor = ancestor
        self._green = green
        self._conflict = conflict
        self._sha = sha

    def current(self, repo, target):
        self.calls.append(("current", repo, target))
        return self._current

    def is_ancestor(self, repo, ancestor, descendant):
        self.calls.append(("is_ancestor", repo, ancestor, descendant))
        return self._ancestor

    def suite_green(self, repo, tip):
        self.calls.append(("suite_green", repo, tip))
        return self._green

    def secrets_clean(self, repo, base, head):
        return True

    def fast_forward(self, repo, target, head, expected_old):
        self.calls.append(("fast_forward", repo, target, head, expected_old))
        if self._conflict:
            raise live_mergetrain.MergeConflict("stale info")
        return self._sha


@pytest.fixture(autouse=True)
def _port():
    port = FakePort()
    live_mergetrain.set_port(port)
    yield port
    live_mergetrain.set_port(None)


def _entry(**overrides):
    entry = {
        "job_id": "j1",
        "rule": "base_is_target:merge",
        "action": "merge",
        "tier": "automatic",
        "inputs": {
            "repo": "graeae-hive",
            "base_branch": "deploy/integrate-20261017",
            "lane": "hive",
            "apply": True,
            "approved_by": "operator",
            "review_approved": True,
        },
        "outcome": {"target": "deploy/integrate-20261017"},
    }
    entry["inputs"].update(overrides.pop("inputs", {}))
    entry.update(overrides)
    return entry


def _row(**facts):
    return {"job_id": "j1", "head_sha": HEAD, **facts}


def _run(entry, row):
    return asyncio.run(live_mergetrain.merge(None, entry, row))


def test_the_handler_is_registered():
    assert live_registry.handler_for("merge_train", "merge") is live_mergetrain.merge


def test_a_lane_that_does_not_apply_is_refused(_port):
    with pytest.raises(live_registry.Refused) as exc:
        _run(_entry(inputs={"apply": False}), _row())
    assert str(exc.value) == "lane_not_applied"
    assert _port.calls == []


def test_a_missing_approval_is_refused(_port):
    with pytest.raises(live_registry.Refused) as exc:
        _run(_entry(inputs={"approved_by": ""}), _row())
    assert str(exc.value) == "no_approval"
    assert _port.calls == []


def test_a_missing_review_approval_is_refused(_port):
    with pytest.raises(live_registry.Refused) as exc:
        _run(_entry(inputs={"review_approved": False}), _row())
    assert str(exc.value) == "no_non_author_approval"


def test_a_lane_b_repository_is_refused(_port):
    with pytest.raises(live_registry.Refused) as exc:
        _run(_entry(inputs={"repo": "riskyeats"}), _row())
    assert str(exc.value) == "lane_b_excluded"
    assert _port.calls == []


def test_a_non_fast_forward_is_refused(_port):
    _port._ancestor = False
    with pytest.raises(live_registry.Refused) as exc:
        _run(_entry(), _row())
    assert str(exc.value) == "not_fast_forward"
    assert [c[0] for c in _port.calls] == ["current", "is_ancestor"]


def test_an_unknown_suite_is_refused(_port):
    _port._green = None
    with pytest.raises(live_registry.Refused) as exc:
        _run(_entry(), _row())
    assert str(exc.value) == "suite_unknown"


def test_a_red_suite_is_refused(_port):
    _port._green = False
    with pytest.raises(live_registry.Refused) as exc:
        _run(_entry(), _row())
    assert str(exc.value) == "suite_red"
    assert not [c for c in _port.calls if c[0] == "fast_forward"]


def test_a_cas_loss_is_a_refusal_not_a_failure(_port):
    _port._conflict = True
    with pytest.raises(live_registry.Refused) as exc:
        _run(_entry(), _row())
    assert str(exc.value) == "cas_conflict"


def test_a_success_is_one_compare_and_swap(_port):
    out = _run(_entry(), _row())
    assert out["ok"] is True and out["sha"] == HEAD
    assert ("fast_forward", "graeae-hive", "deploy/integrate-20261017", HEAD, OLD) in _port.calls


def test_a_transport_failure_is_a_failure_not_a_refusal(_port):
    def boom(repo, target):
        raise live_mergetrain.PortUnavailable("ssh: connect to host: Connection refused")

    _port.current = boom
    with pytest.raises(live_mergetrain.PortUnavailable):
        _run(_entry(), _row())


def test_the_ssh_port_reads_the_suite_cache(tmp_path, monkeypatch):
    import json
    import sqlite3
    import time

    from hive.cp import merge_train as merge_train_mod

    db = tmp_path / "cp.db"
    conn = sqlite3.connect(db)
    conn.executescript("CREATE TABLE base_suite_cache (repo TEXT, tip_sha TEXT, failures_json TEXT, recorded_at REAL);")
    conn.execute(
        "INSERT INTO base_suite_cache VALUES (?, ?, ?, ?)",
        ("graeae-hive", HEAD, json.dumps([]), time.time()),
    )
    conn.commit()
    conn.close()
    monkeypatch.setenv("HIVE_CP_DB", str(db))
    port = live_mergetrain.SshMergePort()
    assert port.suite_green("graeae-hive", HEAD) is True
    assert port.suite_green("graeae-hive", "c" * 40) is None, "an absent row is unknown, never green"
    conn = sqlite3.connect(db)
    conn.execute("UPDATE base_suite_cache SET recorded_at = ?", (time.time() - merge_train_mod.BASE_CACHE_TTL_S - 1,))
    conn.commit()
    conn.close()
    assert port.suite_green("graeae-hive", HEAD) is None, "a stale cache is unknown"


def test_an_entry_without_a_job_or_repo_is_refused(_port):
    with pytest.raises(live_registry.Refused) as exc:
        _run(_entry(job_id=""), _row())
    assert str(exc.value) == "no_job_id"
    with pytest.raises(live_registry.Refused) as exc:
        _run(_entry(inputs={"repo": ""}), _row())
    assert str(exc.value) == "no_repo"


@pytest.mark.parametrize("clean", [False, None])
def test_secret_gate_must_prove_clean_before_cas(_port, clean):
    _port.secrets_clean = lambda repo, base, head: clean
    with pytest.raises(live_registry.Refused, match="secret_gate"):
        _run(_entry(), _row())
    assert not any(call[0] == "fast_forward" for call in _port.calls)


def test_ssh_secret_gate_scans_history_without_exposing_content(monkeypatch):
    port = live_mergetrain.SshMergePort(host="test.invalid")
    token = "ghp_" + "z" * 36
    monkeypatch.setattr(port, "_git", lambda *args: "+" + token)
    assert port.secrets_clean("graeae-hive", OLD, HEAD) is False
    monkeypatch.setattr(port, "_git", lambda *args: "+safe change")
    assert port.secrets_clean("graeae-hive", OLD, HEAD) is True


def _scan(monkeypatch, patch_text):
    port = live_mergetrain.SshMergePort(host="test.invalid")
    monkeypatch.setattr(port, "_git", lambda *args: patch_text)
    return port.secrets_clean("graeae-hive", OLD, HEAD)


def test_secret_gate_text_that_merely_mentions_binary_files_is_text(monkeypatch):
    """The zoder branch (2026-11-06) contained Rust source with the string "Binary files " and was refused as binary."""
    assert _scan(monkeypatch, '+    out.push_str("Binary files /dev/null and b/");\n+let x = 1;') is True


def test_secret_gate_allows_plain_media_assets_but_not_other_binaries(monkeypatch):
    assert _scan(monkeypatch, "Binary files /dev/null and b/docs/img/logo.png differ") is True
    assert _scan(monkeypatch, "Binary files a/x/Font.WOFF2 and b/x/Font.WOFF2 differ") is True
    assert _scan(monkeypatch, "Binary files /dev/null and b/.work/review11.err differ") is None
    assert _scan(monkeypatch, "Binary files /dev/null and b/data/blob.bin differ") is None
    assert _scan(monkeypatch, "GIT binary patch\nliteral 10") is None
    assert _scan(monkeypatch, "Binary files /dev/null and b/a.png differ   \r") is True, (
        "trailing whitespace is trimmed"
    )
    assert _scan(monkeypatch, "Binary files /dev/null and b/a.bin differ\t") is None
    assert _scan(monkeypatch, "Binary files /dev/null and b/a.png changed") is None, "an unrecognised marker is refused"
    assert _scan(monkeypatch, "Binary files /dev/null differ") is None, "a marker with one path is refused"
    assert _scan(monkeypatch, '+ let marker = "GIT binary patch";') is True, "source text mentioning the marker is text"


def test_secret_gate_still_finds_a_secret_next_to_a_media_asset(monkeypatch):
    token = "ghp_" + "z" * 36
    patch = "Binary files /dev/null and b/a.png differ\n+" + token
    assert _scan(monkeypatch, patch) is False


class _Client:
    actor_urn = "urn:agent:test"

    def __init__(self, *, duplicate=False):
        self.specs = []
        self._duplicate = duplicate

    def submit_job(self, spec):
        from hive.cp import bus_client

        if self._duplicate:
            raise bus_client.BusCallError("dedup", detail="duplicate")
        self.specs.append(spec)
        return {"id": "refresh-1"}


def _run_with(client, entry, row):
    return asyncio.run(live_mergetrain.merge(client, entry, row))


def test_a_non_fast_forward_queues_one_refresh_of_the_same_branch(_port):
    _port._ancestor = False
    client = _Client()
    out = _run_with(client, _entry(), _row(head_branch="hv/feature"))
    assert out["refresh_submitted"] is True and out["ok"] is True
    (spec,) = client.specs
    assert spec["head_branch"] == "hv/feature" and spec["base_branch"] == "deploy/integrate-20261017"
    assert spec["parent_job_id"] == "j1" and spec["kind"] == "build:zeroclaw" and spec["eligible_kinds"] == ["zeroclaw"]
    assert spec["idempotency_key"] == f"refresh:j1:{OLD}"
    assert live_mergetrain.REFRESH_MARKER in spec["description"]
    assert "fast_forward" not in [c[0] for c in _port.calls], "a refresh never moves the target"


def test_a_second_refresh_for_the_same_target_tip_is_a_refusal_not_a_duplicate(_port):
    _port._ancestor = False
    with pytest.raises(live_registry.Refused) as exc:
        _run_with(_Client(duplicate=True), _entry(), _row(head_branch="hv/feature"))
    assert str(exc.value) == "refresh_open"


def test_a_row_without_a_branch_cannot_be_refreshed(_port):
    _port._ancestor = False
    with pytest.raises(live_registry.Refused) as exc:
        _run_with(_Client(), _entry(), _row())
    assert str(exc.value) == "not_fast_forward"


def test_refreshes_of_one_branch_are_capped_per_day(_port, monkeypatch):
    """Live 2026-11-06: freebuff/FB89-20261101 got a new refresh for every new target tip and six of them
    failed in a row (zero commits, infra).  At most REFRESH_CAP_PER_DAY submissions per branch per day."""
    _port._ancestor = False
    live_mergetrain._REFRESH_SUBMITTED.clear()
    clock = [1_000_000.0]
    monkeypatch.setattr(live_mergetrain.time, "time", lambda: clock[0])
    client = _Client()
    for _ in range(live_mergetrain.REFRESH_CAP_PER_DAY):
        assert _run_with(client, _entry(), _row(head_branch="hv/loop"))["refresh_submitted"] is True
        clock[0] += 60
    with pytest.raises(live_registry.Refused) as exc:
        _run_with(client, _entry(), _row(head_branch="hv/loop"))
    assert str(exc.value) == "refresh_cap"
    assert len(client.specs) == live_mergetrain.REFRESH_CAP_PER_DAY
    # another branch is not affected
    assert _run_with(client, _entry(), _row(head_branch="hv/other"))["refresh_submitted"] is True
    # a day later the branch may be refreshed again
    clock[0] += live_mergetrain.REFRESH_CAP_WINDOW_S + 1
    assert _run_with(client, _entry(), _row(head_branch="hv/loop"))["refresh_submitted"] is True
    live_mergetrain._REFRESH_SUBMITTED.clear()


def test_a_refused_duplicate_does_not_count_against_the_cap(_port, monkeypatch):
    _port._ancestor = False
    live_mergetrain._REFRESH_SUBMITTED.clear()
    for _ in range(live_mergetrain.REFRESH_CAP_PER_DAY + 1):
        with pytest.raises(live_registry.Refused):
            _run_with(_Client(duplicate=True), _entry(), _row(head_branch="hv/dup"))
    assert _run_with(_Client(), _entry(), _row(head_branch="hv/dup"))["refresh_submitted"] is True
    live_mergetrain._REFRESH_SUBMITTED.clear()
