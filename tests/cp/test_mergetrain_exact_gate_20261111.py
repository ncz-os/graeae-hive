"""The merge train's secret check uses the exact-value gate when configured (operator 2026-11-11)."""

from __future__ import annotations

import pytest

from hive.cp import live_mergetrain

OLD, HEAD = "a" * 40, "b" * 40
FIXTURE = '+        ("postgresql://u:p@h:5432/db", "_PostgresBackend"),'


class _Gate:
    def __init__(self, hit_on=()):
        self.hit_on = tuple(hit_on)

    def scan_text(self, text, report):
        return any(value in text for value in self.hit_on)


def _patch(path, line):
    return f"diff --git a/{path} b/{path}\n--- a/{path}\n+++ b/{path}\n@@ -0,0 +1 @@\n{line}\n"


@pytest.fixture
def port(monkeypatch):
    def make(patch, gate):
        p = live_mergetrain.SshMergePort(host="test.invalid")
        monkeypatch.setattr(p, "_git", lambda *args: patch)
        monkeypatch.setattr(live_mergetrain, "exact_value_gate", lambda env=None: gate)
        return p.secrets_clean("mnemos", OLD, HEAD)

    return make


def test_fixture_credential_in_tests_passes_with_the_gate(port):
    assert port(_patch("tests/test_dsn.py", FIXTURE), _Gate()) is True


def test_fixture_credential_outside_tests_still_blocks(port):
    assert port(_patch("mnemos/db/dsn.py", FIXTURE), _Gate()) is False


def test_negative_control_without_the_gate_the_pattern_scanner_blocks_tests_too(port):
    assert port(_patch("tests/test_dsn.py", FIXTURE), None) is False


def test_a_known_secret_value_blocks_even_in_tests(port):
    assert port(_patch("tests/test_x.py", "+token = 'realvalue'"), _Gate(hit_on=("realvalue",))) is False


def test_test_path_rules():
    assert live_mergetrain._is_test_path("tests/cp/test_a.py")
    assert live_mergetrain._is_test_path("pkg/fixtures/data.json")
    assert live_mergetrain._is_test_path("src/foo/test_bar.py")
    assert live_mergetrain._is_test_path("src/foo/bar_test.py")
    assert not live_mergetrain._is_test_path("hive/cp/tests_helper.py")
    assert not live_mergetrain._is_test_path("")


def test_unconfigured_gate_is_none():
    assert live_mergetrain.exact_value_gate({}) is None


@pytest.mark.parametrize(
    "name",
    [
        live_mergetrain.SECRET_GATE_MODULE_ENV,
        live_mergetrain.SECRET_GATE_HASHSET_ENV,
        live_mergetrain.SECRET_GATE_KEY_ENV,
    ],
)
def test_a_partly_configured_gate_is_none(tmp_path, name):
    """All three settings or nothing: a gate with a module but no key (or no hashset) cannot HMAC anything."""
    env = {
        live_mergetrain.SECRET_GATE_MODULE_ENV: str(tmp_path / "gate.py"),
        live_mergetrain.SECRET_GATE_HASHSET_ENV: str(tmp_path / "h.json"),
        live_mergetrain.SECRET_GATE_KEY_ENV: str(tmp_path / "key"),
    }
    env.pop(name)
    assert live_mergetrain.exact_value_gate(env) is None


def test_without_the_gate_the_merge_fails_closed_as_secret_gate_not_clean(monkeypatch):
    """End to end: no exact-value gate, a fixture credential in a test path, the handler refuses the merge.

    The pattern scanner blocks everything the gate would have waved through, and the refusal label is the
    handler's ``secret_gate_not_clean`` -- the same label as a real hit, never a merge on a guess.
    """
    import asyncio

    from hive.cp import live_registry

    port = live_mergetrain.SshMergePort(host="test.invalid")
    monkeypatch.setattr(port, "_git", lambda *args: _patch("tests/test_dsn.py", FIXTURE))
    monkeypatch.setattr(live_mergetrain, "exact_value_gate", lambda env=None: None)
    monkeypatch.setattr(port, "current", lambda repo, ref: OLD)
    monkeypatch.setattr(port, "is_ancestor", lambda repo, a, d: True)
    monkeypatch.setattr(port, "suite_green", lambda repo, tip: True)
    monkeypatch.setattr(port, "fast_forward", lambda *a: (_ for _ in ()).throw(AssertionError("never written")))
    live_mergetrain.set_port(port)
    entry = {
        "job_id": "j1",
        "action": "merge",
        "inputs": {
            "repo": "mnemos",
            "base_branch": "master",
            "apply": True,
            "approved_by": "operator",
            "review_approved": True,
        },
        "outcome": {"target": "master"},
    }
    try:
        with pytest.raises(live_registry.Refused) as exc:
            asyncio.run(live_mergetrain.merge(None, entry, {"job_id": "j1", "head_sha": HEAD, "head_branch": "hv/x"}))
    finally:
        live_mergetrain.set_port(None)
    assert str(exc.value) == "secret_gate_not_clean"


def test_unloadable_gate_falls_back_to_none(tmp_path):
    env = {
        live_mergetrain.SECRET_GATE_MODULE_ENV: str(tmp_path / "missing.py"),
        live_mergetrain.SECRET_GATE_HASHSET_ENV: str(tmp_path / "h.json"),
        live_mergetrain.SECRET_GATE_KEY_ENV: str(tmp_path / "key"),
    }
    assert live_mergetrain.exact_value_gate(env) is None
