"""With remediation OFF the doctor still owes the board its DIAGNOSIS.

Cycle 150 asked the operator: should the doctor write `doctor_next` while
`remediate` is off? The live board showed the cost -- 27 of 28 rows with no
`doctor_next` -- and the operator has not answered, so the feature lands INERT
behind a switch:

    HIVE_DOCTOR_LABELS_WHEN_DISABLED=1

When it is set and remediation is off, the closure sweep becomes the ONE
sanctioned pass it otherwise refuses (`refused: HIVE_DOCTOR_REMEDIATE=0`), and
it runs `dry_run` + `labels_only`: it may write ONE key, the next-step label,
and nothing else (no review_state, no merge_ready, no approval demotion, no
submission). Unset, behaviour is exactly as today.
"""

from __future__ import annotations

import pytest

from hive.workers import doctor_closure


class _State:
    """The durable store the sweep requires: loaded, persisting, in memory."""

    loaded_ok = True
    persist_ok = True

    def __init__(self):
        self.values: dict = {}

    def value(self, key, default=None):
        return self.values.get(key, default)

    def set_value(self, key, value, ttl=None):
        self.values[key] = value


@pytest.fixture
def remediation_off(monkeypatch):
    monkeypatch.setattr(doctor_closure.dr, "REMEDIATE_ENABLED", False)
    return doctor_closure.dr


# ---- the switch ------------------------------------------------------------


def test_the_switch_is_off_by_default():
    assert doctor_closure.labels_when_disabled({}) is False


@pytest.mark.parametrize("value", ["1", "true", "TRUE", "yes", "on"])
def test_the_switch_accepts_the_true_spellings(value):
    assert doctor_closure.labels_when_disabled({doctor_closure.LABELS_WHEN_DISABLED_ENV: value}) is True


@pytest.mark.parametrize("value", ["0", "false", "no", "off", "", "maybe"])
def test_the_switch_rejects_everything_else(value):
    assert doctor_closure.labels_when_disabled({doctor_closure.LABELS_WHEN_DISABLED_ENV: value}) is False


# ---- the runner's gate: labels only while remediation is off --------------


def test_the_runner_labels_only_when_remediation_is_off(monkeypatch):
    from hive.workers import doctor

    monkeypatch.delenv(doctor_closure.LABELS_WHEN_DISABLED_ENV, raising=False)
    assert doctor._closure_labels_only(enabled=False) is False, "unset switch never labels"
    monkeypatch.setenv(doctor_closure.LABELS_WHEN_DISABLED_ENV, "1")
    assert doctor._closure_labels_only(enabled=False) is True
    assert doctor._closure_labels_only(enabled=True) is False, "a live doctor already labels every row"


# ---- the remediation-off entry reaches the closure ------------------------


def test_remediation_off_without_the_switch_refuses_at_the_entry(monkeypatch):
    from hive.workers import doctor

    monkeypatch.setattr(doctor.doctor_remediation, "REMEDIATE_ENABLED", False)
    monkeypatch.delenv(doctor_closure.LABELS_WHEN_DISABLED_ENV, raising=False)
    assert doctor.run_remediation_sweep() == {
        "enabled": False,
        "applied": 0,
        "reason": "HIVE_DOCTOR_REMEDIATE=0",
    }


def test_remediation_off_with_the_switch_runs_one_dry_labels_only_closure(monkeypatch):
    from types import SimpleNamespace

    from hive.workers import doctor

    monkeypatch.setattr(doctor.doctor_remediation, "REMEDIATE_ENABLED", False)
    monkeypatch.setenv(doctor_closure.LABELS_WHEN_DISABLED_ENV, "1")
    monkeypatch.setattr(doctor, "STATE", SimpleNamespace(loaded_ok=True, persist_ok=True))
    seen: dict = {}

    def fake_closure(**kwargs):
        seen.update(kwargs)
        return {"labelled": 1}

    monkeypatch.setattr(doctor, "run_closure_sweep", fake_closure)
    out = doctor.run_remediation_sweep()
    assert seen["labels_only"] is True
    assert seen["dry_run"] is True, "a labels pass can never act"
    assert out["enabled"] is False
    assert out["closure"] == {"labelled": 1}


def test_remediation_off_with_the_switch_still_needs_the_durable_store(monkeypatch):
    from types import SimpleNamespace

    from hive.workers import doctor

    monkeypatch.setattr(doctor.doctor_remediation, "REMEDIATE_ENABLED", False)
    monkeypatch.setenv(doctor_closure.LABELS_WHEN_DISABLED_ENV, "1")
    monkeypatch.setattr(doctor, "STATE", SimpleNamespace(loaded_ok=False, persist_ok=True))
    with pytest.raises(RuntimeError, match="labels-only refused"):
        doctor.run_remediation_sweep()


# ---- with remediation off, only labels_only may run -----------------------


def _sweep(**over):
    patches: list[dict] = []

    def patch_result(row, updates):
        patches.append(dict(updates))
        return True

    kwargs = dict(
        rows=[{"id": "j1", "kind": "build:zeroclaw", "status": "needs-review", "repo": "zeroclaw", "result": {}}],
        state=_State(),
        children=lambda row: [],
        pick=lambda row: [],
        submit=lambda row, route, attempt: "",
        patch_result=patch_result,
        publish=lambda topic, body: None,
    )
    kwargs.update(over)
    summary = doctor_closure.closure_sweep(**kwargs)
    return summary, patches


def test_a_plain_sweep_with_remediation_off_still_refuses(remediation_off):
    summary, patches = _sweep(dry_run=True)
    assert summary.get("refused") == "HIVE_DOCTOR_REMEDIATE=0"
    assert patches == []


def test_labels_only_is_the_one_pass_allowed_while_remediation_is_off(remediation_off):
    summary, patches = _sweep(dry_run=True, labels_only=True)
    assert "refused" not in summary
    assert patches, "a needs-review row earns a next-step label"
    assert summary.get("labelled", 0) == 1


# ---- labels_only writes exactly one key -----------------------------------


def test_labels_only_writes_the_next_step_and_nothing_else(remediation_off):
    summary, patches = _sweep(dry_run=True, labels_only=True)
    for update in patches:
        assert set(update) == {doctor_closure.DOCTOR_NEXT_KEY}, update
    assert summary.get("labelled", 0) == 1


def test_labels_only_is_not_a_licence_to_act(remediation_off):
    """No approval field, no review_state and no submission ever move."""
    summary, patches = _sweep(dry_run=True, labels_only=True)
    assert summary.get("submitted", 0) == 0
    for update in patches:
        assert doctor_closure.MERGE_READY_KEY not in update
        assert "review_state" not in update


def test_a_failed_row_is_still_never_patched(remediation_off):
    """A PATCH would stamp a new *ended_at* on a terminal row (2026-11-03).

    This is why the 12 failed rows on the live board carry no `doctor_next`:
    their classification lives in `failed_next` in the sweep summary, and
    labels_only does not change that rule.
    """
    patches: list[dict] = []
    summary = doctor_closure.closure_sweep(
        rows=[{"id": "j2", "kind": "build:zeroclaw", "status": "failed", "repo": "zeroclaw", "result": {}}],
        state=_State(),
        children=lambda row: [],
        pick=lambda row: [],
        submit=lambda row, route, attempt: "",
        patch_result=lambda row, updates: patches.append(dict(updates)) or True,
        publish=lambda topic, body: None,
        dry_run=True,
        labels_only=True,
    )
    assert patches == []
    assert summary.get("labelled", 0) == 0
