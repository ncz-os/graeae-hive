import asyncio

import pytest

from hive.cp import live_mergetrain, live_registry


class Port:
    def __init__(self):
        self.calls = []

    def current(self, repo, target):
        self.calls.append(("current", target))
        return "a" * 40

    def is_ancestor(self, repo, old, head):
        self.calls.append(("is_ancestor",))
        return True

    def suite_green(self, repo, head):
        return True

    def secrets_clean(self, repo, old, head):
        return True

    def fast_forward(self, repo, target, head, old):
        self.calls.append(("update-ref", target))
        return head

    def merge_candidate(self, *args, **kwargs):
        self.calls.append(("merge_candidate",))
        return "c" * 40

    def land_candidate(self, *args, **kwargs):
        self.calls.append(("land_candidate",))
        return "c" * 40


class UnknownAncestryPort(Port):
    def __init__(self, answers):
        super().__init__()
        self.answers = iter(answers)

    def ancestor_state(self, repo, ancestor, descendant):
        self.calls.append(("ancestor_state", ancestor, descendant))
        return next(self.answers)


class UnreadableRefPort(UnknownAncestryPort):
    """The branch ref cannot be read; ancestry answers come from the iterator."""

    def current(self, repo, target):
        self.calls.append(("current", target))
        raise live_mergetrain.PortUnavailable("transport failure")


class RaisingAncestryPort(Port):
    """A port whose ``ancestor_state`` raises a transport failure for every
    comparison -- the tri-state API must map that to ``False`` (not merged),
    never to ``None`` (unknown)."""

    def ancestor_state(self, repo, ancestor, descendant):
        self.calls.append(("ancestor_state", ancestor, descendant))
        raise live_mergetrain.PortUnavailable("ssh: connection refused")


class SubmitClient:
    actor_urn = "test-actor"

    def __init__(self):
        self.submitted = []

    def submit_job(self, spec):
        self.submitted.append(spec)
        return {"job_id": "refresh-job"}


def _entry(target):
    return {
        "job_id": "j1",
        "inputs": {"repo": "graeae-hive", "base_branch": target, "apply": True,
                   "approved_by": "operator", "review_approved": True},
        "outcome": {"target": target},
    }


def _row():
    return {"head_sha": "b" * 40, "head_branch": "hv/work"}


def test_rollout_line_is_refused_before_any_port_read_or_write(monkeypatch):
    monkeypatch.delenv(live_mergetrain.MERGE_PROTECTED_TARGETS_ENV, raising=False)
    port = Port()
    live_mergetrain.set_port(port)
    try:
        with pytest.raises(live_registry.Refused, match="protected_target"):
            asyncio.run(live_mergetrain.merge(None, _entry("rollout/hive-worker-line-20261101"), _row()))
        assert port.calls == []
    finally:
        live_mergetrain.set_port(None)


def test_deploy_and_main_still_merge_and_custom_patterns_are_supported(monkeypatch):
    monkeypatch.delenv(live_mergetrain.MERGE_PROTECTED_TARGETS_ENV, raising=False)
    port = Port()
    live_mergetrain.set_port(port)
    try:
        result = asyncio.run(live_mergetrain.merge(None, _entry("main"), _row()))
        assert result["sha"] == "b" * 40
        assert ("update-ref", "main") in port.calls
        result = asyncio.run(live_mergetrain.merge(None, _entry("deploy/integrate-20261017"), _row()))
        assert result["sha"] == "b" * 40
        assert ("update-ref", "deploy/integrate-20261017") in port.calls
        monkeypatch.setenv(live_mergetrain.MERGE_PROTECTED_TARGETS_ENV, "deploy/*")
        with pytest.raises(live_registry.Refused, match="protected_target"):
            asyncio.run(live_mergetrain.merge(None, _entry("deploy/integrate-20261017"), _row()))
    finally:
        live_mergetrain.set_port(None)


def test_literal_none_disables_default_patterns(monkeypatch):
    monkeypatch.setenv(live_mergetrain.MERGE_PROTECTED_TARGETS_ENV, "none")
    port = Port()
    live_mergetrain.set_port(port)
    try:
        result = asyncio.run(live_mergetrain.merge(None, _entry("deploy/integrate-20261017"), _row()))
        assert result["sha"] == "b" * 40
    finally:
        live_mergetrain.set_port(None)


def test_candidate_path_checks_target_before_writing_candidate(monkeypatch):
    monkeypatch.delenv(live_mergetrain.MERGE_PROTECTED_TARGETS_ENV, raising=False)
    port = Port()
    with pytest.raises(live_registry.Refused, match="protected_target"):
        asyncio.run(live_mergetrain._merged_tree(
            port, None, _entry("rollout/x"), _row(), repo="graeae-hive", target="rollout/x",
            branch="hv/work", head="b" * 40, expected_old="a" * 40, job_id="j1",
        ))
    assert port.calls == []


@pytest.mark.parametrize("answers", [(None,), (False, False, None)])
def test_unknown_ancestry_refuses_without_refresh_or_candidate(monkeypatch, answers):
    monkeypatch.delenv(live_mergetrain.MERGE_PROTECTED_TARGETS_ENV, raising=False)
    monkeypatch.setattr(live_mergetrain, "_REFRESH_SUBMITTED", {})
    port = UnknownAncestryPort(answers)
    client = SubmitClient()
    live_mergetrain.set_port(port)
    try:
        with pytest.raises(live_registry.Refused, match="ancestry_unknown"):
            asyncio.run(live_mergetrain.merge(client, _entry("main"), _row()))
        assert client.submitted == []
        assert live_mergetrain._REFRESH_SUBMITTED == {}
        assert not any(call[0] in {"merge_candidate", "land_candidate", "update-ref"} for call in port.calls)
    finally:
        live_mergetrain.set_port(None)


def test_standalone_refresh_refuses_unknown_ancestry_before_submission(monkeypatch):
    monkeypatch.setattr(live_mergetrain, "_REFRESH_SUBMITTED", {})
    port = UnknownAncestryPort([None, False])
    client = SubmitClient()
    live_mergetrain.set_port(port)
    try:
        with pytest.raises(live_registry.Refused, match="ancestry_unknown"):
            live_mergetrain._submit_refresh(
                client, _row(), repo="graeae-hive", target="main", target_tip="a" * 40, job_id="j1"
            )
        assert client.submitted == []
        assert live_mergetrain._REFRESH_SUBMITTED == {}
    finally:
        live_mergetrain.set_port(None)


def test_unreadable_ref_does_not_block_a_legitimate_refresh(monkeypatch):
    """An unreadable branch ref (transport failure) is never proof of a merge
    and never read as unknown: the refresh still fires based on the job head."""
    monkeypatch.setattr(live_mergetrain, "_REFRESH_SUBMITTED", {})
    port = UnreadableRefPort([False])  # job head comparison answers False (not merged)
    client = SubmitClient()
    live_mergetrain.set_port(port)
    try:
        out = live_mergetrain._submit_refresh(
            client, _row(), repo="graeae-hive", target="main", target_tip="a" * 40, job_id="j1"
        )
        assert out["refresh_submitted"] is True
        assert len(client.submitted) == 1
    finally:
        live_mergetrain.set_port(None)


def test_unreadable_ref_does_not_block_a_proven_merge(monkeypatch):
    """When the job head is proven merged, the unreadable ref does not block
    settlement: ``_heads_already_merged`` returns True."""
    port = UnreadableRefPort([True])  # job head comparison answers True
    assert live_mergetrain._heads_already_merged(port, "repo", "hv/work", "b" * 40, "a" * 40) is True


def test_transport_failure_in_ancestor_state_is_never_unknown(monkeypatch):
    """The tri-state ``ancestor_state`` raises ``PortUnavailable`` for transport
    failures; the merge-train decision must map that to ``False`` (not merged),
    not ``None`` (unknown), so it never refuses with ``ancestry_unknown`` and
    never blocks a genuinely due refresh."""
    port = RaisingAncestryPort()
    # Direct check: the helper folds the raised transport failure to False
    assert live_mergetrain._ancestor_state(port, "repo", "a" * 40, "b" * 40) is False
    # Through the merged-check: not merged, not unknown
    assert live_mergetrain._heads_already_merged(port, "repo", "hv/work", "b" * 40, "a" * 40) is False
