"""A dead-letter move the bus did not perform is a failed call, never an executed decision (2026-11-11).

Measured on the dlq_sweep loop: ten ``dlq_needs_review`` calls answered
``not_found`` and one ``skipped_conflict``; every one was recorded
``executed: true`` and the seen window (``HIVE_CP_DLQ_SEEN_TTL``, six hours)
then explained the row away while nothing had changed on the bus.
"""

from __future__ import annotations

import pytest

from hive.cp import live_registry


class Client:
    def __init__(self, response):
        self.response = response
        self.calls: list[tuple] = []

    def requeue(self, job_id, reason, **kwargs):
        self.calls.append(("requeue", job_id, reason, kwargs))
        return self.response

    def reclassify(self, job_ids, status, reason, **kwargs):
        self.calls.append(("reclassify", list(job_ids), status, reason, kwargs))
        return self.response


def test_a_dead_letter_re_tag_the_bus_did_not_perform_is_not_executed():
    """The bus answered not_found / skipped_conflict and the decision was recorded executed (the seen window
    then hid the row for six hours): a move that did not move is a failed call."""
    entry = {"job_id": "dl1", "rule": "dead_letter_remediation", "action": "dlq_needs_review"}
    row = {"job_id": "dl1", "status": "dead-letter", "repo": "graeae-hive"}
    for bucket in ("not_found", "skipped_conflict"):
        client = Client({"ok": [], "not_found": [], "skipped_conflict": [], bucket: ["dl1"]})
        with pytest.raises(live_registry.NotMoved) as exc:
            live_registry.mark_dead_letter_needs_review(client, entry, row)
        assert bucket in str(exc.value)
    moved = Client({"ok": ["dl1"], "not_found": []})
    assert live_registry.mark_dead_letter_needs_review(moved, entry, row)["ok"] == ["dl1"]
    requeued = Client({"ok": [], "skipped_retry_budget": ["dl1"]})
    with pytest.raises(live_registry.NotMoved):
        live_registry.resubmit_dead_letter(requeued, {**entry, "action": "resubmit_dead_letter"}, row)
