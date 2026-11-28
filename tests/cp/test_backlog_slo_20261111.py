"""The doctor's backlog SLO as a control-plane alert (DOCTOR-RETIREMENT row 16, 2026-11-11).

Characterisation first: ``doctor_closure.backlog_stats`` + ``slo_check`` (the
retired closure sweep's SLO line) on bus-shaped needs-review rows, with the
publish and the durable state faked. Then the port: ``hive.cp.alerts.backlog_slo``
over lifecycle-shaped rows with the same thresholds names the same breaches,
and the alert store's dedup replaces the doctor's rate limit.
"""

from __future__ import annotations

import uuid

from hive.cp import alerts
from hive.workers import doctor_closure as dc

NOW = 1_794_433_000.0
H = 3600.0


def _uuid7(age_s: float) -> str:
    """A v7-shaped id whose timestamp is ``age_s`` ago (``row_started_at`` reads it)."""
    ms = int((NOW - age_s) * 1000)
    h = f"{ms:012x}7000" + "8000" + uuid.uuid4().hex[:12]
    return f"{h[:8]}-{h[8:12]}-{h[12:16]}-{h[16:20]}-{h[20:]}"


def _bus_row(
    age_s: float, *, kind: str = "build:zeroclaw", repo: str = "graeae-hive", owner: str | None = None
) -> dict:
    row = {
        "id": _uuid7(age_s),
        "kind": kind,
        "status": "needs-review",
        "repo": repo,
        "head_branch": "hv/x-20261111",
        "result": {"head_sha": "a" * 40},
    }
    if owner:
        row["result"]["doctor_next"] = {"reason": "waiting", "action": "x", "owner": owner}
    return row


class _State:
    def __init__(self):
        self.values: dict = {}

    def value(self, key, default=None):
        return self.values.get(key, default)

    def set_value(self, key, value, ttl):
        self.values[key] = value


def test_doctor_slo_breaches_on_size_and_age_and_rate_limits_the_alarm():
    rows = [_bus_row(600.0) for _ in range(dc.SLO_MAX_ROWS + 1)]
    rows.append(_bus_row(dc.SLO_MAX_AGE_SEC + H))  # one old row
    rows.append(_bus_row(dc.SLO_MAX_AGE_SEC + 2 * H, owner="operator"))  # owner-wait: never ages
    rows.append(_bus_row(600.0, kind="review:build:zeroclaw"))  # a report: never counted
    rows.append(_bus_row(600.0, repo="riskyeats"))  # lane B: another lane's
    waits = lambda r: ((r["result"].get("doctor_next") or {}).get("owner") or "") in dc.WAITING_OWNERS  # noqa: E731
    stats = dc.backlog_stats(rows, now=NOW, owner_wait=waits)
    assert stats["size"] == dc.SLO_MAX_ROWS + 3 and stats["reports"] == 1
    # the owner-wait row is counted in the size but never ages the SLO
    assert round(stats["oldest_age_sec"]) == round(dc.SLO_MAX_AGE_SEC + H)
    assert stats["owners"] == {"none": dc.SLO_MAX_ROWS + 2, "operator": 1}
    published: list = []
    state = _State()
    verdict = dc.slo_check(
        stats, merge_pass_age=10.0, state=state, publish=lambda t, p: published.append((t, p)), now=NOW
    )
    assert set(verdict["breaches"]) >= {"backlog_size", "backlog_age"} and verdict["published"] == "alarm"
    assert published[0][0] == dc.SLO_TOPIC and published[0][1]["state"] == "alarm"
    again = dc.slo_check(
        stats, merge_pass_age=10.0, state=state, publish=lambda t, p: published.append((t, p)), now=NOW + 60
    )
    assert again["published"] is None and len(published) == 1  # rate limited inside SLO_ALARM_INTERVAL_SEC


def _lc(state: str, age_s: float, *, kind: str = "build:zeroclaw", repo: str = "graeae-hive") -> dict:
    return {"job_id": _uuid7(age_s), "state": state, "entered_at": NOW - age_s, "repo": repo, "kind": kind}


def test_the_alert_names_the_doctors_breaches_over_lifecycle_rows():
    rows = [_lc("awaiting_review", 600.0) for _ in range(dc.SLO_MAX_ROWS + 1)]
    rows.append(_lc("merge_ready", dc.SLO_MAX_AGE_SEC + H))
    rows.append(_lc("needs_human", dc.SLO_MAX_AGE_SEC + 5 * H))  # a person owns it: never ages the SLO
    rows.append(_lc("in_review", 600.0, kind="review:build:zeroclaw"))  # a report row
    rows.append(_lc("awaiting_review", 600.0, repo="riskyeats"))  # lane B
    rows.append(_lc("authoring", 9 * H))  # the worker's, not backlog
    rows.append(_lc("merged", 9 * H))  # terminal
    out = alerts.backlog_slo(rows, now=NOW)
    assert len(out) == 1
    alert = out[0]
    assert alert["kind"] == "backlog_slo" and alert["key"] == "needs_review_backlog" and alert["kind"] in alerts.KINDS
    details = alert["details"]
    assert details["breaches"] == ["backlog_size", "backlog_age"]
    # the human-owned row is counted in the size (the doctor counted it too) but never ages the SLO
    assert details["size"] == dc.SLO_MAX_ROWS + 3 and details["max_rows"] == dc.SLO_MAX_ROWS
    assert round(details["oldest_age_s"]) == round(dc.SLO_MAX_AGE_SEC + H)
    assert details["reports"] == 1 and details["waiting"] == 1
    assert details["states"]["awaiting_review"] == dc.SLO_MAX_ROWS + 1
    assert alert["severity"] == "high"


def test_no_breach_no_alert_and_the_thresholds_are_the_doctors(monkeypatch):
    rows = [_lc("awaiting_review", 600.0) for _ in range(3)]
    assert alerts.backlog_slo(rows, now=NOW) == []
    assert alerts.backlog_slo([], now=NOW) == []
    out = alerts.backlog_slo(rows, now=NOW, max_rows=2)
    assert out and out[0]["details"]["breaches"] == ["backlog_size"] and out[0]["severity"] == "medium"
    out = alerts.backlog_slo([_lc("stale_approval", 5 * H)], now=NOW, max_age_s=H)
    assert out and out[0]["details"]["breaches"] == ["backlog_age"]
    assert alerts.backlog_slo([_lc("stale_base", 50 * H)], now=NOW, max_age_s=H) == []  # human-owned: waits
