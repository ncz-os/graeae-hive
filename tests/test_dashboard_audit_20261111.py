"""Dashboard audit items 2026-11-11 (M21-M24, L8), pinned by regex over the static text."""

from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
JS = (ROOT / "static" / "dashboard.js").read_text()
CSS = (ROOT / "static" / "dashboard.css").read_text()


def _rule(selector: str) -> bool:
    return re.search(r"(^|[,\n])" + re.escape(selector) + r"\s*(\{|,)", CSS, re.M) is not None


def test_failed_completion_is_fetched_and_folded_into_failed():
    assert "opt('/v1/jobs?status=failed_completion&limit=50')" in JS
    assert "failed:jobsOf(r[8],'failed').concat(jobsOf(r[25],'failed_completion'))" in JS
    assert _rule(".badge-failed_completion") and _rule(".s-failed_completion")


def test_worker_kinds_are_a_set():
    assert "const WORKER_KINDS=new Set(['zeroclaw','hermes','openclaw','ic-engine']);" in JS
    assert "const isWorker=WORKER_KINDS.has(String(a.kind||''));" in JS
    assert "a.kind==='zeroclaw'" not in JS


def test_the_control_plane_panel_is_on_by_default():
    assert "cpPanel:String(window.HIVE_DASHBOARD_CP_PANEL??'1').trim()!=='0'," in JS
    assert "HIVE_DASHBOARD_CP_PANEL||'').trim()==='1'" not in JS


def test_lane_mode_badge_class_is_a_slug():
    assert "'dc-badge b-'+modeLabel.toLowerCase().replace(/[^a-z0-9]+/g,'-')" in JS
    assert _rule(".b-manual-merge")


def test_every_emitted_status_class_has_a_rule():
    for selector in (
        ".badge-needs-review",
        ".badge-dead-letter",
        ".s-dead-letter",
        ".h-stale",
        ".h-unknown",
        ".tqc-lane_b",
        ".wi-aborted",
    ):
        assert _rule(selector), selector


def test_rel_time_never_says_a_future_time_is_ago():
    assert "if(d<0)return untilTime(ts);" in JS
