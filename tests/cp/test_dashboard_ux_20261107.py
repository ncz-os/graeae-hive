"""Dashboard UX quick wins (2026-11-07, item 8): phone text/tap size and form placement."""

from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def test_body_text_is_16_px():
    css = (ROOT / "static" / "dashboard.css").read_text()
    assert "font-size:16px" in css
    assert "min-height:44px" in css


def test_the_new_job_form_is_below_the_health_answer():
    html = (ROOT / "dashboard.html").read_text()
    assert html.count('id="submit-wrap"') == 1
    assert html.index('id="status-strip"') < html.index('id="submit-wrap"')


def test_the_control_loops_summary_is_one_line_in_the_panel_header():
    # 2026-11-12 (tabs): the Control loops drill-down joined the Control plane panel; its one-line mode
    # summary is the panel header and the loops table is the panel's Loops view
    html = (ROOT / "dashboard.html").read_text()
    js = (ROOT / "static" / "dashboard.js").read_text()
    head = html[html.index('id="cp-panel"') : html.index('id="cp-views"')]
    assert 'id="cp-summary"' in head
    assert 'id="cp-panel-notes"' in head
    assert html.index('id="cp-view-loops"') < html.index('id="cp-loops"') < html.index('id="cp-view-decisions"')
    assert "not acting" in js


def test_mnemos_cards_and_lane_bodies_are_collapsed_by_default():
    html = (ROOT / "dashboard.html").read_text()
    js = (ROOT / "static" / "dashboard.js").read_text()
    assert '<details id="mns-details">' in html
    assert "lsEl('details','lane-body')" in js


def test_a_failed_or_stale_feed_is_named_not_a_healthy_zero():
    js = (ROOT / "static" / "dashboard.js").read_text()
    assert "unavailable as of" in js
    assert "stale as of" in js
