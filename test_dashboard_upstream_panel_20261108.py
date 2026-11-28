"""The dashboard shows an "Upstream PRs" panel (INBOX 26 part 1).

A filed PR must be "shown in a new dashboard panel 'Upstream PRs' (URL, repo,
opened-at, last-checked, upstream state ..., days open)". The panel reads
``GET /v1/cp/upstream`` (the read-only panel feed), hides itself when the bus
does not serve the feed or the list is empty, and renders the URL as a link
without ever writing anything.
"""

from __future__ import annotations

from pathlib import Path

HERE = Path(__file__).resolve().parent
JS = (HERE / "static" / "dashboard.js").read_text(encoding="utf-8")


def test_the_panel_reads_the_upstream_feed():
    assert "upstream panel" in JS.lower(), "the panel block is named"
    assert "/v1/cp/upstream" in JS, "the panel reads its own read-only feed"


def test_the_panel_renders_the_fields_the_item_names():
    for needle in ("days_open", "last_checked", "opened_at", "rework_count"):
        assert needle in JS, f"panel field {needle} is rendered"
    assert "Upstream PRs" in JS, "the panel title is the operator's name"


def test_the_panel_hides_when_there_is_nothing_to_show():
    i = JS.lower().index("upstream panel")
    block = JS[max(0, i - 200) : i + 4000]
    assert "hide" in block.lower() or "display" in block.lower() or "hidden" in block.lower()
    assert "cpUpstream" in block, "the panel renders the snapshot's feed, not hard-coded data"
