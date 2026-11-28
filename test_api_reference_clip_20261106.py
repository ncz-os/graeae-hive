"""The API reference clips a long handler description at a WORD boundary."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from scripts.gen_api_reference import _clip  # noqa: E402


def test_a_short_description_is_unchanged():
    assert _clip("hand it back", 200) == "hand it back"


def test_a_long_description_is_cut_at_a_word_boundary_with_an_ellipsis():
    text = "word " * 100
    out = _clip(text, 50)
    assert out.endswith("…")
    assert not out[:-1].endswith(" ")
    assert out[:-1].split()[-1] == "word", "a partial word is never emitted"
    assert len(out) <= 51


def test_a_very_long_single_word_is_still_bounded():
    out = _clip("x" * 500, 30)
    assert len(out) <= 31 and out.endswith("…")


def _handler_line(doc: str, handler: str) -> str:
    return next(ln for ln in doc.splitlines() if ln.startswith(f"Handler: `{handler}`"))


def test_the_requeue_route_documents_the_dedup_conflict():
    doc = (Path(__file__).resolve().parent / "docs" / "API_REFERENCE.md").read_text()
    line = _handler_line(doc, "admin_requeue_jobs")
    assert "skipped_conflict" in line, "the operator page must say a batch survives one job's conflict"


def test_the_review_route_documents_the_stale_re_review():
    doc = (Path(__file__).resolve().parent / "docs" / "API_REFERENCE.md").read_text()
    line = _handler_line(doc, "admin_submit_review")
    assert "OLDER head" in line, "the operator page must say a stale approval is re-reviewed"


def test_the_committed_reference_matches_the_generator():
    """`--check` was green only against a temp file; the COMMITTED doc had drifted.

    The tip shipped a hand-added pagination row (`GET /v1/cp/decisions`) that the
    generator did not emit, so `scripts/gen_api_reference.py --check` failed there
    while the suite stayed green. This pins the file itself.
    """
    from scripts.gen_api_reference import main as gen_main

    doc = Path(__file__).resolve().parent / "docs" / "API_REFERENCE.md"
    assert gen_main(["--check", "--out", str(doc)]) == 0, "docs/API_REFERENCE.md drifted from its generator"
