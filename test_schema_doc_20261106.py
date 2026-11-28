"""docs/SCHEMA.md is generated; nothing pinned it to its generator.

The API reference drifted the same way until cycle 156 (a hand-added row the
generator never learned). `gen_schema_doc.py` rewrites the GENERATED region of
`docs/SCHEMA.md` from the DDL sources, but there was no drift check and no test:
a DDL change could ship with a stale schema page and the suite would stay green.

Three pins:

1. ``emit()`` is deterministic;
2. the committed page equals what the generator produces from the current
   sources (the drift itself);
3. ``--check`` returns 0 on the committed page and 1 on a drifted copy.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from scripts import gen_schema_doc  # noqa: E402
from scripts.gen_schema_doc import main, rendered  # noqa: E402

DOC = Path(__file__).resolve().parent / "docs" / "SCHEMA.md"


def test_emit_is_deterministic():
    assert gen_schema_doc.emit() == gen_schema_doc.emit()


def test_the_committed_page_matches_its_generator():
    text = DOC.read_text()
    assert rendered(text) == text, "docs/SCHEMA.md drifted from scripts/gen_schema_doc.py"


def test_check_passes_on_the_committed_page():
    assert main(["--check"]) == 0


def _doc_in(tmp_path) -> Path:
    """main() reads ``ROOT / "docs" / "SCHEMA.md"`` -- the fixture must land there."""
    target = tmp_path / "docs" / "SCHEMA.md"
    target.parent.mkdir(parents=True, exist_ok=True)
    return target


def test_check_passes_on_a_copy_that_matches(tmp_path, monkeypatch):
    """Proves the comparison is real: a clean copy passes, so --check is not always 1."""
    _doc_in(tmp_path).write_text(DOC.read_text())
    monkeypatch.setattr(gen_schema_doc, "ROOT", tmp_path)
    assert main(["--check"]) == 0


def test_check_fires_on_drift(tmp_path, monkeypatch):
    text = DOC.read_text()
    drifted = text.replace("| status |", "| STATUS-TYPO |", 1)
    assert drifted != text, "the fixture must actually change the page"
    _doc_in(tmp_path).write_text(drifted)
    monkeypatch.setattr(gen_schema_doc, "ROOT", tmp_path)
    assert main(["--check"]) == 1
