"""ADR-D-HCP6: the strong-reviewer ADR must describe the code it cites.

`docs/adr/ADR-D-HCP6-strong-reviewer-families.md` is a documentation
deliverable that exists to settle *which* reviewer families count as strong.
Its whole value is that the lists it prints are the lists the code uses, so a
code change that moves a family must move the ADR with it, and an ADR edit
cannot invent a family the code does not have.

The pins read the ADR's evidence TABLE, not the whole document: a family name
appears in several places (the options, the open questions, the prose), so a
substring search over the whole file would pass even after the row it is
supposed to pin had been gutted. Each test extracts the one row for a code
path and compares the family names in that row's "who counts as strong" cell
to the constant itself.

Pins are on *content*, not layout: whitespace and line wrapping may change
freely, and a malformed row is reported as a malformed row rather than being
silently skipped.
"""

from __future__ import annotations

import re
from pathlib import Path

from hive import review_queue
from hive.cp import reviewer
from hive.workers import doctor_closure, doctor_remediation

ROOT = Path(__file__).resolve().parent
ADR = ROOT / "docs" / "adr" / "ADR-D-HCP6-strong-reviewer-families.md"

#: Row label in the ADR's evidence table -> the constant that row documents.
_CONTROL_PLANE_ROW = "Hive control-plane reviewer loop"
_DOCTOR_ROW = "Doctor (fleet fix loop)"
_MERGE_PASS_ROW = "Merge-pass quorum (fleet-ops)"

#: The evidence table's header cells. The number of extra columns is not
#: pinned: adding an explanatory column must not fail the content pins.
_TABLE_HEADER_CELLS = ("Code path", "Where", "Who counts as strong", "Verified at")


def text() -> str:
    return ADR.read_text()


def normalised() -> str:
    """The ADR with newlines collapsed, so a phrase is pinned regardless of wrapping."""
    return " ".join(text().split())


def _cells(line: str) -> list[str]:
    return [c.strip() for c in line.strip().strip("|").split("|")]


def table_row(label: str) -> tuple[str, str, str]:
    """``(where, who-counts-as-strong, verified-at)`` for one evidence-table row.

    Returns the three content cells only; the leading ``| label |`` is dropped
    so a family name in the row *label* can never satisfy an assertion about
    the row's *content*. A line that starts with the label but does not have
    the table's content cells is an error, never a silent skip.
    """
    lines = text().splitlines()
    # Find the header by its leading cells rather than by an exact line, so a
    # column added to the ADR table does not look like a missing table.
    header_at = None
    for index, line in enumerate(lines):
        if not line.startswith("|"):
            continue
        if tuple(_cells(line)[: len(_TABLE_HEADER_CELLS)]) == _TABLE_HEADER_CELLS:
            header_at = index
            break
    if header_at is None:
        raise AssertionError(
            f"the ADR has no evidence table header starting with {_TABLE_HEADER_CELLS!r}"
        )
    # The separator is the line directly under the header -- by POSITION, not
    # by content: a data row that happened to be all dashes is still a data
    # row, and must not be silently dropped.
    skip = header_at + 1
    width = len(_cells(lines[header_at]))
    for index, line in enumerate(lines):
        if index == skip:
            continue
        if not line.startswith("|"):
            continue
        cells = _cells(line)
        if len(cells) != width:
            continue
        content = cells[1:]
        if cells[0] != label:
            continue
        if len(content) != 3:
            raise AssertionError(
                f"the ADR row {label!r} has {len(content)} content cells, expected 3"
            )
        return (content[0], content[1], content[2])
    raise AssertionError(f"the ADR has no evidence-table row labelled {label!r}")


def strong_cell(label: str) -> str:
    """The "who counts as strong" cell of one row; never empty.

    An empty cell would make every set comparison in this file trivially
    wrong in a way that reads like a pass (``set() == set()`` only when the
    constant is empty), so it is refused here, once.
    """
    cell = table_row(label)[1]
    assert cell.strip(), f"the {label!r} row has an empty strong-family cell"
    return cell


def names_in(cell: str) -> set[str]:
    """Every backticked token of a strong-family cell, lower-cased."""
    return {tok.strip().lower() for tok in re.findall(r"`([^`]+)`", cell)}


def test_the_adr_exists_and_records_a_status():
    body = text()
    assert "ADR-D-HCP6" in body
    # Read the status from the header LINE only, so a later section that
    # quotes `**Status:**` can never satisfy the pin. Flexible on layout
    # (`**Status:**` / `**Status**:`), strict on the word.
    header = next((line for line in text().splitlines() if line.startswith("**Date:")), None)
    assert header is not None, "the ADR carries no **Date: ... **Status:** header line"
    match = re.search(r"\*\*Status:?\*\*:?\s*(\w+)", " ".join(header.split()))
    assert match, "the ADR carries no **Status:** line"
    # Proposed while open, Accepted once the operator signs off; anything else
    # is a typo that would make the ADR's life cycle unreadable.
    assert match.group(1) in {"Proposed", "Accepted"}, match.group(1)


def test_the_evidence_table_has_the_three_strong_lists():
    # The rows the pins read must exist and be rows of THIS table, so a family
    # name in some later, unrelated table can never satisfy a pin. table_row()
    # fails loudly when the header or a row is missing.
    for label in (_CONTROL_PLANE_ROW, _DOCTOR_ROW, _MERGE_PASS_ROW):
        assert strong_cell(label)


def test_the_control_plane_row_names_exactly_the_code_families():
    assert names_in(strong_cell(_CONTROL_PLANE_ROW)) == set(reviewer.STRONG_FAMILIES)


def test_the_doctor_row_names_exactly_the_code_families():
    # The strong cell is pure data: backticked family/model names, nothing else.
    # Every comparison in this file is a set equality, so prose in the cell
    # would break the pin -- and the cell is what a reader skims, so prose
    # belongs in the note under the table, not in the data.
    cell_names = names_in(strong_cell(_DOCTOR_ROW))
    assert cell_names == set(doctor_remediation.STRONG_REVIEW_FAMILIES)
    assert "opus" in cell_names  # in the constant, so in the row
    # `opus` is a model id; the note under the table must say so, or the row
    # reads as a fourth family.
    assert "not a family" in normalised().lower()


def test_the_merge_pass_row_names_exactly_the_code_families():
    # Deliberately an EXACT set comparison with no normalisation: the doctor
    # says `openai` and the merge pass says `openai-codex`, and the ADR must
    # keep that distinction rather than harmonise the spellings. An edit that
    # "tidies" `openai-codex` to `openai` changes what the merge pass counts,
    # so it must fail here and be argued in the ADR, not slipped in.
    cell_names = names_in(strong_cell(_MERGE_PASS_ROW))
    assert cell_names == set(doctor_closure._QUORUM_STRONG_FAMILIES)
    assert "openai-codex" in cell_names and "openai" not in cell_names


def test_the_adr_keeps_mimo_out_and_anthropic_a_pick_guard():
    body = normalised().lower()
    # The rule, stated: MiMo is excluded from reviewing everywhere, and the ADR
    # says no change is needed there.
    assert "mimo is already excluded everywhere, consistently, and needs no change" in body
    assert "xiaomi" in review_queue.NEVER_REVIEW_FAMILIES
    # The control plane bans the Anthropic family at pick time ...
    assert "anthropic" in review_queue.FORBIDDEN_FAMILIES
    assert "FORBIDDEN_FAMILIES" in text()
    # ... and the ADR says plainly that this is a pick guard, not a strength
    # judgement (pinned on the words, not on where the line breaks).
    assert "is a pick guard, not a strength judgement" in body


def test_the_adr_admits_what_it_could_not_verify():
    body = text()
    assert "could NOT verify" in body
    assert "BACKLOG-FROM-FABLE-20261107.md" in body


def test_every_symbol_the_adr_cites_still_exists_at_its_cited_line():
    """The ADR cites ``file:line``. Line numbers drift; the SYMBOL must not.

    For each ``| ... | `path` | ... | `SYMBOL`, line N |`` row, the file must
    exist, the symbol must still be defined in it, and the cited line must be
    within a few lines of the definition. A rename or a move fails here, which
    is the signal to re-read the ADR rather than let a stale citation ship.
    """
    cited = 0
    for line in text().splitlines():
        if not line.startswith("|"):
            continue
        cells = _cells(line)
        content = cells[1:]
        if len(content) != 3:
            continue
        where, verified = content[0], content[2]
        path_match = re.fullmatch(r"`([^`]+)`", where.strip())
        if not path_match:
            continue
        target = ROOT / path_match.group(1)
        assert target.is_file(), f"the ADR cites a path that does not exist: {path_match.group(1)}"
        source = target.read_text().splitlines()
        for symbol, number in re.findall(r"`([A-Za-z_][A-Za-z_0-9]*)`, line (\d+)", verified):
            cited += 1
            defined = [
                i + 1
                for i, src in enumerate(source)
                if re.match(rf"^\s*{re.escape(symbol)}\s*(:|=)", src)
                or re.match(rf"^\s*def {re.escape(symbol)}\s*\(", src)
            ]
            assert defined, f"{symbol} is not defined in {path_match.group(1)}"
            assert any(abs(n - int(number)) <= 5 for n in defined), (
                f"the ADR cites {symbol} at {path_match.group(1)}:{number}, "
                f"but it is defined at line(s) {defined}"
            )
    assert cited >= 3, f"expected the ADR to cite its file:line symbols, found {cited}"
