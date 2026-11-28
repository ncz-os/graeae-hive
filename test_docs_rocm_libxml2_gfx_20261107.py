"""Pin the gfx target the ROCm libxml2 decision doc tells ACHILLES/HYDRA to build for.

The Radeon 780M is a gfx1103 part (RDNA 3). The repo's own hardware comments
say so (``hive/workers/watcher.py``: ``# APUs (Ryzen gfx1103/780M etc.)`` and
``On APUs (gfx1103 e.g. Radeon 780M: ...).`` The 2026-11-07 verification pass
(docs/verification/decision-rocm-libxml2-fix-20261015.verification.md) found
the decision doc's cmake line built ``-DAMDGPU_TARGETS=gfx1102`` — the wrong
ISA for the card. This pins the doc to the card the doc itself names, so a
regressed ISA target fails the suite instead of shipping a 780M-incompatible
build recipe.

The ``HSA_OVERRIDE_GFX_VERSION=11.0.2`` runtime override is deliberately NOT
pinned: it is a generalisation knob the live launcher
(deploy/arm-orchestrator/arm-orchestrator-manage.sh) sets, and the override's
number is not the gfx1103 ISA id.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

ROOT = Path(__file__).resolve().parent
DOC = ROOT / "docs" / "decision-rocm-libxml2-fix-20261015.md"


def _doc_text() -> str:
    assert DOC.exists(), f"missing decision doc: {DOC}"
    return DOC.read_text()


def test_doc_builds_the_gfx1103_target_the_780m_is():
    text = _doc_text()
    assert "-DAMDGPU_TARGETS=gfx1103" in text, (
        "the doc must build AMDGPU_TARGETS=gfx1103 for the Radeon 780M "
        "(gfx1103 per hive/workers/watcher.py); found:"
        " " + ", ".join(line.strip() for line in text.splitlines() if "AMDGPU_TARGETS" in line)
    )
    assert "gfx1102" not in text, (
        "gfx1102 is the wrong ISA for the 780M; the doc must not name it anywhere"
    )


def test_the_runtime_override_is_the_launcher_s_not_a_build_target():
    # The runtime override the doc and the live launcher agree on (11.0.2);
    # kept as a cross-check that the "Verified" section and the launcher match.
    doc = _doc_text()
    launcher = (ROOT / "deploy" / "arm-orchestrator" / "arm-orchestrator-manage.sh").read_text()
    assert "HSA_OVERRIDE_GFX_VERSION=11.0.2" in doc
    assert "HSA_OVERRIDE_GFX_VERSION=11.0.2" in launcher


def test_verification_report_exists_and_tallies():
    report = ROOT / "docs" / "verification" / "decision-rocm-libxml2-fix-20261015.verification.md"
    assert report.exists(), "missing verification report for the decision doc"
    text = report.read_text()
    # The tallies line and the one WRONG row (the gfx1102 target) must both be
    # present, so a re-verification that drops the finding breaks the test.
    assert "16 VERIFIED" in text
    assert "1 WRONG" in text
    assert "gfx1102" in text  # the finding is recorded even though the doc no longer carries it
