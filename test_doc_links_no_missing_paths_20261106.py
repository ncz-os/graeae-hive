"""No document may point at a path that does not exist.

`scripts/audit_doc_links.py` cross-checks every backticked path and env var in
``docs/`` against the tree. At the tip it reported exactly two **missing path**
findings, both in `docs/codex-per-job-model-20261101.md`:

* ``hive/review_queue.codex_job_allowed`` — a SYMBOL written as a path (the file
  is ``hive/review_queue.py``);
* ``docs/REVIEWER_FAILOVER.md`` — a document that never existed; the review-side
  ladder is ``hive/cp/reviewer.py``, documented in ``docs/DOCTOR_REMEDIATION.md``.

Broken paths are the one class of doc finding that is never a policy question:
the fix is the doc. This pins the class at zero, so a new broken link fails the
suite instead of joining the audit's report.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from scripts import audit_doc_links  # noqa: E402


def findings() -> list[str]:
    return list(audit_doc_links.audit(Path(__file__).resolve().parent))


def test_no_document_points_at_a_missing_path():
    broken = [f for f in findings() if "missing path" in f]
    assert broken == [], "docs reference paths that do not exist: " + chr(10).join(broken)


def test_the_two_known_breaks_stay_fixed():
    text = (Path(__file__).resolve().parent / "docs" / "codex-per-job-model-20261101.md").read_text()
    assert "hive/review_queue.codex_job_allowed" not in text
    assert "docs/REVIEWER_FAILOVER.md" not in text
