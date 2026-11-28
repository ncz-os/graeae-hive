"""GET /v1/cp/gpu-pool must reach the primary under the multi-process bus (NG2-HV-023).

``claims_held`` is process-local: claims run only on the primary (5005) so
only the primary's ``claim_hold._RECENT`` dict ever has rows, but haproxy
sent every GET under /v1/cp/ to the read workers 5006-5009 — the
why-idle-workers-got-nothing diagnostic added 2026-11-11 reported
``claims_held: {}`` in multi-process mode exactly where the 26-idle-workers
incident would recur. The fix routes this one read to the primary; this test
parses the shipped haproxy config and fails while the route still lands on
the read backend.
"""

from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CFG = ROOT / "deploy" / "haproxy" / "graeae-hive.cfg"


def _read_cfg() -> str:
    return CFG.read_text()


def test_gpu_pool_config_exists():
    assert CFG.is_file(), CFG


def test_gpu_pool_get_routes_to_primary_not_reads():
    """The front must exclude GET /v1/cp/gpu-pool from the read backend."""
    text = _read_cfg()
    lines = [ln for ln in text.splitlines() if ln.strip() and not ln.strip().startswith("#")]
    use_lines = [ln.strip() for ln in lines if ln.strip().startswith("use_backend hive_reads")]
    assert use_lines, "no use_backend hive_reads rule found"
    rule = use_lines[0]
    # The rule must carve /v1/cp/gpu-pool out of the read path (an exclusion
    # ACL referenced with a negation, or a path match that no longer covers
    # it). A bare `read_path`-only rule still sends gpu-pool to the workers.
    assert "gpu" in rule.lower(), (
        f"GET /v1/cp/gpu-pool still routes to read workers: {rule!r}"
    )
    assert re.search(r"!\s*\w*gpu", rule, re.I), (
        f"gpu-pool ACL is not excluded from the read rule: {rule!r}"
    )


def test_gpu_pool_exclusion_acl_defined():
    text = _read_cfg()
    acls = [ln.strip() for ln in text.splitlines() if re.match(r"\s*acl\s+\S+", ln)]
    gpu_acls = [a for a in acls if "gpu" in a.lower() and "/v1/cp/gpu-pool" in a]
    assert gpu_acls, f"no ACL pins /v1/cp/gpu-pool: {acls!r}"


def test_claim_hold_inventory_row_documents_primary_routing():
    """docs/MULTIPROCESS.md must record where claim_hold lives and how reads see it."""
    doc = (ROOT / "docs" / "MULTIPROCESS.md").read_text()
    assert "claim_hold" in doc, "MULTIPROCESS.md has no claim_hold row"
    assert "gpu-pool" in doc or "gpu_pool" in doc, "MULTIPROCESS.md does not mention the gpu-pool route"
