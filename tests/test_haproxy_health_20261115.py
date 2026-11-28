"""NG2-HV-009: haproxy must health-check the bus with GET /health, not TCP.

A bus process whose DB probe fails or whose reaper died still accepts TCP, so
``server ... check`` keeps a wedged-but-listening worker in rotation. Each
backend must carry ``option httpchk GET /health`` plus
``http-check expect status 200`` so a 503 (``database probe failed`` /
``reaper task is not running`` / ``reaper stalled``) pulls the server out.
"""

from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CFG = ROOT / "deploy" / "haproxy" / "graeae-hive.cfg"


def _backends(text: str) -> dict[str, str]:
    blocks: dict[str, str] = {}
    current: str | None = None
    buf: list[str] = []
    for line in text.splitlines():
        m = re.match(r"^backend\s+(\S+)", line)
        if m:
            if current is not None:
                blocks[current] = "\n".join(buf)
            current = m.group(1)
            buf = [line]
        elif current is not None:
            buf.append(line)
    if current is not None:
        blocks[current] = "\n".join(buf)
    return blocks


def _cfg_text() -> str:
    return CFG.read_text()


def test_each_backend_probes_health_over_http():
    """Failing test first: both backends must GET /health, not just TCP."""
    text = _cfg_text()
    backends = _backends(text)
    assert "hive_primary" in backends, "backend hive_primary missing"
    assert "hive_reads" in backends, "backend hive_reads missing"
    for name in ("hive_primary", "hive_reads"):
        block = backends[name]
        assert re.search(
            r"option\s+httpchk\s+GET\s+/health", block
        ), f"backend {name} has no 'option httpchk GET /health' (TCP-only check)"
        assert re.search(
            r"http-check\s+expect\s+status\s+200", block
        ), f"backend {name} has no 'http-check expect status 200'"


def test_health_checks_have_a_bounded_timeout():
    """A wedged worker must be declared down within seconds, not hang."""
    text = _cfg_text()
    backends = _backends(text)
    for name in ("hive_primary", "hive_reads"):
        block = backends[name]
        m = re.search(r"timeout\s+check\s+(\d+)s", block)
        assert m is not None, f"backend {name} has no 'timeout check'"
        assert int(m.group(1)) <= 3, f"backend {name} check timeout > 3s: {m.group(0)}"
