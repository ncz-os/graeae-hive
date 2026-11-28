"""The architecture doc's state table must be the engine's state machine.

`docs/control-plane/ARCHITECTURE.md` calls its table "Lifecycle state machine
(owner and timeout per state)" -- but when INBOX 41 added five states
(stale_approval, blocked_infra, stale_base, empty_delivery_wip, lane_b_hold) and
two terminal ones (deployed, closed) were already in `disposition.State`, the
table listed only eleven. A state the doc does not name is a state an operator
cannot reason about, so this pins the two together the way the auth matrix and
the class-remedy table are pinned:

* every ``disposition.State`` has exactly one row;
* the row's owner and timeout are the engine's ``OWNERSHIP``.
"""

from __future__ import annotations

import re
from pathlib import Path

from hive.cp import disposition

DOC = Path(__file__).resolve().parent / "docs" / "control-plane" / "ARCHITECTURE.md"

_ROW = re.compile(r"^\|\s*([a-z_]+)\s*\|\s*([a-z_]+)\s*\|\s*(\d+)\s*(min|h)\b")
_TIMEOUT_MIN = {"min": 1, "h": 60}


def state_rows() -> dict[str, tuple[str, int]]:
    """``{state: (owner, timeout minutes)}`` from the doc's state-machine table."""
    text = DOC.read_text()
    start = text.find("### Lifecycle state machine")
    assert start != -1, "the state-machine section is gone"
    section = text[start:]
    out: dict[str, tuple[str, int]] = {}
    for line in section.splitlines():
        if line.startswith("###") and not line.startswith("### Lifecycle state machine"):
            break
        match = _ROW.match(line)
        if not match:
            continue
        state, owner, amount, unit = match.groups()
        out[state] = (owner, int(amount) * _TIMEOUT_MIN[unit])
    return out


def test_every_state_has_a_documented_owner_and_timeout():
    documented = state_rows()
    engine = {state.value: (owner.value, int(timeout)) for state, (owner, timeout) in disposition.OWNERSHIP.items()}
    assert set(documented) == set(engine), (
        "the state table and disposition.State disagree: "
        f"doc-only={sorted(set(documented) - set(engine))} engine-only={sorted(set(engine) - set(documented))}"
    )
    for state, (owner, timeout) in engine.items():
        assert documented[state] == (owner, timeout), f"{state}: doc says {documented[state]}, engine says {(owner, timeout)}"
