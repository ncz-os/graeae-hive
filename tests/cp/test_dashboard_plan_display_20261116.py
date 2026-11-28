"""Flat-credit plans must not read as metered spend, and display fleet slots."""

import json
import re
import shutil
import subprocess
from pathlib import Path

import pytest

JS = (Path(__file__).resolve().parents[2] / "static" / "dashboard.js").read_text()


def _function(name):
    match = re.search(r"function " + name + r"\s*\([^)]*\)\s*\{", JS)
    assert match
    depth, i = 0, match.end() - 1
    while i < len(JS):
        depth += (JS[i] == "{") - (JS[i] == "}")
        if depth == 0:
            return JS[match.start():i + 1]
        i += 1
    raise AssertionError(name)


def _node(expr, *functions):
    if not shutil.which("node"):
        pytest.skip("node not available")
    code = "const esc=s=>String(s); const fmtTok=n=>String(n); const spark=()=>'';\n"
    code += "\n".join(_function(fn) for fn in functions)
    code += "\nprocess.stdout.write(JSON.stringify(" + expr + "));"
    return json.loads(subprocess.run(["node", "-e", code], check=True, capture_output=True, text=True).stdout)


def test_plan_provider_label_and_now_cap_states():
    p = {"provider": "subscription", "plan": True, "concurrency_cap": 3,
         "models": ["qwen4-max"], "model_tokens": {}, "series_60m": [],
         "windows": {w: {"tokens_in": 0, "tokens_out": 0, "cache_tokens": 0, "calls": 0,
                          "cost_usd": 0, "estimated_usd": 1.25, "cost_unknown_calls": 0}
                     for w in ("5m", "1h", "24h")}}
    rows = []
    for claimed in (2, 3):
        session = {"qwen4-max": {"claimed": claimed}}
        rows.append(_node("apiuRow(" + json.dumps(p) + "," + json.dumps(session) + ")", "apiuCost", "apiuModels", "apiuRow"))
    assert "plan list-price equiv." in rows[0] and "flat subscription, not billed per token" in rows[0]
    assert "2 / 3" in rows[0] and "#ffb454" in rows[0]
    assert "3 / 3" in rows[1] and "#ff7b72" in rows[1]


def test_plan_equivalents_are_excluded_from_ledger_spend():
    providers = [
        {"location": "api", "plan": True, "windows": {"24h": {"cost_usd": 12}}},
        {"location": "api", "plan": False, "windows": {"24h": {"cost_usd": 2.5}}},
        {"location": "local", "plan": False, "windows": {"24h": {"cost_usd": 90}}},
    ]
    assert _node("apiuLedgerSpend(" + json.dumps(providers) + ")", "apiuLedgerSpend") == 2.5

