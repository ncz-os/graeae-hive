"""Verify-only hosts look different and sort after all-purpose hosts (operator 2026-11-25)."""

import json
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
JS = (ROOT / "static" / "dashboard.js").read_text()
CSS = (ROOT / "static" / "dashboard.css").read_text()


def _fn(name):
    start = JS.index(f"function {name}(")
    depth, i = 0, JS.index("{", start)
    while True:
        c = JS[i]
        depth += c == "{"
        depth -= c == "}"
        i += 1
        if depth == 0:
            return JS[start:i]


@pytest.mark.skipif(shutil.which("node") is None, reason="node not installed")
def test_predicate_and_sort_order_in_node():
    script = (
        _fn("isVerifyOnlyHost")
        + """
const rank={crit:3,warn:2,ok:1,unknown:1,stale:0};
const list=[
  {host:'dell',total:0,vtotal:2,busy:0,vbusy:1,health:{level:'ok'}},
  {host:'hydra',total:8,vtotal:0,busy:3,vbusy:0,health:{level:'ok'}},
  {host:'cyclops',total:0,vtotal:2,busy:0,vbusy:0,health:{level:'warn'}},
  {host:'proteus',total:6,vtotal:1,busy:1,vbusy:0,health:{level:'ok'}},
];
list.sort((a,b)=>(isVerifyOnlyHost(a)-isVerifyOnlyHost(b))||(rank[b.health.level]-rank[a.health.level])||((b.busy+b.vbusy)-(a.busy+a.vbusy))||a.host.localeCompare(b.host));
console.log(JSON.stringify({order:list.map(h=>h.host),vo:list.map(isVerifyOnlyHost)}));
"""
    )
    out = json.loads(subprocess.run(["node", "-e", script], capture_output=True, text=True, check=True).stdout)
    # all-purpose first (proteus has a verify worker too but is all-purpose), then verify-only (unhealthy first)
    assert out["order"] == ["hydra", "proteus", "cyclops", "dell"]
    assert out["vo"] == [False, False, True, True]


def test_card_gets_badge_and_class_and_sort_uses_the_predicate():
    assert "isVerifyOnlyHost(a)-isVerifyOnlyHost(b)" in JS
    assert "(isVerifyOnlyHost(h)?' verify-only':'')" in JS
    assert 'class="wc-vonly-badge"' in JS and "VERIFY-ONLY" in JS


def test_verify_only_hosts_render_as_one_block():
    assert "if(!isVerifyOnlyHost(h))grid.appendChild(hostCard(" in JS
    assert "if(vonly.length)grid.appendChild(verifyBlock(vonly));" in JS


@pytest.mark.skipif(shutil.which("node") is None, reason="node not installed")
def test_verify_block_model_totals_in_node():
    script = (
        _fn("verifyBlockModel")
        + """
const m=verifyBlockModel([
  {host:'dell',vtotal:2,vbusy:1,health:{level:'ok',reasons:[]}},
  {host:'bigpi',vtotal:2,vbusy:0,building:'',health:{level:'warn',reasons:['disk 81%']}},
]);
console.log(JSON.stringify(m));
"""
    )
    m = json.loads(subprocess.run(["node", "-e", script], capture_output=True, text=True, check=True).stdout)
    assert m["hosts"] == 2 and m["busy"] == 1 and m["total"] == 4
    assert [r["host"] for r in m["rows"]] == ["dell", "bigpi"] and m["rows"][1]["level"] == "warn"


def test_colour_defined_for_dark_and_light():
    assert ".worker-card.verify-only{" in CSS and ".worker-card .wc-vonly-badge{" in CSS
    assert ':root[data-theme="light"]{--vonly:' in CSS and "prefers-color-scheme: light" in CSS
