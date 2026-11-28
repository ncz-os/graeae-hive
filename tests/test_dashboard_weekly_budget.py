"""Exercise the dashboard warning and funding breakdown with the production renderer."""

import json
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


def test_thresholds_unknown_read_stale_warning_and_credit_plan_separation():
    node = shutil.which("node")
    if not node:
        pytest.skip("dashboard runtime tests require node")
    script = (ROOT / "static/dashboard.js").read_text()
    renderer = script[script.index("const budgetDollars =") : script.index("// ── Fleet & spend summary row")]
    harness = """
class E{
  constructor(){this.textContent='';this.children=[];}
  appendChild(el){this.children.push(el);}
  replaceChildren(){this.children=[];}
  text(){return [this.textContent,...this.children.map(x=>x.text())].join(' ');}
}
const refs={};
const document={getElementById(id){return refs[id]||(refs[id]=new E());}};
function lsEl(tag,cls,text){const e=new E();e.textContent=text||'';e.className=cls;return e;}
function unchanged(){return false;}
"""
    checks = """
const banner=document.getElementById('weekly-budget-banner');
const providers=document.getElementById('weekly-budget-providers');
const totals=document.getElementById('weekly-budget-totals');
const funds={week_start:1795392000,ceiling_micro:200000000,spent_micro:181000000,held_micro:19000000,external_micro:11000000,
 counted_total_micro:200000000,parked_jobs:3,providers:{'deepseek-direct':{counted:true,remaining_micro:94750000},
 'openai-api-credit':{counted:false,remaining_micro:1000000,expires_at:1800000000},
 'mimo-direct':{counted:true,over_cap:true,remaining_micro:-1000000}}};
const plans={minimax:{state:'ok',monthly_fee_usd:20}};
const views={};
for(const state of ['ok','amber','red','unknown','ok']){
 renderWeeklyBudget({...funds,state},plans);
 views[state]={text:banner.textContent,hidden:banner.hidden,cls:banner.className};
}
renderWeeklyBudget({...funds,state:'red'},plans);
renderWeeklyBudget({...funds,week_start:1795996800,state:'unknown'},plans);
views.newWeekHidden=banner.hidden;
console.log(JSON.stringify({views,names:providers.text(),totals:totals.text()}));
"""
    result = subprocess.run([node, "-e", harness + renderer + checks], capture_output=True, text=True, check=True)
    parsed = json.loads(result.stdout)
    assert parsed["views"]["newWeekHidden"]
    assert parsed["views"]["ok"]["hidden"]
    assert parsed["views"]["amber"]["cls"] == "budget-warning budget-amber"
    assert parsed["views"]["red"]["cls"] == "budget-warning budget-red"
    assert "Last confirmed" in parsed["views"]["unknown"]["text"]
    assert "$181.00" in parsed["totals"] and "$19.00" in parsed["totals"] and "3 jobs" in parsed["totals"]
    assert all(
        name in parsed["names"]
        for name in (
            "Credits outside",
            "Subscriptions outside",
            "OpenAI API credit",
            "expires 2027-01-15 UTC",
            "$20.00 monthly",
            "over cap",
            "DeepSeek direct",
        )
    )
