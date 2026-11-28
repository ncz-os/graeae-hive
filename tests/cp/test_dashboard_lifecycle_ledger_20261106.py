"""Dashboard: the Lifecycle panel and the work-item completions ledger (operator 2026-11-06).

Two blocks of ``static/dashboard.js`` run in Node against fixtures built by the
real read models (same approach as ``test_dashboard_triage_colors_20261103``):

* the Lifecycle panel lists every phase of ``GET /v1/cp/lifecycle`` as a group
  with its count, the oldest age and an expandable job list;
* the completions ledger shows ``GET /v1/work-items`` (one card per work item,
  expandable timeline), keeps the raw job list one toggle away, and falls back
  to the raw list on a bus without the route.

Every bus string is hostile here and must reach the page as text only.
"""

from __future__ import annotations

import json
import re
import subprocess
import unittest
from html.parser import HTMLParser
from pathlib import Path

from hive.cp import lifecycle_view, work_items
from hive.cp.lifecycle import LIFECYCLE_STATES

ROOT = Path(__file__).resolve().parents[2]
JS_PATH = ROOT / "static" / "dashboard.js"
HTML_PATH = ROOT / "dashboard.html"
CSS_PATH = ROOT / "static" / "dashboard.css"
LC_START = "// ── lifecycle panel (operator 2026-11-06)"
LC_END = "// ── end lifecycle panel"
WI_START = "// ── work-item ledger (operator 2026-11-06)"
WI_END = "// ── end work-item ledger"
# 2026-11-09: the lifecycle rows and the work-item stages carry the kind
# colour classes, so the render also needs the kind block (test_dashboard_kind_colors_20261109).
KIND_START = "// ── kind colours: review / verify / code / other"
KIND_END = "// ── end kind colours"

NOW = 1_793_900_000.0
HOSTILE = "<img src=x onerror=alert(1)><script>alert(2)</script>\"'&"


def _src() -> str:
    return JS_PATH.read_text(encoding="utf-8")


def _block(start, end) -> str:
    src = _src()
    return src[src.index(start) : src.index(end)]


def _esc_src() -> str:
    return re.search(r"^function esc\(v\)\{.*\}$", _src(), re.M).group(0)


_HARNESS = r"""
'use strict';
global.localStorage={_d:{},getItem(k){return this._d[k]??null;},setItem(k,v){this._d[k]=String(v);}};
const els={};
class El{constructor(id){this.id=id;this.innerHTML='';this.textContent='';this.style={};}}
for(const id of ['lc-groups','lc-cnt','lc-panel','results-list','results-cnt','ledger-toggle','wi-totals','queue-items','jobs-tbl','queue-toggle','queue-cnt']) els[id]=new El(id);
global.document={getElementById:id=>els[id]||null};
const _panelSig={};
function unchanged(key,data){const s=JSON.stringify(data);if(_panelSig[key]===s)return true;_panelSig[key]=s;return false;}
let rawCalls=0;
function refreshRawResults(snap){rawCalls++;els['results-list'].innerHTML='RAW';}
%ESC%
%KIND%
%LC%
%WI%
const LC=%LCFIX%, WI=%WIFIX%, WIA=%WIAFIX%, NOW=%NOW%;
const out={};
out.lc=lcPanelHTML(LC,NOW);
out.lcNone=lcPanelHTML(null,NOW);
refreshLifecycle({cpLifecycle:{phases:[null,{phase:'queued',count:1,jobs:[null]}]}},NOW);out.lcHostile=els['lc-groups'].innerHTML;
refreshLifecycle({cpLifecycle:LC},NOW);
out.lcCnt=els['lc-cnt'].textContent;out.lcGroups=els['lc-groups'].innerHTML;
refreshLifecycle({cpLifecycle:Object.assign({},LC,{store_present:false})},NOW);out.lcStore=els['lc-groups'].innerHTML;
refreshLifecycle({cpLifecycle:LC},NOW);
out.wi=wiListHTML(WI,NOW);
refreshResults({workItems:WI,done:[]},NOW);
out.mode1=ledgerMode();out.list1=els['results-list'].innerHTML;out.cnt1=els['results-cnt'].textContent;
out.toggle1=els['ledger-toggle'].innerHTML;
setLedgerMode('raw');
refreshResults({workItems:WI,done:[]},NOW);
out.mode2=ledgerMode();out.list2=els['results-list'].innerHTML;out.stored=localStorage.getItem('hiveLedgerMode');
setLedgerMode('items');
refreshResults({workItems:null,done:[]},NOW);
out.list3=els['results-list'].innerHTML;out.toggle3=els['ledger-toggle'].innerHTML;
out.raw=rawCalls;
{const odd={id:'odd1',title:'hv/odd',outcome:'in progress',stages:[]};
 delete _panelSig.wi;delete _panelSig.wiq;
 refreshResults({workItems:{items:[odd],summary:null}},NOW);out.oddDone=els['results-list'].innerHTML;
 refreshQueueItems({workItemsActive:{items:[odd]}},NOW);out.oddQueue=els['queue-items'].innerHTML;}
out.q1=refreshQueueItems({workItemsActive:WIA},NOW);out.qItems=els['queue-items'].innerHTML;out.qCnt=els['queue-cnt'].textContent;
out.qTbl=els['jobs-tbl'].style.display;
out.q2=refreshQueueItems({workItemsActive:null},NOW);out.qTbl2=els['jobs-tbl'].style.display;
out.strip=wiStripNotes({workItemsActive:WIA});out.stripNone=wiStripNotes({});
out.totals=els['wi-totals'].textContent;
refreshResults({workItems:WI,done:[]},NOW);out.totals=els['wi-totals'].textContent;
process.stdout.write(JSON.stringify(out));
"""


def _render(lc, wi):
    if subprocess.run(["node", "--version"], capture_output=True).returncode != 0:
        raise unittest.SkipTest("node not available for JS render test")
    prog = (
        _HARNESS.replace("%LCFIX%", json.dumps(lc))
        .replace("%WIFIX%", json.dumps(wi))
        .replace("%WIAFIX%", json.dumps(_active(wi)))
        .replace("%NOW%", json.dumps(NOW))
        .replace("%ESC%", _esc_src())
        .replace("%KIND%", _block(KIND_START, KIND_END))
        .replace("%LC%", _block(LC_START, LC_END))
        .replace("%WI%", _block(WI_START, WI_END))
    )
    res = subprocess.run(["node", "-e", prog], capture_output=True, text=True, timeout=30)
    if res.returncode != 0:
        raise AssertionError(f"node render failed: {res.stderr}")
    return json.loads(res.stdout)


def _lc_fixture():
    rows = [
        {
            "job_id": "j-new",
            "state": "awaiting_review",
            "entered_at": NOW - 120,
            "repo": "graeae-hive",
            "head_branch": "hv/a",
            "kind": "build:zeroclaw",
        },
        {
            "job_id": "j-old",
            "state": "awaiting_review",
            "entered_at": NOW - 7200,
            "repo": "graeae-hive",
            "head_branch": HOSTILE,
            "kind": HOSTILE,
        },
        {"job_id": "j-m", "state": "merged", "entered_at": NOW - 60, "repo": HOSTILE, "head_branch": "hv/m"},
    ]
    return lifecycle_view.lifecycle_summary(rows, now=NOW, store_present=True)


def _wi_fixture():
    def job(n, kind, **kw):
        base = {
            "id": f"id{n}",
            "kind": kind,
            "repo": "graeae-hive",
            "head_branch": "hv/feature",
            "status": "done",
            "description": "",
            "claimed_by": "urn:agent:zeroclaw:hydra:s",
            "claimed_model": "MiniMax-M3.1-Flash",
            "started_at": NOW - 3600 + n * 60,
            "ended_at": NOW - 3600 + n * 60 + 30,
            "result": {},
        }
        base.update(kw)
        return base

    jobs = [
        job(1, "build:zeroclaw", result={"total_cost": 0.4}),
        job(
            2,
            "review:zoder",
            parent_job_id="id1",
            head_branch="review/id1",
            claimed_model=HOSTILE,
            result={"verdict": {"verdict": "request_changes", "model": HOSTILE}},
        ),
        job(3, "fix:zeroclaw", head_branch="hv/feature-r1", result={"total_cost": 0.2}),
        job(4, "review:zoder", parent_job_id="id3", result={"verdict": {"verdict": "approve", "model": "m"}}),
        job(5, "build:zeroclaw", head_branch=HOSTILE, status="running"),
    ]
    items = work_items.build_work_items(jobs, {"id3": "merged"}, now=NOW)
    # the bus serves completed=true here; the in-flight item is kept to prove the page filters too
    return {
        "v": work_items.SCHEMA_VERSION,
        "count": 1,
        "summary": work_items.summarize(items, now=NOW),
        "items": items,
    }


def _active(feed):
    items = [i for i in feed["items"] if not i["completed"]]
    return {**feed, "count": len(items), "items": items}


class _Safe(unittest.TestCase):
    def assert_safe(self, html):
        seen = []

        class P(HTMLParser):
            def handle_starttag(self, tag, attrs):
                seen.append((tag, [k for k, _ in attrs]))

        P().feed(html)
        self.assertTrue(seen)
        for tag, names in seen:
            self.assertNotIn(tag, ("img", "script"))
            self.assertFalse([n for n in names if n.startswith("on") and n != "onclick"], (tag, names))


class LifecyclePanelRenderTest(_Safe):
    def test_every_phase_is_a_group_with_count_oldest_and_expandable_jobs(self):
        out = _render(_lc_fixture(), _wi_fixture())
        html = out["lc"]
        self.assert_safe(html)
        phases = re.findall(r'<details class="lc-phase[^"]*" data-phase="([a-z_]+)"', html)
        # 2026-11-11: "checking" (verify in flight) and the legacy "verifying" render as one "verifying" group
        want = [s for s in LIFECYCLE_STATES if s != "verifying"]
        want = ["verifying" if s == "checking" else s for s in want] if "checking" in want else list(LIFECYCLE_STATES)
        self.assertEqual(phases, want)
        group = html.split('data-phase="awaiting_review"')[1].split("</details>")[0]
        self.assertIn('<b class="lc-n">2</b>', group)
        self.assertIn("oldest 2h", group)
        self.assertEqual(re.findall(r'data-job="([^"]+)"', group), ["j-new", "j-old"])
        self.assertIn("&lt;img", group)
        empty = html.split('data-phase="queued"')[1].split("</details>")[0]
        self.assertIn('<b class="lc-n">0</b>', empty)
        self.assertIn("lc-empty", html.split('data-phase="queued"')[0][-200:] + empty)
        self.assertEqual(out["lcCnt"], "(3)")
        self.assertEqual(out["lcGroups"], html)

    def test_store_state_change_rerenders(self):
        out = _render(_lc_fixture(), _wi_fixture())
        self.assertIn("control-plane store not present", out["lcStore"])

    def test_malformed_entries_do_not_throw(self):
        out = _render(_lc_fixture(), _wi_fixture())
        self.assertIn('data-phase="queued"', out["lcHostile"])

    def test_old_bus_without_the_route_says_so(self):
        out = _render(_lc_fixture(), _wi_fixture())
        self.assertIn("/v1/cp/lifecycle", out["lcNone"])
        self.assertNotIn("lc-phase", out["lcNone"])


class WorkItemLedgerRenderTest(_Safe):
    def test_card_enumerates_stages_in_order_with_status_host_model(self):
        out = _render(_lc_fixture(), _wi_fixture())
        html = out["wi"]
        self.assert_safe(html)
        cards = html.split('<details class="wi-card')[1:]
        self.assertEqual(len(cards), 2)
        feature = next(c for c in cards if "hv/feature" in c)
        self.assertIn("wi-merged", feature)
        self.assertIn(">merged<", feature)
        self.assertIn("$0.60", feature)
        stages = re.findall(r'<li class="wi-stage wi-s-([a-z_-]+)', feature)
        self.assertEqual(stages, ["authored", "reviewed", "reworked", "re-reviewed", "merged"])
        self.assertIn("authored by MiniMax-M3.1-Flash", feature)
        self.assertIn("review 1 of 2: request_changes by &lt;img src=x", feature)
        self.assertIn("review 2 of 2: approve by m", feature)
        self.assertIn("rework 1 of 1", feature)
        self.assertIn("@hydra", feature)
        self.assertIn('<span class="wi-status">done</span>', feature)
        self.assertRegex(feature, r'onclick="wiOpenJob\(\'id1\'\)"')
        self.assertIn(
            "reviews 2 (1 approve · 1 request changes) · re-reviews 1 · reworks 1 · refreshes 0 · verifies 0 · retries 0",
            feature,
        )
        self.assertNotIn("wi-inflight", feature)
        other = next(c for c in cards if "hv/feature" not in c)
        # 2026-11-09 21:20Z deliberate update: the outcome chip now shows the
        # label map's rendering ("In progress"), same text, capitalised
        self.assertIn("In progress", other)
        self.assertIn('wi-inflight" aria-current="step"', other)  # the running stage is highlighted

    def test_completions_list_completed_items_and_count_items_not_attempts(self):
        out = _render(_lc_fixture(), _wi_fixture())
        self.assertEqual(out["mode1"], "items")
        cards = out["list1"].split('<details class="wi-card')[1:]
        self.assertEqual(len(cards), 1)  # the in-flight item is never a completion
        self.assertIn("hv/feature", cards[0])
        self.assertNotIn("review:zoder</span>", out["list1"].split("wi-stages")[0])  # no review is its own entry
        self.assertEqual(out["cnt1"], "(1 completed work item)")
        self.assertIn("setLedgerMode('raw')", out["toggle1"])
        self.assertIn("all items: reviews 2 (1 approve · 1 request changes) · re-reviews 1 · reworks 1", out["totals"])

    def test_item_without_completed_is_listed_once(self):
        out = _render(_lc_fixture(), _wi_fixture())
        self.assertNotIn("hv/odd", out["oddDone"])
        self.assertIn("hv/odd", out["oddQueue"])

    def test_raw_toggle_and_fallback(self):
        out = _render(_lc_fixture(), _wi_fixture())
        self.assertEqual(out["mode2"], "raw")
        self.assertEqual(out["list2"], "RAW")
        self.assertEqual(out["stored"], "raw")
        self.assertEqual(out["list3"], "RAW")  # older bus: no /v1/work-items, the raw list
        self.assertEqual(out["toggle3"], "")
        self.assertEqual(out["raw"], 3)  # the raw toggle re-renders at once, then two refreshes

    def test_queue_lists_work_items_in_flight(self):
        out = _render(_lc_fixture(), _wi_fixture())
        self.assertIs(out["q1"], True)
        self.assertEqual(out["qTbl"], "none")  # raw queue table hidden in items mode
        self.assertEqual(out["qItems"].count('<details class="wi-card'), 1)
        self.assertIn("wi-inflight", out["qItems"])
        self.assertEqual(out["qCnt"], "(1 work item in flight)")
        self.assertIs(out["q2"], False)  # older bus: the raw queue table
        self.assertEqual(out["qTbl2"], "")

    def test_strip_counts_work_items_beside_slot_counts(self):
        out = _render(_lc_fixture(), _wi_fixture())
        self.assertEqual(out["strip"]["flow"], "1 work item in flight · 0 completed 30m")
        self.assertEqual(out["strip"]["queue"], "0 work items waiting")
        # 2026-11-09 21:20Z deliberate update: the strip separates clean closes
        # from aborts ("closed" must not hide aborts)
        self.assertEqual(out["strip"]["stuck"], "0 items need you · 0 closed · 0 aborted")
        self.assertEqual(out["stripNone"], {"flow": "", "queue": "", "stuck": ""})


class WiringTest(unittest.TestCase):
    def test_snapshot_page_and_css(self):
        src = _src()
        load = src[src.index("function loadSnapshot(") :]
        load = load[: load.index("\n}\n")]
        self.assertIn("opt('/v1/work-items?completed=true&limit=15')", load)
        self.assertIn("opt('/v1/work-items?completed=false&limit=50')", load)
        self.assertIn("workItemsActive:", load)
        jobs = src[src.index("function refreshJobs(") :]
        self.assertIn("refreshQueueItems(snap)", jobs[: jobs.index("\n}\n")])
        strip = src[src.index("function stripModel(") :]
        self.assertIn("wiStripNotes(snap)", strip[: strip.index("\n}\n")])
        self.assertIn("workItems:", load)
        self.assertIn("function refreshRawResults(", src)
        refresh = src[src.index("async function refreshAll(") :]
        self.assertIn("refreshLifecycle(snap", refresh[: refresh.index("\n}\n")])
        page = HTML_PATH.read_text(encoding="utf-8")
        for want in (
            'id="lc-panel"',
            'id="lc-groups"',
            'id="lc-cnt"',
            'id="ledger-toggle"',
            'id="queue-items"',
            'id="queue-toggle"',
            'id="wi-totals"',
        ):
            self.assertIn(want, page)
        css = CSS_PATH.read_text(encoding="utf-8")
        for sel in (".lc-phase", ".lc-jobs", ".wi-card", ".wi-stage", ".wi-inflight", ".ledger-toggle"):
            self.assertIn(sel, css)


if __name__ == "__main__":
    unittest.main()
