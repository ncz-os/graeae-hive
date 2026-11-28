"""Dashboard tabs (operator 2026-11-12).

"The control plane view and the lifecycle view on the dashboard probably should be consolidated and there are
other views that might benefit from consolidation." The one long page became five tabs under the status strip
and the submit form: Attention, Control plane, Delivery, Fleet & spend, Jobs. Pinned here:

1. the tab bar: five ARIA tabs, each controlling one tab panel, one selected, the others hidden;
2. every panel lives in exactly one tab, and no element id is used twice;
3. the strip's STUCK and HOSTS tiles link to panels whose tabs are Attention and Fleet & spend;
4. the address (#tab=<name>&view=<view>&job=<id>, #job=<id>, #<panel id>) parses, junk is dropped;
5. hidden tabs are not polled: a cycle fetches the strip's feeds plus the open tab's, a skipped feed keeps
   its last answer, refreshAll renders only the open tab's panels, and API usage is polled only on its tab;
6. the merged control-plane panel: one loops table carries the store's budget column, the store table and the
   decisions sit in the same panel, and the panel has one header;
7. the Attention state chips and the Jobs ledger states classify rows the way the tabs promise.

The JS runs in Node against the extracted blocks, like the other dashboard tests (skipped without node).
"""

from __future__ import annotations

import json
import re
import shutil
import subprocess
import unittest
from html.parser import HTMLParser
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
HTML = (ROOT / "dashboard.html").read_text(encoding="utf-8")
JS = (ROOT / "static" / "dashboard.js").read_text(encoding="utf-8")
CSS = (ROOT / "static" / "dashboard.css").read_text(encoding="utf-8")
TABS = ["attention", "control", "delivery", "fleet", "jobs"]

# Where each panel lives (the tab a reader opens to find it).
PANEL_TAB = {
    "failed-panel": "attention",
    "att-states": "attention",
    "tq-classes": "attention",
    "failed-list": "attention",
    "aborted-list": "attention",
    "cp-panel": "control",
    "cp-loops": "control",
    "cp-loop-tbl": "control",
    "cpd-panel": "control",
    "cp-dec-tbl": "control",
    "cp-panel-notes": "control",
    "lc-panel": "control",
    "lc-groups": "control",
    "merge-panel": "delivery",
    "merge-lanes": "delivery",
    "upstream-panel": "delivery",
    "fleet-summary": "fleet",
    "fleet-panel": "fleet",
    "workers-grid": "fleet",
    "gpu-details": "fleet",
    "gpu-pool-details": "fleet",
    "hosts-details": "fleet",
    "mns-panel": "fleet",
    "apiu-panel": "fleet",
    "cost-panel": "fleet",
    "wstats-panel": "fleet",
    "ledger-panel": "jobs",
    "queue-items": "jobs",
    "jobs-tbl": "jobs",
    "running-tbl": "jobs",
    "results-list": "jobs",
    "sched-details": "jobs",
    "events-details": "jobs",
}


class _Page(HTMLParser):
    """Element ids, the tab each one sits in, and the tab bar's buttons."""

    VOID = {"meta", "link", "input", "br", "img", "hr", "source", "wbr"}

    def __init__(self):
        super().__init__()
        self.stack: list[tuple[str, str | None]] = []
        self.ids: list[str] = []
        self.tab_of: dict[str, str | None] = {}
        self.tab_panels: list[dict] = []
        self.tab_buttons: list[dict] = []
        self.nested_tab_panel = False
        self.panels_outside_tabs: list[str] = []

    def _tab(self):
        for _tag, tab in reversed(self.stack):
            if tab:
                return tab
        return None

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        cls = (a.get("class") or "").split()
        tab = None
        if "tab-panel" in cls:
            if self._tab():
                self.nested_tab_panel = True
            tab = a.get("data-tab")
            self.tab_panels.append(a)
        if a.get("role") == "tab" and "tab-btn" in cls:
            self.tab_buttons.append(a)
        if "id" in a:
            self.ids.append(a["id"])
            self.tab_of[a["id"]] = tab or self._tab()
        if "panel" in cls and not self._tab() and tab is None:
            self.panels_outside_tabs.append(a.get("id") or tag)
        if tag not in self.VOID:
            self.stack.append((tag, tab))

    def handle_endtag(self, tag):
        for i in range(len(self.stack) - 1, -1, -1):
            if self.stack[i][0] == tag:
                del self.stack[i:]
                return


def _page() -> _Page:
    p = _Page()
    p.feed(HTML)
    return p


def _node():
    if not shutil.which("node"):
        raise unittest.SkipTest("node not available")


def _func_source(name: str) -> str:
    m = re.search(r"(?:async\s+)?function\s+" + name + r"\s*\([^)]*\)\s*\{", JS)
    assert m, f"{name}() not found"
    depth, i = 0, m.end() - 1
    while i < len(JS):
        if JS[i] == "{":
            depth += 1
        elif JS[i] == "}":
            depth -= 1
            if depth == 0:
                return JS[m.start() : i + 1]
        i += 1
    raise AssertionError(f"unbalanced braces in {name}()")


def _block(start: str, end: str) -> str:
    i = JS.index(start)
    return JS[i : JS.index(end, i)]


def _run(prog: str):
    res = subprocess.run(["node", "-e", prog], capture_output=True, text=True, timeout=30)
    if res.returncode != 0:
        raise AssertionError(f"node failed: {res.stderr}")
    return json.loads(res.stdout)


class TabBarTest(unittest.TestCase):
    def test_five_tabs_each_controlling_one_panel(self):
        p = _page()
        self.assertEqual([b.get("data-tab") for b in p.tab_buttons], TABS)
        self.assertEqual([t.get("data-tab") for t in p.tab_panels], TABS)
        for b in p.tab_buttons:
            name = b["data-tab"]
            self.assertEqual(b.get("aria-controls"), "tab-" + name)
            self.assertEqual(b.get("id"), "tab-btn-" + name)
        for t in p.tab_panels:
            self.assertEqual(t.get("role"), "tabpanel")
            self.assertEqual(t.get("aria-labelledby"), "tab-btn-" + t["data-tab"])
        selected = [b["data-tab"] for b in p.tab_buttons if b.get("aria-selected") == "true"]
        self.assertEqual(selected, ["attention"])
        # only the selected tab is visible before the script runs; the others carry `hidden`
        self.assertEqual([t["data-tab"] for t in p.tab_panels if "hidden" not in t], ["attention"])
        # roving tabindex: the selected tab is the one in the tab order
        self.assertEqual([b["data-tab"] for b in p.tab_buttons if b.get("tabindex") == "0"], ["attention"])
        self.assertIn('role="tablist"', HTML[HTML.index('id="tab-bar"') - 80 : HTML.index('id="tab-bar"') + 80])

    def test_strip_and_form_stay_above_the_tabs(self):
        self.assertLess(HTML.index('id="status-strip"'), HTML.index('id="submit-wrap"'))
        self.assertLess(HTML.index('id="submit-wrap"'), HTML.index('id="tab-bar"'))
        p = _page()
        for top in ("status-strip", "submit-wrap", "theme-toggle", "modal-backdrop"):
            self.assertIsNone(p.tab_of[top], f"#{top} must be outside every tab")

    def test_keyboard_and_phone_width(self):
        wire = _func_source("wireTablist")
        for key in ("ArrowRight", "ArrowLeft", "Home", "End"):
            self.assertIn(f"'{key}'", wire)
        show = _func_source("showTab")
        self.assertIn("aria-selected", show)
        self.assertIn("tabIndex=on?0:-1", show)
        self.assertIn("p.hidden=!on", show)
        bar = re.search(r"\.tab-bar\{([^}]*)\}", CSS).group(1)
        self.assertIn("flex-wrap:wrap", bar)  # narrow desktop: the tabs wrap, the page never scrolls sideways
        phone = CSS[CSS.rindex("@media (max-width:700px){") :]
        self.assertIn(".tab-bar{display:grid;grid-template-columns:repeat(3,minmax(0,1fr))", phone)
        self.assertIn(".tab-panel[hidden]", CSS)


class OnePlacePerPanelTest(unittest.TestCase):
    def test_every_panel_lives_in_exactly_one_tab(self):
        p = _page()
        self.assertFalse(p.nested_tab_panel, "a tab panel inside another tab panel")
        for pid, tab in PANEL_TAB.items():
            self.assertIn(pid, p.tab_of, f"#{pid} is missing")
            self.assertEqual(p.tab_of[pid], tab, f"#{pid} should live in the {tab} tab")
        # every .panel is inside a tab (the submit form uses its own wrapper, not .panel)
        self.assertEqual(p.panels_outside_tabs, [])

    def test_no_element_id_is_used_twice(self):
        p = _page()
        dup = sorted({i for i in p.ids if p.ids.count(i) > 1})
        self.assertEqual(dup, [])
        # the tables the script builds carry their own ids, never their container's (or the static #cp-none)
        self.assertIn("tbl.id='cp-loop-table'", JS)
        self.assertIn("tbl.id='cp-dec-table'", JS)
        self.assertIn("e.id='cp-loops-none'", JS)
        self.assertNotIn("tbl.id='cp-loop-tbl'", JS)
        self.assertNotIn("tbl.id='cp-dec-tbl'", JS)

    def test_every_id_the_script_reads_exists(self):
        p = _page()
        ids = set(p.ids)
        read = set(re.findall(r"getElementById\('([a-z][a-z0-9-]*)'\)", JS))
        # ids the script creates itself (cards and notes) or looks up with a prefix
        made = {"cp-tbl", "cp-note", "lane-none", "lane-note"}
        self.assertEqual(sorted(read - ids - made), [])


class StripLinksTest(unittest.TestCase):
    def test_stuck_and_hosts_tiles_open_their_tabs(self):
        p = _page()
        links = dict(re.findall(r'<div class="st-tile" id="(st-[a-z]+)"><a href="#([a-z-]+)">', HTML))
        self.assertEqual(links, {"st-stuck": "failed-panel", "st-hosts": "fleet-panel"})
        self.assertEqual(p.tab_of[links["st-stuck"]], "attention")
        self.assertEqual(p.tab_of[links["st-hosts"]], "fleet")
        init = _func_source("initTabs")
        self.assertIn('#status-strip a[href^="#"]', init)
        self.assertIn("goToAnchor(a.getAttribute('href').slice(1))", init)
        go = _func_source("goToAnchor")
        self.assertIn("tabOfElement(el)", go)
        self.assertIn("scrollIntoView", go)


_HASH_CASES = [
    ("", {"tab": None, "view": None, "job": None, "anchor": None}),
    ("#tab=control", {"tab": "control", "view": None, "job": None, "anchor": None}),
    ("#tab=control&view=lifecycle", {"tab": "control", "view": "lifecycle", "job": None, "anchor": None}),
    ("#tab=jobs&job=01a1-0000_ab", {"tab": "jobs", "view": None, "job": "01a1-0000_ab", "anchor": None}),
    ("#job=abc", {"tab": None, "view": None, "job": "abc", "anchor": None}),
    ("#failed-panel", {"tab": None, "view": None, "job": None, "anchor": "failed-panel"}),
    ("#tab=nope", {"tab": None, "view": None, "job": None, "anchor": None}),
    ("#tab=fleet&job=<script>", {"tab": "fleet", "view": None, "job": None, "anchor": None}),
    ("#TAB=delivery&view=Bad!", {"tab": "delivery", "view": None, "job": None, "anchor": None}),
    ("#tab=%61ttention", {"tab": "attention", "view": None, "job": None, "anchor": None}),
    ("#tab=%E0%A4%A", {"tab": None, "view": None, "job": None, "anchor": None}),
    ("#<img src=x>", {"tab": None, "view": None, "job": None, "anchor": None}),
]


class HashRoutingTest(unittest.TestCase):
    def test_parse(self):
        _node()
        prog = (
            "const TABS="
            + json.dumps(TABS)
            + ";\n"
            + _func_source("parseDashHash")
            + "\nprocess.stdout.write(JSON.stringify("
            + json.dumps([h for h, _ in _HASH_CASES])
            + ".map(parseDashHash)));"
        )
        got = _run(prog)
        for (h, want), have in zip(_HASH_CASES, got, strict=True):
            self.assertEqual(have, want, h)

    def test_the_block_declares_the_same_tabs(self):
        self.assertIn("const TABS=" + json.dumps(TABS).replace(" ", "").replace('"', "'") + ";", JS)

    def test_apply_hash_routes_tab_view_and_job(self):
        src = _func_source("applyHash")
        self.assertIn("goToAnchor(h.anchor", src)
        self.assertIn("setCpView(h.view)", src)
        self.assertIn("setLedgerState(h.view)", src)
        self.assertIn("wiOpenJob(h.job)", src)
        self.assertIn("hashchange", _func_source("initTabs"))
        # the job modal links to itself, and closing it drops the job from the address
        self.assertIn("&amp;job=${esc(job.id)}", _func_source("showJobModal"))
        self.assertIn("history.replaceState(null,'','#tab='+_activeTab)", _func_source("closeModalBtn"))


_SNAP_HARNESS = r"""
'use strict';
global.window={};
const calls=[];
global.api=(m,p)=>{calls.push(p);return Promise.resolve({path:p,jobs:[],hosts:[],agent_pools:[]});};
%ABSENT%
%OPTGET%
%FLEETAGENTS%
let _activeTab='attention';
%LOAD%
(async()=>{
  const out={};
  for(const t of %TABS%){
    _activeTab=t;calls.length=0;
    // each tab is measured on a fresh board: the slow feeds (triage, the
    // failure lists, the done-jobs list) carry their own poll interval
    for(const k in _feedAt)delete _feedAt[k];
    await loadSnapshot();out[t]=calls.slice();
  }
  // a feed fetched on the fleet tab keeps its answer on the jobs tab, unfetched
  _activeTab='fleet';calls.length=0;await loadSnapshot();
  _activeTab='jobs';calls.length=0;const s=await loadSnapshot();
  out.kept={costs:s.costs&&s.costs.path,fetched:calls.includes('/v1/stats/costs?group_by=provider&since_hours=24'),failures:s.failures};
  process.stdout.write(JSON.stringify(out));
})().catch(e=>{process.stderr.write(String(e&&e.stack||e));process.exit(1);});
"""

# The feeds the status strip reads on every tab (2026-11-28: the triage board and
# the failure lists kept their own poll interval, but they still answer the
# strip, so they are still fetched on a cycle).
STRIP_FEEDS = {
    "/v1/stats/spend/weekly",
    "/v1/hosts?include_stale=true",
    "/v1/jobs?status=queued&limit=250",
    "/v1/jobs?status=offered&limit=25",
    "/v1/jobs?status=running&limit=200",
    "/v1/jobs?status=claimed&limit=200",
    "/v1/jobs?status=dead-letter&limit=100",
    "/v1/jobs?status=failed&limit=100",
    "/v1/jobs?status=needs-review&limit=100",
    "/v1/hive/triage?limit=100",
    "/v1/work-items?completed=false&limit=50",
    "/v1/cp/overview",
    "/v1/jobs?status=failed_completion&limit=50",
}
TAB_FEEDS = {
    "attention": {"/v1/cp/lifecycle", "/v1/cp/questions", "/v1/work-items?completed=true&limit=15"},
    "control": {"/v1/hive/status", "/v1/cp/lifecycle", "/v1/cp/loops", "/v1/cp/decisions"},
    "delivery": {"/v1/hive/status", "/v1/cp/loops", "/v1/cp/lanes", "/v1/cp/upstream"},
    "fleet": {
        "/v1/stats/costs?group_by=provider&since_hours=24",
        "/v1/stats/workers?top_n=20",
        "/v1/stats/providers",
        "/v1/stats/provider-facts",
        "/v1/stats/spend",
        "/v1/agents?status=online",
        "/v1/cp/gpu-pool",
        "/v1/slots",
        "/v1/mnemos/servers",
    },
    "jobs": {"/v1/jobs?status=done&limit=20", "/v1/schedules", "/v1/work-items?completed=true&limit=15"},
}
# The triage board is not a status-strip feed any more (2026-11-28): it is a
# panel of the Attention tab, and the Delivery tab reads its rows too.
TRIAGE_TABS = {"attention", "delivery"}


class HiddenTabsDoNotPollTest(unittest.TestCase):
    def test_a_cycle_fetches_the_strip_feeds_and_the_open_tabs_feeds_only(self):
        _node()
        absent = re.search(r"^const _absent=.*$", JS, re.M).group(0)
        load = _block("// The open tab decides which feeds", "// ── status strip")
        prog = (
            _SNAP_HARNESS.replace("%ABSENT%", absent)
            .replace("%OPTGET%", _func_source("optGet"))
            .replace("%FLEETAGENTS%", _func_source("fleetAgentsFromHosts"))
            .replace("%LOAD%", load)
            .replace("%TABS%", json.dumps(TABS))
        )
        out = _run(prog)
        for tab in TABS:
            got = set(out[tab])
            self.assertEqual(len(out[tab]), len(got), f"{tab}: a feed fetched twice")
            # The triage board is fetched only on the tabs that read it.
            want = (STRIP_FEEDS | TAB_FEEDS[tab]) - {"/v1/hive/triage?limit=100"}
            if tab in TRIAGE_TABS:
                want = want | {"/v1/hive/triage?limit=100"}
            self.assertEqual(got, want, tab)
        # every feed is read by some tab or the strip
        everything = set().union(STRIP_FEEDS, *TAB_FEEDS.values())
        # Provider card feeds are fleet-only (three), the one agents feed (2026-11-28) and the shared weekly funding warning.
        self.assertEqual(len(everything), 32)
        # a skipped feed answers with its last value, and is not counted as a failure
        self.assertEqual(out["kept"]["costs"], "/v1/stats/costs?group_by=provider&since_hours=24")
        self.assertFalse(out["kept"]["fetched"])
        self.assertEqual(out["kept"]["failures"], 0)

    def test_refresh_all_renders_only_the_open_tab(self):
        _node()
        ra = _func_source("refreshAll")
        names = sorted(set(re.findall(r"\(\)=>(\w+)\(", ra)))
        stubs = "".join(f"function {n}(){{calls.push('{n}');}}\n" for n in names)
        prog = (
            "'use strict';\nconst calls=[];\n"
            + stubs
            + "let _refreshing=false,_refreshQueued=false,_snapHosts=null,_activeTab='attention';\n"
            "function scheduleRefresh(){}\nfunction feedHealthNote(){return '';}\n"
            "function noteBusResult(){}\nfunction busDownText(){return '';}\n"
            "function loadSnapshot(){calls.push('loadSnapshot');return Promise.resolve({hosts:[],failures:0});}\n"
            "global.document={getElementById:()=>({textContent:''})};\n"
            "let _lastSnap=null;\n" + ra + "\n"
            "(async()=>{const out={};for(const t of "
            + json.dumps(TABS)
            + "){_activeTab=t;calls.length=0;await refreshAll();out[t]=calls.slice();}\n"
            "_activeTab='jobs';calls.length=0;await refreshAll({hosts:[]});out.cached=calls.slice();\n"
            "process.stdout.write(JSON.stringify(out));})();"
        )
        out = _run(prog)
        per_tab = {
            "attention": {"refreshFailed", "refreshAborted"},
            "control": {"refreshControlLoops", "refreshCpPanel", "refreshLifecycle"},
            "delivery": {"refreshMergePass", "refreshUpstream"},
            "fleet": {
                "refreshFleet",
                "refreshGPU",
                "refreshGpuPool",
                "renderProviderSlots",
                "renderProviderCards",
                "refreshHosts",
                "refreshMnemosServers",
                "refreshCosts",
                "refreshWorkers",
                "renderFleetSummary",
            },
            "jobs": {"refreshJobs", "refreshRunning", "refreshResults", "refreshSchedules"},
        }
        always = {"loadSnapshot", "renderStatusStrip", "renderTabBadges", "renderWeeklyBudget", "afterTabRender"}
        for tab in TABS:
            self.assertEqual(set(out[tab]), always | per_tab[tab], tab)
        # every render step belongs to exactly one tab (or to every tab)
        self.assertEqual(set(names), always - {"loadSnapshot"} | set().union(*per_tab.values()))
        # a tab switch renders from the last snapshot without fetching
        self.assertNotIn("loadSnapshot", out["cached"])
        self.assertIn("refreshRunning", out["cached"])

    def test_api_usage_and_tab_switch(self):
        api = _func_source("refreshApiUsage")
        self.assertIn("_activeTab!=='fleet')return", api)
        # The board's own timers are pausable (2026-11-28): a hidden page polls
        # nothing and refreshes once when it comes back.
        self.assertIn("pausedInterval(refreshApiUsage, 30000)", JS)
        self.assertIn("pausedInterval(refreshAll, 15000)", JS)
        self.assertNotIn("setInterval(refreshApiUsage, 30000)", JS)
        self.assertNotIn("setInterval(refreshAll, 15000)", JS)
        show = _func_source("showTab")
        self.assertIn("refreshAll(_lastSnap)", show)
        self.assertIn("scheduleRefresh(0)", show)
        self.assertIn("feedForceTab(tab)", show)
        self.assertIn("if(tab==='fleet')refreshApiUsage()", show)


class ControlPlanePanelTest(unittest.TestCase):
    def test_one_panel_one_header_three_views(self):
        start = HTML.index('id="tab-control"')
        tab = HTML[start : HTML.index('id="tab-delivery"')]
        self.assertEqual(tab.count('class="panel'), 1, "the control-plane tab holds ONE panel")
        head = tab[tab.index('id="cp-panel"') : tab.index('id="cp-views"')]
        for hid in ("cp-summary", "cp-panel-notes", "cp-filter"):
            self.assertIn(f'id="{hid}"', head)
        views = re.findall(r'id="cp-view-(loops|decisions|lifecycle)" role="tabpanel"', tab)
        self.assertEqual(views, ["loops", "decisions", "lifecycle"])
        # one count per view, on the view's tab: loops, decisions, lifecycle total
        for cid in ("cp-cnt", "cpd-cnt", "lc-cnt"):
            self.assertEqual(HTML.count(f'id="{cid}"'), 1)
            self.assertIn(f'id="{cid}"', tab[tab.index('id="cp-views"') : tab.index('id="cp-view-loops"')])
        self.assertNotIn('id="cp-details"', HTML)

    def test_the_loops_table_carries_the_store_budget(self):
        _node()
        block = _block("// ── control plane: loops + merge lanes", "// ── end control plane ──")
        now = 1_793_720_000.0
        feed = {
            "writable": True,
            "store_present": True,
            "loops": [
                {
                    "loop": "verifier",
                    "mode": "live",
                    "heartbeat_at": now - 20,
                    "actions_in_window": 7,
                    "actions_per_hour": 20,
                    "configured": True,
                },
                {"loop": "placer", "mode": "off", "heartbeat_at": None, "configured": False},
            ],
        }
        prog = (
            "'use strict';\n"
            "class El{constructor(t){this.tagName=t;this.children=[];this.attrs={};this.style={};this._t='';this.className='';}\n"
            " set textContent(v){this._t=String(v);this.children=[];} get textContent(){return this._t+this.children.map(c=>c.textContent).join('|');}\n"
            " appendChild(c){this.children.push(c);return c;} setAttribute(k,v){this.attrs[k]=String(v);}}\n"
            "global.document={createElement:t=>new El(t),getElementById:()=>null};\n"
            "global.api=()=>Promise.reject(new Error('no'));global.showJobModal=()=>{};global.scheduleRefresh=()=>{};\n"
            "let _myUrn=null;\n"
            "function tqDecisionText(){return '';}\n"
            + block
            + "\nconst m=cpLoopsModel({cpLoops:"
            + json.dumps(feed)
            + "},"
            + repr(now)
            + ");\n"
            "const t=renderLoopsTable(m," + repr(now) + ");\n"
            "const head=t.children[0].children[0].children.map(c=>c.textContent);\n"
            "const rows=t.children[1].children.map(r=>r.textContent);\n"
            "process.stdout.write(JSON.stringify({head,rows,id:t.id}));"
        )
        out = _run(prog)
        self.assertEqual(out["head"], ["loop", "mode", "heartbeat", "now", "1h", "budget", "control"])
        self.assertEqual(out["id"], "cp-tbl")
        self.assertIn("7/20", out["rows"][0])
        self.assertIn("(unconfigured)", out["rows"][1])
        self.assertIn("—", out["rows"][1])  # no budget recorded: a dash, never a fake 0/0


_TQ_ROWS = [
    {"id": "a", "repo": "r", "head_branch": "b1", "status": "failed", "triage": {"category": "failed"}},
    {
        "id": "b",
        "repo": "r",
        "head_branch": "b2",
        "status": "dead-letter",
        "triage": {"category": "failed", "needs_human": True, "why": "x decision: abandon or retry?"},
    },
    {"id": "c", "repo": "r", "head_branch": "b3", "status": "needs-review", "triage": {"category": "new"}},
    {
        "id": "d",
        "repo": "r",
        "head_branch": "b4",
        "status": "needs-review",
        "triage": {"category": "new", "flow_state": "stuck"},
    },
    {"id": "e", "repo": "r", "head_branch": "b5", "status": "failed_completion", "triage": {"category": "owner_wait"}},
]


class AttentionAndLedgerStatesTest(unittest.TestCase):
    def test_attention_state_chips(self):
        _node()
        block = _block("// ── triage queue: why each row is here", "// ── end triage queue")
        prog = (
            "'use strict';\nglobal.localStorage={getItem(){return null;},setItem(){}};\n"
            "global.document={getElementById:()=>null};\n"
            + re.search(r"^function esc\(v\)\{.*\}$", JS, re.M).group(0)
            + "\n"
            + "function untilTime(){return '';}\n"
            + block
            + "\nconst rows="
            + json.dumps(_TQ_ROWS)
            + ";\n"
            "process.stdout.write(JSON.stringify({states:rows.map(attStatesOf),counts:attStateCounts(rows,3),"
            "stuck:attStateRows(rows,'stuck').map(r=>r.id),all:attStateRows(rows,'all').length,aborted:attStateRows(rows,'aborted').length}));"
        )
        out = _run(prog)
        self.assertEqual(
            out["states"],
            [["failed", "stuck"], ["dead-letter", "stuck", "question"], [], ["stuck"], ["failed", "stuck"]],
        )
        self.assertEqual(
            out["counts"], {"all": 8, "failed": 2, "dead-letter": 1, "stuck": 4, "question": 1, "aborted": 3}
        )
        self.assertEqual(out["stuck"], ["a", "b", "d", "e"])
        self.assertEqual((out["all"], out["aborted"]), (5, 0))  # ABORTED lists the aborted work items only
        markup = HTML[HTML.index('id="failed-panel"') : HTML.index('id="tab-control"')]
        self.assertLess(markup.index('id="att-states"'), markup.index('id="tq-classes"'))
        self.assertLess(markup.index('id="failed-list"'), markup.index('id="aborted-list"'))
        self.assertIn('#failed-panel[data-att="aborted"]', CSS)
        self.assertIn('#failed-panel:not([data-att="all"]):not([data-att="aborted"]) #aborted-wrap{display:none}', CSS)

    def test_ledger_run_state(self):
        _node()
        block = _block("// ── work-item ledger (operator 2026-11-06)", "// ── end work-item ledger")
        items = [
            {"completed": True, "stages": []},
            {
                "completed": False,
                "in_flight_stage": 1,
                "stages": [{"status": "done"}, {"status": "running", "in_flight": True}],
            },
            {"completed": False, "in_flight_stage": 0, "stages": [{"status": "claimed", "in_flight": True}]},
            {"completed": False, "in_flight_stage": 0, "stages": [{"status": "queued", "in_flight": True}]},
            {"completed": False, "in_flight_stage": None, "stages": [{"status": "done"}]},
            {"completed": False, "stages": [{"status": "offered", "in_flight": True}]},
            {},
        ]
        prog = (
            "'use strict';\nglobal.localStorage={getItem(){return null;},setItem(){}};\n"
            "global.document={getElementById:()=>null};\nconst _panelSig={};\n"
            + re.search(r"^function esc\(v\)\{.*\}$", JS, re.M).group(0)
            + "\n"
            + "function kindClass(){return 'kind-other';}\nfunction lcAge(){return '1m';}\nfunction lcId(v){return String(v||'').replace(/[^0-9A-Za-z_-]/g,'');}\n"
            + block
            + "\nconst items="
            + json.dumps(items)
            + ";\n"
            "process.stdout.write(JSON.stringify({s:items.map(wiRunState),card:wiCardHTML({id:'w1',stages:[{status:'running',in_flight:true}],in_flight_stage:0},0)}));"
        )
        out = _run(prog)
        self.assertEqual(out["s"], ["done", "running", "running", "queued", "queued", "queued", "queued"])
        self.assertIn('data-wstate="running"', out["card"])
        for rule in (
            '#ledger-panel[data-state="done"] #ledger-inflight{display:none}',
            '#ledger-panel:not([data-state="done"]) #ledger-done{display:none}',
            '#ledger-panel[data-state="queued"] #running-tbl,#ledger-panel[data-state="running"] #jobs-tbl{display:none}',
        ):
            self.assertIn(rule, CSS)
        states = re.findall(r'id="ledger-btn-(queued|running|done)" data-view="\1" aria-pressed="(true|false)"', HTML)
        self.assertEqual(states, [("queued", "true"), ("running", "false"), ("done", "false")])
        # a toggle group over one list, not tabs: no tabpanel shared by two tabs
        group = HTML[HTML.index('id="ledger-states"') - 60 : HTML.index('id="ledger-done"') + 120]
        self.assertNotIn('role="tab"', group)
        self.assertNotIn('role="tabpanel"', group)


if __name__ == "__main__":
    unittest.main()
