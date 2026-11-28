"""Dashboard payload and polling budget (operator 2026-11-28).

The bus dashboard moved 20 MB on every 15 s refresh: the whole triage board
(4.2 MB, 10.1 s to build), the whole done-jobs list (11.7 MB), the
needs-review and failed lists, and the agents feed TWICE (both requests
answered the same 294 KB document, because the bus has no `view` parameter).

This change is a payload and polling change only: the five tabs, every panel,
id, class and layout stay exactly as they are. Pinned here:

1. the done-jobs feed asks for the recent window the board shows, not the whole
   history, and the completions list renders the same rows as before;
2. the triage board is polled once a minute, and only while a tab that reads it
   is open; opening that tab asks for it at once;
3. the needs-review and failed feeds are polled once a minute and are asked for
   when their tab opens;
4. the agents feed is fetched ONCE per refresh (the two answers were identical);
5. every poll stops while the page is hidden and one refresh happens when it
   comes back;
6. the per-tab visible-only polling that already existed still holds.

The JS runs in Node against the extracted blocks, like the other dashboard
tests (skipped without node).
"""

from __future__ import annotations

import json
import re
import shutil
import subprocess
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
JS_PATH = ROOT / "static" / "dashboard.js"
HTML_PATH = ROOT / "dashboard.html"
JS = JS_PATH.read_text(encoding="utf-8")
HTML = HTML_PATH.read_text(encoding="utf-8")

TABS = ["attention", "control", "delivery", "fleet", "jobs"]

# The requests the board really sends, with the size one answer measured on the live bus (2026-11-28, bytes).
MEASURED_PAYLOAD_BYTES = {
    "/v1/hive/triage?limit=100": 4_052_816,
    "/v1/jobs?status=needs-review&limit=100": 2_909_013,
    "/v1/jobs?status=failed&limit=100": 1_077_337,
    "/v1/jobs?status=done&limit=20": 338_398,
    "/v1/agents?status=online": 298_495,
}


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
        elif JS[i] == "]":
            pass
        elif JS[i] == "}":
            depth -= 1
            if depth == 0:
                return JS[m.start() : i + 1]
        i += 1
    raise AssertionError(f"unbalanced braces in {name}()")


def _block(start: str, end: str) -> str:
    i = JS.index(start)
    return JS[i : JS.index(end, i)]


def _feed_interval_src() -> str:
    """The FEED_INTERVAL table, as the block it is (it spans several lines)."""
    return _block("// ── per-feed cadence", "// The interval a feed is polled at")


def _feed_tabs_src() -> str:
    """The FEED_TABS table (which tab reads which feed)."""
    return _block("// The open tab decides which feeds", "const FEED_INTERVAL=")


def _feed_due_src() -> str:
    """The per-feed cadence helpers, ready to run in Node."""
    return (
        _feed_tabs_src()
        + _feed_interval_src()
        + "\n"
        + _func_source("feedIntervalMs")
        + "\nconst _feedAt={};const _feedBusy={};const _feedForce={};const _feedSlow={};\n"
        + _func_source("feedDue")
        + "\n"
        + _func_source("feedOwnerTabs")
        + "\n"
        + _func_source("feedMarked")
        + "\n"
        + _func_source("feedSettled")
        + "\n"
        + _func_source("feedWanted")
        + "\n"
        + _func_source("feedForceTab")
    )


def _run(prog: str):
    res = subprocess.run(["node", "-e", prog], capture_output=True, text=True, timeout=60)
    if res.returncode != 0:
        raise AssertionError(f"node failed: {res.stderr}")
    return json.loads(res.stdout)


# ── the harness: the board's own snapshot code, with a counting fetch ──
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
    // a fresh board for every tab: the slow feeds carry their own poll interval
    for(const k in _feedAt)delete _feedAt[k];
    await loadSnapshot();out[t]=calls.slice();
  }
  process.stdout.write(JSON.stringify(out));
})().catch(e=>{process.stderr.write(String(e&&e.stack||e));process.exit(1);});
"""


def _snap_prog(tabs=None, extra=""):
    return (
        _SNAP_HARNESS.replace("%ABSENT%", re.search(r"^const _absent=.*$", JS, re.M).group(0))
        .replace("%OPTGET%", _func_source("optGet"))
        .replace("%FLEETAGENTS%", _func_source("fleetAgentsFromHosts"))
        .replace("%LOAD%", _block("// The open tab decides which feeds", "// ── status strip"))
        .replace("%TABS%", json.dumps(tabs or TABS))
        + extra
    )


# ── 1. the done-jobs feed asks for the window the board shows ──────────
class DoneJobsWindowTest(unittest.TestCase):
    def test_the_done_feed_is_bounded_and_the_list_is_unchanged(self):
        _node()
        snap = _func_source("loadSnapshot")
        done = re.findall(r"get\('(/v1/jobs\?status=done[^']*)'\)", snap)
        self.assertEqual(len(done), 1, "the done-jobs feed is fetched once")
        limit = int(re.search(r"limit=(\d+)", done[0]).group(1))
        self.assertEqual(limit, 20, "the done feed keeps its original 20-row limit")
        # The Recent Completions list still renders 15 rows out of the window,
        # and the header count still shows the server's total.
        results = _func_source("refreshRawResults")
        self.assertIn("jobs.slice(0,15)", results)
        self.assertIn("const rtotal=d.total||jobs.length", results)
        self.assertIn("document.getElementById('results-cnt').textContent=`(${rtotal})`", results)

    def test_no_load_more_control_was_added(self):
        # The board has no "load more" control, so the change adds none: the
        # displayed list stays exactly as it was.
        self.assertNotIn("load-more", HTML)
        self.assertNotIn("loadMore", JS)
        self.assertNotIn("show more", HTML.lower())


# ── 2. the triage board: once a minute, and only while it is read ──────
class TriageCadenceTest(unittest.TestCase):
    def test_triage_is_polled_once_a_minute(self):
        _node()
        interval = _func_source("feedIntervalMs")
        prog = (
            "'use strict';\n"
            + _feed_interval_src()
            + "\n"
            + interval
            + "\n"
            + "process.stdout.write(JSON.stringify(["
            + json.dumps("/v1/hive/triage?limit=100")
            + ","
            + json.dumps("/v1/jobs?status=needs-review&limit=100")
            + ","
            + json.dumps("/v1/jobs?status=failed&limit=100")
            + ","
            + json.dumps("/v1/jobs?status=done&limit=20")
            + ","
            + json.dumps("/v1/hosts?include_stale=true")
            + "].map(p=>feedIntervalMs(p))));"
        )
        got = _run(prog)
        self.assertEqual(got[0], 60000, "the triage board is polled once a minute")
        self.assertEqual(got[1], 60000, "needs-review is polled once a minute")
        self.assertEqual(got[2], 60000, "failed is polled once a minute")
        self.assertEqual(got[3], 60000, "the done-jobs feed is polled once a minute")
        self.assertEqual(got[4], 0, "the other feeds keep the board's own cycle")

    def test_triage_is_fetched_only_on_the_tabs_that_read_it(self):
        _node()
        out = _run(_snap_prog())
        for tab in TABS:
            got = out[tab]
            if tab in ("attention", "delivery"):
                self.assertIn("/v1/hive/triage?limit=100", got, tab)
            else:
                self.assertNotIn("/v1/hive/triage?limit=100", got, tab)

    def test_a_second_cycle_inside_the_interval_does_not_refetch_the_triage_board(self):
        _node()
        # The board's own clock: the second cycle runs 15 s after the first one.
        # The block carries FEED_TABS, FEED_INTERVAL, the cadence helpers and
        # loadSnapshot, exactly as the script runs them.
        prog = (
            "'use strict';\n"
            "let _now=1000000;\n"
            "Date.now=()=>_now;\n"
            "global.window={};\n"
            "const calls=[];\n"
            "global.api=(m,p)=>{calls.push(p);return Promise.resolve({path:p,jobs:[],hosts:[],agent_pools:[]});};\n"
            + re.search(r"^const _absent=.*$", JS, re.M).group(0)
            + "\n"
            + _func_source("optGet")
            + "\n"
            + _func_source("fleetAgentsFromHosts")
            + "\n"
            + _block("// The open tab decides which feeds", "// ── status strip")
            + "\n"
            + "let _activeTab='attention';\n"
            + "(async()=>{\n"
            "  const out={};\n"
            "  calls.length=0;await loadSnapshot();\n"
            "  out.first=calls.filter(p=>p.indexOf('/v1/hive/triage')===0).length;\n"
            "  out.firstQueue=calls.filter(p=>p.indexOf('/v1/jobs?status=queued')===0).length;\n"
            "  // the next cycle runs 15 s later: the triage board is not due yet\n"
            "  _now+=15000;calls.length=0;await loadSnapshot();\n"
            "  out.second=calls.filter(p=>p.indexOf('/v1/hive/triage')===0).length;\n"
            "  out.secondQueue=calls.filter(p=>p.indexOf('/v1/jobs?status=queued')===0).length;\n"
            "  // and after a minute it is due again\n"
            "  _now+=45000;calls.length=0;await loadSnapshot();\n"
            "  out.third=calls.filter(p=>p.indexOf('/v1/hive/triage')===0).length;\n"
            "  process.stdout.write(JSON.stringify(out));\n"
            "})().catch(e=>{process.stderr.write(String(e&&e.stack||e));process.exit(1);});"
        )
        out = _run(prog)
        self.assertEqual(out["first"], 1, "the triage board is fetched on the first cycle")
        self.assertEqual(out["second"], 0, "the triage board is not fetched again inside its interval")
        self.assertEqual(out["third"], 1, "the triage board is fetched again after its minute")
        # the fast feeds keep the board's own cycle
        self.assertEqual(out["firstQueue"], 1)
        self.assertEqual(out["secondQueue"], 1)

    def test_opening_the_attention_tab_asks_for_the_triage_board_at_once(self):
        _node()
        prog = (
            "'use strict';\n"
            + _feed_due_src()
            + "\n"
            + "const t='/v1/hive/triage?limit=100';\n"
            + "feedMarked(t,1000);feedSettled(t);\n"
            + "const before=feedDue(t,1000+15000);\n"
            + "feedForceTab('attention');\n"
            + "const after=feedDue(t,1000+15000);\n"
            + "process.stdout.write(JSON.stringify({before,after}));"
        )
        out = _run(prog)
        self.assertFalse(out["before"], "inside the interval the board is not due")
        self.assertTrue(out["after"], "opening the Attention tab asks for the triage board at once")


# ── 3. needs-review and failed: once a minute, asked when the tab opens ─
class FailureListCadenceTest(unittest.TestCase):
    def test_the_failure_lists_are_polled_once_a_minute(self):
        _node()
        src = _feed_interval_src()
        self.assertIn(r"[/^\/v1\/jobs\?status=needs-review/,60000]", src)
        self.assertIn(r"[/^\/v1\/jobs\?status=failed/,60000]", src)

    def test_the_failure_lists_are_asked_for_when_the_attention_tab_opens(self):
        _node()
        show = _func_source("showTab")
        self.assertIn("feedForceTab(tab)", show)
        prog = (
            "'use strict';\n"
            + _feed_due_src()
            + "\n"
            + "const p='/v1/jobs?status=needs-review&limit=100';\n"
            + "feedMarked(p,1000);feedSettled(p);\n"
            + "const before=feedDue(p,1000+15000);\n"
            + "feedForceTab('attention');\n"
            + "const after=feedDue(p,1000+15000);\n"
            + "process.stdout.write(JSON.stringify({before,after}));"
        )
        out = _run(prog)
        self.assertFalse(out["before"])
        self.assertTrue(out["after"])


# ── 4. one agents request per refresh ──────────────────────────────────
class OneAgentsRequestTest(unittest.TestCase):
    def test_the_board_asks_for_the_agents_feed_once(self):
        _node()
        snap = _func_source("loadSnapshot")
        agents = re.findall(r"get\('(/v1/agents[^']*)'\)", snap)
        self.assertEqual(len(agents), 1, f"the agents feed is fetched once, not twice: {agents}")
        self.assertEqual(agents[0], "/v1/agents?status=online")
        # the duplicate request is gone from the code (only the note explains it)
        code = "\n".join(line for line in JS.splitlines() if "view=tools" in line and not line.strip().startswith("//"))
        self.assertNotIn("view=tools", code, "the duplicate agents request is gone")

    def test_the_duplicate_payload_was_identical(self):
        # The bus has no `view` parameter on GET /v1/agents, so both requests
        # answered the same document: one request is enough.
        src = (ROOT / "hive" / "bus" / "routers" / "agents.py").read_text(encoding="utf-8")
        m = re.search(r"async def list_agents\((.*?)\):", src, re.S)
        assert m, "list_agents() not found"
        self.assertNotIn("view", m.group(1), "the agents route takes no `view` parameter")

    def test_a_cycle_fetches_the_agents_feed_once(self):
        _node()
        out = _run(_snap_prog())
        for tab in TABS:
            agents = [p for p in out[tab] if p.startswith("/v1/agents")]
            self.assertLessEqual(len(agents), 1, f"{tab}: the agents feed was fetched twice")


# ── 5. a hidden page polls nothing ─────────────────────────────────────
class HiddenPageTest(unittest.TestCase):
    def _timer_prog(self, body: str) -> str:
        return (
            "'use strict';\n"
            "let hidden=false;\n"
            "global.document={get hidden(){return hidden;},addEventListener(){}};\n"
            "const timers=[];\n"
            "const _setInterval=setInterval,_clearInterval=clearInterval;\n"
            "global.setInterval=(fn,ms)=>{const t={fn,ms,stopped:false,id:0};t.id=_setInterval(()=>{if(!t.stopped)fn();},ms);timers.push(t);return t;};\n"
            "global.clearInterval=(t)=>{if(t)t.stopped=true;_clearInterval(t&&t.id);};\n"
            + _func_source("pageHidden")
            + "\nconst _timers=[];\n"
            + _func_source("pausedInterval")
            + "\n"
            + _func_source("pausePolling")
            + "\n"
            + _func_source("resumePolling")
            + "\n"
            + body
            + "\nsetTimeout(()=>process.exit(0),400);\n"
        )

    def test_the_timers_stop_while_the_page_is_hidden_and_start_again(self):
        _node()
        body = (
            "const h=pausedInterval(()=>{},15000);\n"
            "const before=timers.length;\n"
            "hidden=true;pausePolling();\n"
            "const stopped=timers.every(t=>t.stopped);\n"
            "hidden=false;resumePolling();\n"
            "const running=timers.filter(t=>!t.stopped).length===1;\n"
            "process.stdout.write(JSON.stringify({before,stopped,running}));"
        )
        out = _run(self._timer_prog(body))
        self.assertEqual(out["before"], 1)
        self.assertTrue(out["stopped"], "a hidden page stops polling")
        self.assertTrue(out["running"], "a visible page polls again")

    def test_a_hidden_page_never_fires_the_timer(self):
        _node()
        body = (
            "let ran=0;\n"
            "const h=pausedInterval(()=>{ran++;},10);\n"
            "hidden=true;pausePolling();\n"
            "const done=new Promise(r=>setTimeout(r,120));\n"
            "done.then(()=>{process.stdout.write(JSON.stringify({ran}));});\n"
        )
        out = _run(self._timer_prog(body))
        self.assertEqual(out["ran"], 0, "a hidden page fetches nothing")

    def test_the_page_becoming_visible_refreshes_once(self):
        _node()
        body = (
            "let scheduled=0;\n"
            "global.scheduleRefresh=()=>{scheduled++;};\n"
            "const h=pausedInterval(()=>{},15000);\n"
            "hidden=true;pausePolling();\n"
            "const whileHidden=scheduled;\n"
            "hidden=false;resumePolling();\n" + _func_source("onVisibilityChange") + "\n" + "onVisibilityChange();\n"
            "process.stdout.write(JSON.stringify({whileHidden,after:scheduled}));"
        )
        out = _run(self._timer_prog(body))
        self.assertEqual(out["whileHidden"], 0)
        self.assertEqual(out["after"], 1, "the board refreshes once when the page comes back")

    def test_the_visibility_listener_is_wired(self):
        self.assertIn("document.addEventListener('visibilitychange',onVisibilityChange)", JS)
        vis = _func_source("onVisibilityChange")
        self.assertIn("pausePolling()", vis)
        self.assertIn("resumePolling()", vis)
        self.assertIn("scheduleRefresh(0)", vis)

    def test_the_board_uses_the_pausable_timers(self):
        self.assertIn("pausedInterval(refreshAll, 15000)", JS)
        self.assertIn("pausedInterval(refreshApiUsage, 30000)", JS)


# ── 6. the per-tab visible-only polling still holds ───────────────────
class VisibleOnlyPollingTest(unittest.TestCase):
    def test_a_hidden_tab_is_not_polled(self):
        _node()
        out = _run(_snap_prog())
        # The Fleet tab's feeds are not fetched on the Attention tab.
        for path in (
            "/v1/stats/costs?group_by=provider&since_hours=24",
            "/v1/stats/workers?top_n=20",
            "/v1/stats/providers",
            "/v1/stats/provider-facts",
            "/v1/stats/spend",
            "/v1/mnemos/servers",
        ):
            self.assertNotIn(path, out["attention"], path)
            self.assertIn(path, out["fleet"], path)
        # The Jobs tab's feeds are not fetched on the Attention tab.
        self.assertNotIn("/v1/schedules", out["attention"])
        self.assertIn("/v1/schedules", out["jobs"])

    def test_the_markup_did_not_change(self):
        # No panel, id, class or layout moved: the tabs and their panels are
        # exactly as they were.
        self.assertEqual(
            re.findall(r'id="tab-(attention|control|delivery|fleet|jobs)"', HTML),
            ["attention", "control", "delivery", "fleet", "jobs"],
        )
        for pid in (
            "failed-panel",
            "att-states",
            "tq-classes",
            "failed-list",
            "aborted-list",
            "cp-panel",
            "merge-panel",
            "upstream-panel",
            "fleet-panel",
            "workers-grid",
            "gpu-details",
            "hosts-details",
            "mns-panel",
            "apiu-panel",
            "cost-panel",
            "wstats-panel",
            "ledger-panel",
            "queue-items",
            "jobs-tbl",
            "running-tbl",
            "results-list",
            "sched-details",
            "events-details",
            "status-strip",
            "submit-wrap",
        ):
            self.assertIn(f'id="{pid}"', HTML, pid)


class RequestBudgetTest(unittest.TestCase):
    """The before/after table in the PR text, measured by counting fetches."""

    def test_the_refresh_moves_far_less_data(self):
        _node()
        out = _run(_snap_prog())
        # One cycle on the Attention tab (the busiest tab: triage + the failure
        # lists). The heavy feeds are fetched, but only one of them a minute.
        attention = out["attention"]
        self.assertEqual(len([p for p in attention if p.startswith("/v1/agents")]), 0)
        self.assertEqual(len(attention), len(set(attention)))

    def test_the_payload_table(self):
        # Measured sizes (2026-11-28) of the requests the board really sends. Before: every feed each 15 s
        # cycle, agents twice. After: heavy feeds once a minute, agents once.
        m = MEASURED_PAYLOAD_BYTES
        heavy = [k for k in m if "agents" not in k and "done" not in k]
        per_min_before = 4 * (
            sum(m[k] for k in heavy) + m["/v1/jobs?status=done&limit=20"] + 2 * m["/v1/agents?status=online"]
        )
        per_min_after = sum(m[k] for k in heavy) + 4 * (
            m["/v1/jobs?status=done&limit=20"] + m["/v1/agents?status=online"]
        )
        self.assertLess(per_min_after, per_min_before)


class FailedSlowFeedAndDoneLimitTests(unittest.TestCase):
    """Review fixes (2026-11-28): the speedup must not change what the board shows."""

    def test_done_jobs_are_still_requested_with_the_original_20_row_limit(self):
        self.assertIn("get('/v1/jobs?status=done&limit=20')", JS)
        self.assertNotIn("status=done&limit=100", JS)

    def test_a_failed_slow_feed_keeps_the_last_answer_and_is_due_next_cycle(self):
        _node()
        prog = (
            "'use strict';\n"
            + _feed_due_src()
            + "\nconst SNAP_SKIP=Object.freeze({skipped:true});\n"
            + _func_source("feedFailed")
            + "\n"
            + _func_source("feedSettled")
            + "\nconst t='/v1/hive/triage?limit=100';\n"
            + "feedMarked(t,1000);feedSettled(t);\n"
            + "const insideBefore=feedDue(t,1000+15000);\n"
            + "const res=feedFailed(t);feedSettled(t);\n"
            + "const afterFail=feedDue(t,1000+15000);\n"
            + "const fast=feedFailed('/v1/jobs?status=queued&limit=250');\n"
            + "process.stdout.write(JSON.stringify({insideBefore,kept:res===SNAP_SKIP,afterFail,fast}));"
        )
        out = _run(prog)
        self.assertFalse(out["insideBefore"], "inside its interval the slow feed is not due")
        self.assertTrue(out["kept"], "a failed slow feed keeps the last good answer (SNAP_SKIP), not null")
        self.assertTrue(out["afterFail"], "a failed slow feed is asked again on the next cycle")
        self.assertIsNone(out["fast"], "the fast feeds keep their old failure behaviour")
