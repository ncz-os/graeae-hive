"""Dashboard: the control-plane block — loops table, doctor drill-down, merge lanes.

2026-11-02: the doctor and merge-pass cards in the Worker Pool.
2026-11-04 (design-dashboard-doctor-mergepass): the two cards became the
Control loops panel (every loop's mode + heartbeat, the doctor's activity as
the drill-down of its row) and the Merge Pass panel (one lane per repo). Both
render from the shared snapshot: /v1/hive/status, the triage rows, and the
optional /v1/cp/loops and /v1/cp/lanes feeds.

Runs the real block of static/dashboard.js in Node against a small DOM stub
(same approach as test_dashboard_gpu_vendor_badge.py). The stub REFUSES any
non-empty innerHTML: every dynamic string must go through textContent, so a
hostile job kind / branch / reason / loop name can never become markup. The
serializer escapes text the way a browser does, and the tests assert the
hostile strings only ever appear escaped.
"""

from __future__ import annotations

import json
import re
import subprocess
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
JS_PATH = HERE / "static" / "dashboard.js"
HTML_PATH = HERE / "dashboard.html"
CSS_PATH = HERE / "static" / "dashboard.css"

START = "// ── control plane: loops + doctor + merge lanes"
END = "// ── end control plane"

HOSTILE = "<img src=x onerror=alert(1)><script>alert(2)</script>\"'&"
NOW = 2_000_000.0


def _block() -> str:
    src = JS_PATH.read_text(encoding="utf-8")
    i, j = src.index(START), src.index(END)
    return src[i:j]


def _helper() -> str:
    """tqDecisionText lives in the triage block (both blocks are tested standalone)."""
    src = JS_PATH.read_text(encoding="utf-8")
    return re.search(r"^function tqDecisionText\(t\)\{.*?\n\}\n", src, re.M | re.S).group(0)


_HARNESS = r"""
'use strict';
class El {
  constructor(tag){ this.tagName=tag; this.className=''; this.id=''; this.children=[]; this.attrs={};
    this.style={}; this._text=''; this.open=false; this.type=''; this.title=''; this.onclick=null; this.onchange=null;
    this.tabIndex=-1; this.disabled=false; this.selected=false; this._value=undefined; }
  set textContent(v){ this._text=String(v); this.children=[]; }
  get textContent(){ return this._text+this.children.map(c=>c.textContent).join(''); }
  set innerHTML(v){ if(String(v)!=='') throw new Error('innerHTML used in control plane: '+String(v).slice(0,80)); this._text=''; this.children=[]; }
  set value(v){ this._value=String(v); }
  get value(){ if(this._value!==undefined) return this._value; const s=this.children.find(c=>c.selected); return s?s.value:''; }
  appendChild(c){ this.children.push(c); return c; }
  removeChild(c){ this.children=this.children.filter(x=>x!==c); return c; }
  get firstChild(){ return this.children[0]||null; }
  setAttribute(k,v){ this.attrs[k]=String(v); }
  getAttribute(k){ return this.attrs[k]; }
  querySelectorAll(sel){ const out=[]; const walk=e=>{ for(const c of e.children){ if(c.tagName===sel) out.push(c); walk(c);} }; walk(this); return out; }
}
const escT=s=>String(s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');
const escA=s=>escT(s).replace(/"/g,'&quot;');
function html(e){
  let a='';
  if(e.className) a+=` class="${escA(e.className)}"`;
  if(e.id) a+=` id="${escA(e.id)}"`;
  if(e.title) a+=` title="${escA(e.title)}"`;
  if(e.tabIndex>=0) a+=` tabindex="${e.tabIndex}"`;
  for(const k of Object.keys(e.attrs)) a+=` ${k}="${escA(e.attrs[k])}"`;
  return `<${e.tagName}${a}>`+escT(e._text)+e.children.map(html).join('')+`</${e.tagName}>`;
}
const els={};
for(const id of ['cp-loops','merge-lanes','cp-cnt','merge-cnt']){ els[id]=new El('div'); els[id].id=id; }
global.document={ getElementById:id=>els[id]||null, createElement:t=>new El(t) };
const SNAP=%SNAP%;
const opened=[], puts=[];
global.api=(m,p,body)=>{ if(m==='PUT'){ puts.push([p,body]); return Promise.resolve({}); }
  if(p.startsWith('/v1/jobs/')){ opened.push(p); return Promise.resolve({id:'x'}); }
  return Promise.reject(new Error('unexpected '+m+' '+p)); };
global.showJobModal=()=>{};
global.scheduleRefresh=()=>{};
global.confirm=()=>%CONFIRM%;
global.alert=()=>{};
let _myUrn='urn:agent:human:dashboard-browser:1';
Date.now=()=>%NOW%*1000;
%HELPER%
%BLOCK%
(async()=>{
  refreshControlLoops(SNAP); refreshMergePass(SNAP);
  // click every job link once: it must fetch /v1/jobs/<encoded id> and nothing else
  const btns=[]; const walk=e=>{ for(const c of e.children){ if(c.tagName==='button') btns.push(c); walk(c);} }; walk(els['cp-loops']); walk(els['merge-lanes']);
  for(const b of btns) b.onclick();
  // flip every mode select to %FLIP% (a no-op when that is already its mode)
  const sels=els['cp-loops'].querySelectorAll('select');
  for(const s of sels){ s.value='%FLIP%'; await s.onchange(); }
  await new Promise(r=>setTimeout(r,0));
  // second render on the same snapshot must not throw (lsMount re-mount path)
  refreshControlLoops(SNAP); refreshMergePass(SNAP);
  process.stdout.write(JSON.stringify({
    loops:els['cp-loops'].children.map(html), loops_text:els['cp-loops'].textContent,
    lanes:els['merge-lanes'].children.map(html), lanes_text:els['merge-lanes'].children.map(c=>c.textContent),
    cp_cnt:els['cp-cnt'].textContent, merge_cnt:els['merge-cnt'].textContent,
    selects:sels.map(s=>s.value), opened, puts}));
})().catch(e=>{ process.stderr.write(String(e&&e.stack||e)); process.exit(1); });
"""


def _render(snap, confirm=True, flip="dry_run"):
    if subprocess.run(["node", "--version"], capture_output=True).returncode != 0:
        raise unittest.SkipTest("node not available for JS render test")
    prog = (
        _HARNESS.replace("%SNAP%", json.dumps(snap))
        .replace("%NOW%", repr(NOW))
        .replace("%CONFIRM%", "true" if confirm else "false")
        .replace("%FLIP%", flip)
        .replace("%HELPER%", _helper())
        .replace("%BLOCK%", _block())
    )
    res = subprocess.run(["node", "-e", prog], capture_output=True, text=True, timeout=30)
    if res.returncode != 0:
        raise AssertionError(f"node render failed: {res.stderr}")
    return json.loads(res.stdout)


def _activity(phase="idle", **extra):
    base = {
        "v": 1,
        "phase": phase,
        "current": None,
        "detail": "",
        "step": None,
        "since": NOW - 75,
        "tick": NOW - 2,
        "stale_after_sec": 240,
        "queue": {
            "backlog": 7,
            "reviews_in_flight": 0,
            "reviews_max": 3,
            "reviews_queued": 0,
            "fixes_open": 1,
            "fixes_max": 4,
        },
        "reviews": [],
        "last_actions": [],
        "routes": {"breakers": [], "spend_today": 1.25, "spend_cap": 5.0},
        "switches": {
            "remediate": "live",
            "author_gap": "dry-run",
            "anthropic": "off",
            "xai": "on",
            "codex_review": "off",
        },
        "slo": {"state": "ok", "breaches": [], "backlog": 7, "oldest_age_sec": 3700},
        "health": {
            "last_sweep": "sweep:remediation",
            "last_sweep_sec": 4.2,
            "errors_1h": 0,
            "merge_pass_heartbeat_age_sec": 40,
        },
    }
    base.update(extra)
    return base


def _doctor(badge, live=True, activity=None, why=""):
    return {
        "badge": badge,
        "live": live,
        "why": why,
        "host": "pythia",
        "heartbeat_age_sec": 3,
        "activity": activity if activity is not None else _activity(),
        "needs_human": {"operator": 2, "owners": {}},
    }


def _merge(badge="APPLY-OFF", live=True, **extra):
    base = {
        "badge": badge,
        "live": live,
        "why": "",
        "mode": "dry-run",
        "heartbeat_age_sec": 30,
        "live_record": None,
        "details_available": False,
        "repos": [{"repo": "graeae-hive", "counts": {"merged": 1, "waiting": 2, "blocked": 1}}],
        "recent": [],
        "would_merge": [],
        "last_decision_at": NOW - 600,
    }
    base.update(extra)
    return base


def _status(doctor, merge=None):
    return {"v": 1, "generated_at": NOW, "doctor": doctor, "merge_pass": merge or _merge()}


def _trow(jid, category, reason, owner, repo="graeae-hive", why="", branch="hv/x", **extra):
    row = {
        "id": jid,
        "status": "needs-review",
        "kind": "build:zeroclaw",
        "repo": repo,
        "head_branch": branch,
        "result": {"merge_ready": {"target": "deploy/integrate-20261017"}},
        "triage": {
            "category": category,
            "reason": reason,
            "owner": owner,
            "why": why,
            "sub": reason.replace("_", " "),
            "needs_human": owner in ("operator", "orchestrator"),
            "since": NOW - 600,
        },
    }
    row.update(extra)
    return row


def _snap(status, triage_rows=(), cp_loops=None, cp_lanes=None):
    return {
        "status": status,
        "triage": {"v": 1, "rows": list(triage_rows), "categories": []} if triage_rows is not None else None,
        "cpLoops": cp_loops,
        "cpLanes": cp_lanes,
    }


class ControlPlaneMarkupTest(unittest.TestCase):
    def test_panels_exist_and_refresh_is_wired(self):
        page = HTML_PATH.read_text(encoding="utf-8")
        self.assertNotIn('id="daemons-grid"', page, "the daemon cards left the Fleet panel")
        cp = page[page.index('id="cp-panel"') : page.index('id="merge-panel"')]
        self.assertIn('id="cp-loops"', cp)
        self.assertIn("aria-live", cp)
        mp = page[page.index('id="merge-panel"') : page.index('id="fleet-panel"')]
        self.assertIn('id="merge-lanes"', mp)
        self.assertIn("aria-live", mp)
        # order: triage, control loops, merge pass, fleet
        self.assertLess(page.index('id="failed-panel"'), page.index('id="cp-panel"'))
        self.assertLess(page.index('id="cp-panel"'), page.index('id="merge-panel"'))
        self.assertLess(page.index('id="merge-panel"'), page.index('id="fleet-panel"'))
        js = JS_PATH.read_text(encoding="utf-8")
        self.assertIn("()=>refreshControlLoops(snap),()=>refreshMergePass(snap)", js)
        self.assertNotIn("refreshLiveStatus", js)
        self.assertNotIn("refreshDoctor", js)
        code = re.sub(r"^\s*//.*$", "", _block(), flags=re.M)
        self.assertNotRegex(code, r"innerHTML|outerHTML|insertAdjacentHTML|document\.write")
        self.assertNotRegex(_block(), r"https?://")  # no external resources
        css = CSS_PATH.read_text(encoding="utf-8")
        for badge in ("idle", "sweeping", "reviewing", "fixing", "blocked", "stale", "offline", "apply-off", "online",
                      "live", "dry-run", "off", "apply"):
            self.assertIn(f".b-{badge}", css)
        for mode in ("live", "dry_run", "off", "unknown"):
            self.assertIn(f".cp-mode.m-{mode}", css)
        for state in ("waiting_review", "blocked_tests", "target_mismatch", "ready", "merged_24h"):
            self.assertIn(f".seg-{state}", css)
        # the daemon surfaces read the theme tokens (light theme applies)
        rule = re.search(r"\.daemon-card\{([^}]*)\}", css).group(1)
        self.assertIn("var(--panel)", rule)
        self.assertIn("var(--border)", rule)
        self.assertIn("var(--panel)", re.search(r"\.lane-card\{([^}]*)\}", css).group(1))

    def test_mode_control_is_an_operator_action(self):
        src = _block()
        self.assertIn("confirm(", src)
        self.assertIn("api('PUT','/v1/cp/loops/'+encodeURIComponent(loop)", src)
        self.assertIn("feed.writable===true", src)


class ControlLoopsTest(unittest.TestCase):
    def assert_safe(self, out):
        for h in out["loops"] + out["lanes"]:
            self.assertNotIn("<img", h)
            self.assertNotIn("<script", h)
            self.assertNotIn('" onerror', h)

    def test_idle_derived_from_hive_status(self):
        out = _render(_snap(_status(_doctor("IDLE"))))
        text = out["loops_text"]
        # the doctor's own facts stay in its drill-down ...
        for want in (
            "backlog 7",
            "reviews 0/3",
            "fixes open 1/4",
            "SLO ok",
            "spend $1.25/$5.00",
            "breakers closed",
            "last sweep sweep:remediation took 4s",
            "idle for 1m15s",
        ):
            self.assertIn(want, text)
        # ... but facts another panel owns are not repeated here
        self.assertNotIn("needs-human", text)  # the Triage Queue counts rows that wait for a person
        self.assertNotIn("merge-pass heartbeat", text)  # the merge_pass loop row carries its heartbeat
        html = "".join(out["loops"])
        self.assertIn('class="dc-badge b-idle"', html)
        # loops derived from the status: the doctor, its switches, the supervisor-less record, the merge pass
        rows = re.findall(r'data-loop="([^"]+)"', html)
        self.assertEqual(rows, ["doctor", "doctor·remediate", "doctor·author-gap", "doctor·anthropic", "doctor·xai",
                                "doctor·codex-review", "merge_pass"])
        self.assertRegex(html, r'data-loop="doctor"[^>]*>.*?cp-mode m-live"[^>]*>LIVE<')
        self.assertRegex(html, r'data-loop="doctor·author-gap"[^>]*>.*?cp-mode m-dry_run"[^>]*>DRY-RUN<')
        self.assertRegex(html, r'data-loop="doctor·anthropic"[^>]*>.*?cp-mode m-off"[^>]*>OFF<')
        self.assertRegex(html, r'data-loop="merge_pass"[^>]*>.*?cp-mode m-dry_run"[^>]*>DRY-RUN<')
        self.assertIn(">APPLY-OFF<", html)
        self.assertEqual(out["selects"], [], "no mode control without /v1/cp/loops")
        self.assertIn("derived from /v1/hive/status (no /v1/cp/loops)", text)
        self.assertIn("· derived)", out["cp_cnt"])
        self.assertIn("doctor · IDLE on pythia · idle for 1m15s · backlog 7", text)

    def test_reviewing_with_hostile_strings(self):
        act = _activity(
            "reviewing",
            current={
                "job": "0f3c2a9e-1b2c-4d5e-8f90-123456789abc",
                "kind": HOSTILE,
                "repo": "graeae-hive",
                "branch": HOSTILE,
            },
            detail=HOSTILE,
            reviews=[
                {"job": "j-2", "kind": "code-edit", "repo": "r", "branch": HOSTILE, "route": HOSTILE, "since": NOW - 30}
            ],
            last_actions=[{"at": NOW - 5, "action": HOSTILE, "result": HOSTILE, "job": 'evil" onclick="x'}],
            routes={
                "breakers": [{"route": HOSTILE, "state": "open", "kind": HOSTILE}],
                "spend_today": 6.0,
                "spend_cap": 5.0,
            },
            switches={HOSTILE: HOSTILE},
        )
        rows = [
            _trow("j-3", "owner_wait", "merge_pass_blocked_tests", "operator", repo=HOSTILE, branch=HOSTILE,
                  why=f"merge pass blocked 9f3c2a (tests); decision: {HOSTILE}", kind=HOSTILE),
        ]
        out = _render(
            _snap(
                _status(
                    _doctor("REVIEWING", activity=act),
                    _merge(recent=[{"job": "j-9", "decision": "merged", "repo": HOSTILE, "branch": HOSTILE,
                                    "target": HOSTILE, "reason": HOSTILE, "at": NOW - 9}]),
                ),
                rows,
            )
        )
        self.assert_safe(out)
        html = "".join(out["loops"])
        self.assertIn("&lt;script&gt;alert(2)&lt;/script&gt;", html)
        self.assertIn(HOSTILE, out["loops_text"])  # shown verbatim as text
        self.assertIn(">REVIEWING<", html)
        # a review in flight is a Triage row: counted, not listed again
        self.assertIn("1 review in flight (see Triage Queue)", out["loops_text"])
        # Job links fetch only /v1/jobs/<id>; an id that is not id-shaped is plain text, not a link.
        self.assertIn("/v1/jobs/0f3c2a9e-1b2c-4d5e-8f90-123456789abc", out["opened"])
        self.assertTrue(all(re.fullmatch(r"/v1/jobs/[A-Za-z0-9._:%-]+", p) for p in out["opened"]))
        self.assertNotIn('onclick="x', "".join(out["loops"] + out["lanes"]))
        # the hostile repo became a lane with an escaped name and a blocker
        lanes = "".join(out["lanes"])
        self.assertIn("&lt;img src=x", lanes)
        self.assertIn("blocked: tests", "".join(out["lanes_text"]))
        self.assertIn("merged 24 h 1", "".join(out["lanes_text"]))

    def test_stale_and_offline(self):
        act = _activity("reviewing", tick=NOW - 900)
        out = _render(_snap(_status(_doctor("STALE", live=False, activity=act, why="no activity update for 900s"))))
        html = "".join(out["loops"])
        self.assertIn(">STALE<", html)
        text = out["loops_text"]
        self.assertIn("no activity update for 900s", text)
        self.assertIn("last seen: reviewing, 15m00s ago", text)
        self.assertNotIn("reviewing for", text)  # never rendered as current work
        self.assertRegex(html, r'data-loop="doctor"[^>]*>.*?cp-mode m-off"[^>]*>OFF<')
        out = _render(
            _snap(
                _status(
                    _doctor("OFFLINE", live=False, activity={}, why="no agent registered"),
                    _merge("OFFLINE", live=False, why="no agent registered"),
                )
            )
        )
        html = "".join(out["loops"])
        self.assertIn(">OFFLINE<", html)
        self.assertRegex(html, r'data-loop="merge_pass"[^>]*>.*?cp-mode m-off"[^>]*>OFF<')
        self.assertIn("no agent registered", out["loops_text"])
        self.assertIn("no merge candidates on the board · merge pass OFFLINE: no agent registered", "".join(out["lanes_text"]))

    def test_unknown_badge_and_bus_down(self):
        out = _render(_snap(_status(_doctor("<b>PWNED</b>"))))
        self.assertIn(">UNKNOWN<", "".join(out["loops"]))
        self.assertNotIn("PWNED", "".join(out["loops"]))
        down = _render(_snap(None, triage_rows=None))
        self.assertIn("control-plane status unavailable", down["loops_text"])
        self.assertIn("doctor · UNKNOWN · status unavailable", down["loops_text"])
        self.assertIn("merge pass status unavailable", "".join(down["lanes_text"]))
        self.assertEqual(down["cp_cnt"], "")

    def test_loops_feed_with_mode_control(self):
        feed = {
            "v": 1,
            "writable": True,
            "loops": [
                {"loop": "placer", "mode": "live", "host": "pythia", "heartbeat_at": NOW - 3, "stale_after_sec": 120,
                 "phase": "idle", "actions_1h": 12, "errors_1h": 0},
                {"loop": "verifier", "mode": "dry_run", "heartbeat_at": NOW - 8, "phase": "suite on HYDRA",
                 "since": NOW - 61, "current": {"job": "0f3c2a9e-1b2c-4d5e-8f90-123456789abc", "kind": "build", "repo": "r", "branch": "b"},
                 "actions_1h": 3, "errors_1h": 0},
                {"loop": "deployer", "mode": "off", "heartbeat_at": None, "phase": ""},
                {"loop": HOSTILE, "mode": HOSTILE, "heartbeat_at": NOW - 900, "stale_after_sec": 120, "phase": HOSTILE},
            ],
        }
        out = _render(_snap(_status(_doctor("IDLE")), cp_loops=feed), confirm=True, flip="dry_run")
        html = "".join(out["loops"])
        self.assertIn("&lt;script&gt;", html)
        self.assertNotIn("<script", html)
        rows = re.findall(r'data-loop="([^"]+)"', html)
        self.assertEqual(rows[:3], ["placer", "verifier", "deployer"])
        self.assertRegex(html, r'data-loop="placer"[^>]*>.*?cp-mode m-live"[^>]*>LIVE<')
        self.assertRegex(html, r'data-loop="deployer"[^>]*>.*?cp-mode m-off"[^>]*>OFF<')
        self.assertIn(">UNKNOWN<", html)  # a mode outside off|dry_run|live
        text = out["loops_text"]
        self.assertIn("12 act · 0 err", text)
        self.assertIn("suite on HYDRA for 1m01s", text)
        self.assertIn("3s ago", text)
        self.assertIn("never", text)  # deployer has no heartbeat
        self.assertNotIn("derived", out["cp_cnt"])
        # the control: one select per well-formed loop; the hostile loop (bad name, unknown mode) gets none
        self.assertEqual(len(out["selects"]), 3)
        # confirmed flips PUT the new mode; a no-op (verifier already dry_run) sends nothing
        self.assertEqual(sorted(p for p, _ in out["puts"]), ["/v1/cp/loops/deployer", "/v1/cp/loops/placer"])
        self.assertTrue(all(b["mode"] == "dry_run" for _, b in out["puts"]))
        # the doctor's own card is still the drill-down
        self.assertIn("backlog 7", text)
        # a declined confirm reverts the select and sends nothing
        out = _render(_snap(_status(_doctor("IDLE")), cp_loops=feed), confirm=False, flip="off")
        self.assertEqual(out["puts"], [])
        self.assertEqual(out["selects"], ["live", "dry_run", "off"])
        # the feed without writable hides the control
        feed["writable"] = False
        out = _render(_snap(_status(_doctor("IDLE")), cp_loops=feed))
        self.assertEqual(out["selects"], [])


class MergeLanesTest(unittest.TestCase):
    def _rows(self):
        return [
            _trow("01a1", "merge_ready", "merge_ready", "merge_pass"),
            _trow("01a2", "merge_ready", "merge_ready", "merge_pass"),
            _trow("01a3", "new", "awaiting_strong_review", "doctor"),
            _trow("01a4", "code_change", "fix_in_flight", "doctor"),
            _trow("01a5", "owner_wait", "merge_pass_blocked_tests", "operator",
                  why="merge pass blocked 9f3c2a1b (tests); decision: rerun the base suite on HYDRA, or revert 9f3c2a?"),
            _trow("01a6", "stale_base", "merge_pass_blocked_conflict", "operator", why="merge pass blocked 9f3c2a1b (conflict); decision: rebase"),
            _trow("01a7", "new", "review_in_flight", "doctor", repo="fleet-ops", result={}),
            _trow("01a8", "failed", "", "doctor"),  # not a merge candidate
            _trow("01a9", "report", "", "doctor"),  # not a merge candidate
        ]

    def test_lanes_derived_from_triage_rows_and_decisions(self):
        live = {
            "phase": "verifying",
            "mode": "apply",
            "apply_repos": {"graeae-hive": True, "fleet-ops": False},
            "last_pass": {"at": NOW - 120, "duration_sec": 95},
            "current": {"job": "j-5", "repo": "graeae-hive", "branch": "opus/x", "target": "deploy/integrate",
                        "step": "suite on HYDRA", "since": NOW - 61},
        }
        recent = [
            {"job": "j-6", "decision": "merged", "repo": "graeae-hive", "branch": "b1", "target": "deploy/integrate-20261017", "at": NOW - 1800},
            {"job": "j-7", "decision": "merged", "repo": "graeae-hive", "branch": "b2", "target": "deploy/integrate-20261017", "at": NOW - 7200},
            {"job": "j-8", "decision": "merged", "repo": "graeae-hive", "branch": "b3", "at": NOW - 90000},  # older than 24 h
            {"job": "j-9", "decision": "waiting", "repo": "graeae-hive", "branch": "b4", "at": NOW - 60},
        ]
        snap = _snap(_status(_doctor("IDLE"), _merge("VERIFYING", mode="apply", live_record=live, recent=recent)), self._rows())
        out = _render(snap)
        self.assertEqual(out["merge_cnt"], "(2 lanes · derived)")
        html = out["lanes"]
        # the blocked lane sorts first
        self.assertIn('data-lane="graeae-hive"', html[0])
        self.assertIn('data-lane="fleet-ops"', html[1])
        self.assertIn('tabindex="0"', html[0])  # keyboard-focusable card
        hive = out["lanes_text"][0]
        for want in (
            "graeae-hive→deploy/integrate-20261017",
            "APPLY",
            "heartbeat 30s ago",
            "last pass 2m00s ago took 1m35s",
            "waiting for review 2",  # new + code_change
            "blocked by tests 1",
            "target mismatch 1",
            "ready 2",
            "merged 24 h 2",
            "throughput 0.08 /h",
            "suite on HYDRA for 1m01s",
            "⛔ blocked: tests → operator · since 10m00s ago · rerun the base suite on HYDRA, or revert 9f3c2a?",
            "candidates (6)",
        ):
            self.assertIn(want, hive, want)
        self.assertIn('class="dc-badge b-apply"', html[0])
        self.assertRegex(html[0], r'aria-label="candidates: waiting for review 2, blocked by tests 1, target mismatch 1, ready 2, merged 24 h 2"')
        self.assertIn('class="seg seg-blocked_tests"', html[0])
        ops = out["lanes_text"][1]
        self.assertIn("DRY-RUN", ops)
        self.assertIn("target unknown", ops)
        self.assertIn("waiting for review 1", ops)
        self.assertIn("nothing merged in 24 h", ops)
        self.assertIn("no blocker", ops)
        self.assertIn("derived from /v1/hive/triage + /v1/hive/status (no /v1/cp/lanes)", out["lanes_text"][-1])

    def test_lanes_feed(self):
        feed = {
            "v": 1,
            "lanes": [
                {
                    "lane": "graeae-hive", "repo": "graeae-hive", "target": "deploy/integrate-20261017", "apply": True, "mode": "live",
                    "heartbeat_at": NOW - 31, "stale_after_sec": 600,
                    "last_pass": {"at": NOW - 120, "duration_sec": 95, "candidates": 7},
                    "base_suite": {"sha": "9f3c2a1b", "result": "green", "cached": True},
                    "counts": {"waiting_review": 2, "blocked_tests": 1, "target_mismatch": 1, "ready": 3, "merged_24h": 5},
                    "candidates": [{"job": "01a1a000-0000-7000-8000-000000000003", "kind": "build:zeroclaw", "branch": HOSTILE,
                                    "state": "blocked_tests", "reason": HOSTILE, "owner": "operator", "human": "jperlow", "since": NOW - 3600}],
                    "throughput": {"merged_per_hour": 0.21, "hours": [0] * 20 + [1, 0, 2, 2]},
                    "blocker": {"class": "tests", "reason": HOSTILE, "owner": "operator", "human": "jperlow", "since": NOW - 3600,
                                "job": "01a1a000-0000-7000-8000-000000000003"},
                },
                {"lane": "fleet-ops", "repo": "fleet-ops", "target": "main", "apply": False, "heartbeat_at": NOW - 5000, "stale_after_sec": 600,
                 "counts": {"waiting_review": 1, "ready": 1}},
            ],
        }
        out = _render(_snap(_status(_doctor("IDLE")), [], cp_lanes=feed))
        self.assertEqual(out["merge_cnt"], "(2 lanes)")
        hive = out["lanes_text"][0]
        for want in ("APPLY", "heartbeat 31s ago", "base suite green @ 9f3c2a1b (cached)", "blocked by tests 1", "ready 3",
                     "merged 24 h 5", "throughput 0.21 /h", "⛔ blocked: tests → operator jperlow · since 1h00m ago", "candidates (1)",
                     "owner operator jperlow"):
            self.assertIn(want, hive, want)
        self.assertIn(HOSTILE, hive)
        self.assertNotIn("<script", "".join(out["lanes"]))
        self.assertIn("&lt;script&gt;", "".join(out["lanes"]))
        self.assertIn("/v1/jobs/01a1a000-0000-7000-8000-000000000003", out["opened"])
        ops = out["lanes_text"][1]
        self.assertIn("DRY-RUN", ops)
        self.assertIn("heartbeat 1h23m ago", ops)
        self.assertIn("ready rows would merge (dry-run)", ops)
        self.assertIn("lane-stale", out["lanes"][1])
        # 24 sparkline bars, zero hours flagged
        self.assertEqual(out["lanes"][0].count("<i"), 24)
        self.assertEqual(out["lanes"][0].count('<i class="z"'), 21)


if __name__ == "__main__":
    unittest.main()
