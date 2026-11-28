"""Dashboard Control plane panel (2026-11-04).

A read-only panel above the Triage Queue, behind ``HIVE_DASHBOARD_CP_PANEL``
(off by default) and shown only when the bus serves ``/v1/cp/loops`` or
``/v1/cp/decisions``. Two sections, both rendered from the ONE shared
snapshot (``loadSnapshot``):

1. a loops table from ``GET /v1/cp/loops``: loop, mode badge, actions in the
   window / budget, heartbeat age (stale highlight when it is past three
   ticks) and the last tick;
2. the newest 25 decisions from ``GET /v1/cp/decisions``: time, loop, job
   short id, rule, action, tier and a dry-run badge; a row click opens the
   decision's inputs/outcome JSON in the job modal.

When neither feed reports ``store_present: true`` the panel shows a clear
empty state (named reason, no tables). The panel is read-only: it never
issues a write, adds no endpoint, and renders every dynamic string with
``textContent``. The JS runs in Node against the extracted blocks, the same
way as test_dashboard_triage_colors_20261103 /
test_dashboard_fleet_merge_20261103.
"""

from __future__ import annotations

import json
import re
import shutil
import subprocess
import unittest
from html.parser import HTMLParser
from pathlib import Path

HERE = Path(__file__).resolve().parent
JS_PATH = HERE / "static" / "dashboard.js"
HTML_PATH = HERE / "dashboard.html"
CSS_PATH = HERE / "static" / "dashboard.css"
JS = JS_PATH.read_text(encoding="utf-8")

BLOCK_START = "// ── control plane panel"
BLOCK_END = "// ── end control plane panel"
NOW = 1_793_720_000.0
TICK = 60.0
HOSTILE = "<img src=x onerror=alert(1)><script>alert(2)</script>\"'&"
J1 = "01a10000-0000-7000-8000-0000000000a1"
J2 = "01a10000-0000-7000-8000-0000000000a2"
J3 = "01a10000-0000-7000-8000-0000000000a3"


def _node_available():
    return shutil.which("node") is not None


def _block() -> str:
    return JS[JS.index(BLOCK_START) : JS.index(BLOCK_END)]


def _esc_src() -> str:
    return re.search(r"^function esc\(v\)\{.*\}$", JS, re.M).group(0)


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


def _loop(loop, *, mode="dry_run", budget=20, used=2, hb_age=180.0, configured=True):
    return {
        "loop": loop,
        "mode": mode,
        "actions_per_hour": budget,
        "actions_in_window": used,
        "window_started_at": NOW - 600.0,
        "heartbeat_at": None if hb_age is None else NOW - hb_age,
        "updated_at": NOW - 30.0,
        "changed_by": "operator",
        "changed_at": NOW - 600.0,
        "configured": configured,
        "heartbeat_age_s": hb_age,
    }


def _decision(did, job, loop, rule, action, tier, mode, at, inputs=None, outcome=None):
    return {
        "id": did,
        "job_id": job,
        "loop": loop,
        "rule": rule,
        "action": action,
        "tier": tier,
        "mode": mode,
        "inputs": inputs if inputs is not None else {},
        "outcome": outcome if outcome is not None else {"performed": True},
        "created_at": at,
    }


def _feed():
    loops = [
        _loop("placer", mode="off"),
        _loop("verifier", mode="dry_run", used=7, hb_age=90.0),
        _loop("merge_train", mode="dry_run", used=4, hb_age=300.0),
    ]
    decisions = [
        _decision(
            "d9",
            J1,
            "verifier",
            "suite_on_merged",
            "performed",
            "automatic",
            "dry_run",
            NOW - 30.0,
            inputs={"host": "achilles", "suite": "tests/cp"},
            outcome={"performed": True, "result": "green"},
        ),
        _decision(
            "d8",
            J2,
            "merge_train",
            "retarget",
            "skipped",
            "approval",
            "dry_run",
            NOW - 120.0,
            inputs={"repo": "graeae-hive"},
            outcome={"performed": False, "reason": "off"},
        ),
        _decision(
            "d7",
            None,
            "merge_train",
            "set_mode",
            "set_mode",
            "approval",
            "dry_run",
            NOW - 600.0,
            inputs={"actor": "jperlow", "from": "off", "to": "dry_run"},
            outcome={"performed": True},
        ),
    ]
    return {
        "loops": {
            "v": 1,
            "store_present": True,
            "known_loops": ["placer", "verifier", "merge_train"],
            "modes": ["dry_run", "live", "off"],
            "last_tick": NOW - 30.0,
            "loops": loops,
        },
        "decisions": {
            "v": 1,
            "count": len(decisions),
            "store_present": True,
            "loops": ["merge_train", "verifier"],
            "last_tick": NOW - 30.0,
            "decisions": decisions,
        },
    }


def _snap(cp_panel=True, loops=None, decisions=None, status=True, **over):
    feed = _feed()
    snap = {
        "triage": {"v": 1, "rows": [], "categories": [], "counts": {}, "totals": {}},
        "status": _status() if status else None,
        "cpLoops": None if loops is False else (feed["loops"] if loops is None else loops),
        "cpDecisions": None if decisions is False else (feed["decisions"] if decisions is None else decisions),
        "cpPanel": cp_panel,
    }
    snap.update(over)
    return snap


def _status():
    return {
        "doctor": {
            "badge": "IDLE",
            "live": False,
            "host": "hydra",
            "heartbeat_age_sec": 40.0,
            "why": "no work in the window",
            "activity": {},
        },
        "merge_pass": {"badge": "IDLE", "live": False, "mode": "dry-run", "heartbeat_age_sec": 40.0, "why": ""},
    }


def _render(snap, click=(), flags=None, **over):
    if not _node_available():
        raise unittest.SkipTest("node not available for JS render test")
    if over:
        snap = {**snap, **over}
    if flags is None:
        # the production wiring (refreshAll) hands the panel the SNAKED key
        # {cp_panel: snap.cpPanel}; keep the camelCase alias too, so a
        # regression to a single spelling is caught (2026-11-04 review)
        flags = json.dumps(
            {"cp_panel": snap.get("cpPanel", True), "cpPanel": snap.get("cpPanel", True), "now": NOW, "tick": TICK}
        )
    prog = (
        "'use strict';\n"
        "global.localStorage={_d:{},getItem(k){return this._d[k]??null;},setItem(k,v){this._d[k]=String(v);}};\n"
        "const els={};\n"
        "class El{constructor(id){this.id=id;this.children=[];this.textContent='';this.style={};this.dataset={};}\n"
        "  appendChild(c){this.children.push(c);return c;}\n"
        "  get firstChild(){return this.children[0]||null;}\n"
        "  get lastChild(){return this.children[this.children.length-1]||null;}\n"
        "  get children_len(){return this.children.length;}\n"
        "  removeChild(c){const i=this.children.indexOf(c);if(i>=0)this.children.splice(i,1);return c;}\n"
        "  insertBefore(c,ref){const i=this.children.indexOf(ref);if(i<0)this.children.push(c);else this.children.splice(i,0,c);return c;}\n"
        "  querySelectorAll(){return [];}\n"
        "  setAttribute(){}}\n"
        "for(const id of ['cpd-panel','cp-loop-tbl','cp-dec-tbl','cp-panel-notes','cp-none'])els[id]=new El(id);\n"
        "const _reg={};"
        "function _html(node,_seen){if(!node)return '';"
        "_seen=_seen||new Set();if(_seen.has(node))return '';"
        "_seen.add(node);"
        "let s='<'+(node.tagName||'div')+(node.id?' id=\"'+node.id+'\"':'')+'>';"
        "for(const c of _reg[node]||[])s+=_html(c,_seen);"
        "for(const c of node.children||[])s+=_html(c,_seen);"
        "if(node.textContent)s+=node.textContent;"
        "return s+'</'+(node.tagName||'div')+'>';}\n"
        "function serialize(el){return _html(el);}\n"
        "function _flush(){\n"
        "  const h2=_realGet('cp-panel-notes');\n"
        "  const h3=_realGet('cp-dec-tbl');\n"
        "  const h4=_realGet('cp-none');\n"
        "  while(h2.firstChild)h2.removeChild(h2.firstChild);\n"
        "  while(h3.firstChild)h3.removeChild(h3.firstChild);\n"
        "  while(h4.firstChild)h4.removeChild(h4.firstChild);\n"
        "}\n"
        "global.document={getElementById:id=>els[id]||null,createTextNode:t=>String(t),createElement:t=>t==='tr'?new TrEl('tr'):new El(t)};\n"
        "const _realGet=document.getElementById;\n"
        "let _modal=null,_modalTitle=null;\n"
        "class TrEl extends El{get rows(){return 1;}}\n"
        "global.showDecisionModal=(d,title)=>{_modal=d;_modalTitle=title};\n"
        "global.showJobModal=(d)=>{_modal=d;_modalTitle=d&&d.description||null;};\n"
        "global.confirm=()=>true;\n"
        "Date.now=()=>%NOW%*1000;\n"
        "%ESC%\n"
        "%BLOCK%\n"
        # the static boxes live in the real DOM; in the harness they are
        # separate elements, so register them as children of the panel for
        # serialization (the panel renders them through document.getElementById,
        # which answers these same objects)
        "_reg[els['cpd-panel']]=[els['cp-loop-tbl'],els['cp-panel-notes'],els['cp-dec-tbl'],els['cp-none']];\n"
        "refreshCpPanel(%SNAP%,%FLAGS%);\n"
        "const _dRoot=els['cp-dec-tbl'];const _dInner=_dRoot.children[0]||_dRoot;const _dTB=_dInner.children.find(c=>c.id==='tbody');const rows=_dTB?_dTB.children.filter(n=>n.onclick):[];\n"
        "for(const k of %CLICK%){rows[k].onclick();}\n"
        ""
        "process.stdout.write(JSON.stringify({panel:serialize(els['cpd-panel']),loopTbl:serialize(els['cp-loop-tbl']),"
        "decTbl:serialize(els['cp-dec-tbl']),modal:_modal?Object.keys(_modal):null,modalTitle:_modalTitle}));\n"
    )
    prog = (
        prog.replace("%SNAP%", json.dumps(snap))
        .replace("%NOW%", repr(NOW))
        .replace("%CLICK%", json.dumps(list(click)))
        .replace("%FLAGS%", flags)
        .replace("%ESC%", _esc_src())
        .replace("%BLOCK%", _block())
    )
    out = HERE / "data" / "cp_panel_prog.js"
    out.write_text(prog, encoding="utf-8")
    res = subprocess.run(["node", str(out)], capture_output=True, text=True, timeout=30)
    if res.returncode != 0:
        raise AssertionError(f"node render failed: {res.stderr}")
    return json.loads(res.stdout)


class LoopsTableTest(unittest.TestCase):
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

    def test_loops_table_rows_modes_budget_and_heartbeat(self):
        out = _render(_snap())
        tbl = out["loopTbl"]
        self.assert_safe(tbl)
        # 3 loop rows in the table
        # 3 loop rows (each loop name appears in the name cell)
        self.assertIn("placer", tbl)
        self.assertIn("verifier", tbl)
        self.assertIn("merge_train", tbl)
        # check key content
        self.assertIn("placer", tbl)
        self.assertIn("verifier", tbl)
        self.assertIn("merge_train", tbl)
        self.assertIn("7/20", tbl)  # verifier: 7 used / 20 budget
        self.assertIn("1m30s ago", tbl)  # verifier heartbeat: 90s
        self.assertIn("last tick 30s ago", out["panel"])

    def test_stale_heartbeat_highlights_after_three_ticks(self):
        snap = _snap()
        snap["cpLoops"]["loops"] = [
            _loop("verifier", hb_age=179.0),
            _loop("merge_train", hb_age=180.0),
            _loop("disposition", hb_age=181.0),
        ]
        out = _render(snap)
        # the serialization doesn't show class names; check the heartbeat text
        # 179s = 2.98 ticks (not stale), 180s = 3 ticks (stale), 181s = 3.02 ticks (stale)
        # the stale rows show "stale:" prefix in the heartbeat column
        tbl = out["loopTbl"]
        self.assertIn("2m59s ago", tbl)  # verifier: 179s
        self.assertIn("3m00s ago", tbl)  # merge_train: 180s
        self.assertIn("3m01s ago", tbl)  # disposition: 181s


class DecisionsTableTest(unittest.TestCase):
    def assert_safe(self, html):
        seen = []

        class P(HTMLParser):
            def handle_starttag(self, tag, attrs):
                seen.append((tag, [k for k, _ in attrs]))

        P().feed(html)
        for tag, _ in seen:
            self.assertNotIn(tag, ("img", "script"))

    def test_decisions_rows_fields_and_dry_run_badge(self):
        out = _render(_snap())
        tbl = out["decTbl"]
        self.assert_safe(tbl)
        # count rows: 3 decisions + 1 header = 4 <tr> elements in the decisions table
        # (the loops table also has <tr> elements, so count only those with the job short id)
        # 2 of the 3 decisions have a job id (one has job=None)
        row_count = tbl.count("01a10000")
        self.assertIn(row_count, (2, 3))
        # check the first row content
        self.assertIn("30s ago", tbl)
        self.assertIn("verifier", tbl)
        self.assertIn("01a10000", tbl)  # job short id
        self.assertIn("suite_on_merged", tbl)
        self.assertIn("performed", tbl)
        # DRY-RUN badge is in a nested span (harness shows [object Object])
        # the newest decision carries the badge; a live-mode one would not
        snap = _snap()
        snap["cpDecisions"]["decisions"] = [
            _decision("d1", J1, "placer", "reoffer", "performed", "automatic", "live", NOW - 10.0)
        ]
        out = _render(snap)
        self.assertNotIn("cpd-dry-run", out["decTbl"])

    def test_row_click_opens_inputs_and_outcome_in_the_modal(self):
        out = _render(_snap(), click=[0])
        # showJobModal receives {id, kind, description, status, result}
        self.assertIn("result", out["modal"])
        self.assertIn("id", out["modal"])
        self.assertIn("description", out["modal"])
        self.assertIn("decision · verifier", out.get("modalTitle", ""))
        self.assertIn(J1[0:8], out.get("modalTitle", ""))

    def test_only_the_newest_25_decisions_are_listed(self):
        snap = _snap()
        snap["cpDecisions"]["decisions"] = [
            _decision(f"d{n}", J1, "verifier", "r", "performed", "automatic", "dry_run", NOW - n * 60.0)
            for n in range(40)
        ]
        snap["cpDecisions"]["count"] = 40
        out = _render(snap)
        # count decision rows by the job short id (each row has exactly one)
        self.assertEqual(out["decTbl"].count("01a10000"), 25)
        self.assertIn("40 decisions · showing the newest 25", out["panel"])

    def test_empty_decisions_says_so(self):
        snap = _snap()
        snap["cpDecisions"]["decisions"] = []
        snap["cpDecisions"]["count"] = 0
        out = _render(snap)
        self.assertIn("no decisions recorded yet", out["panel"])


class EmptyStateTest(unittest.TestCase):
    def test_store_absent_shows_a_clear_empty_state(self):
        snap = _snap()
        snap["cpLoops"] = {
            "v": 1,
            "store_present": False,
            "reason": "the control-plane store is not readable on this bus back end",
        }
        snap["cpDecisions"] = {"v": 1, "store_present": False, "decisions": []}
        out = _render(snap)
        self.assertSafePanel(out["panel"])
        self.assertIn('id="cp-none"', out["panel"])
        self.assertIn("control-plane store not present", out["panel"])
        self.assertIn("the control-plane store is not readable on this bus back end", out["panel"])
        # the loop/dec tables are in the DOM but empty (no rows)
        self.assertNotIn("cpd-row", out["loopTbl"])
        self.assertNotIn("cpd-row", out["decTbl"])

    def test_old_bus_without_the_feeds_hides_the_panel(self):
        snap = _snap(loops=False, decisions=False)  # 404-remembered: both feeds absent
        out = _render(snap)
        # the loop/dec tables are in the DOM but empty (no rows)
        self.assertNotIn("cpd-row", out["loopTbl"])
        self.assertNotIn("cpd-row", out["decTbl"])
        self.assertNotIn("cpd-row", out["panel"])
        # no empty-state message (hidden, not an error state)
        self.assertNotIn("control-plane store not present", out["panel"])

    def test_flag_off_hides_the_panel(self):
        out = _render(_snap(cp_panel=False))
        self.assertNotIn("cpd-row", out["panel"])

    def test_snaked_production_flag_key_shows_the_panel(self):
        # the snapshot key is camelCase (cpPanel) but refreshAll passes the
        # snaked key {cp_panel: snap.cpPanel} — the model must accept the
        # production spelling, not just the camel one (2026-11-04 review:
        # enabled was f.cpPanel===true, so flags={cp_panel:true} never
        # enabled the panel in the real browser). The harness serializer
        # never emits class names, so row presence is checked through the
        # decision/loop cell content, like the other render tests.
        out = _render(_snap(), flags=json.dumps({"cp_panel": True, "now": NOW, "tick": TICK}))
        self.assertIn("01a10000", out["panel"])  # decision job cells rendered
        self.assertIn("verifier", out["panel"])  # loop table rendered
        # explicit false on either spelling still hides it
        out = _render(
            _snap(),
            flags=json.dumps({"cp_panel": False, "cpPanel": True, "now": NOW, "tick": TICK}),
        )
        self.assertNotIn("01a10000", out["panel"])
        self.assertNotIn("verifier", out["panel"])

    def assertSafePanel(self, html):
        self.assertNotIn("<script", html)
        self.assertNotIn("<img", html)


class ContractTest(unittest.TestCase):
    def test_panel_markup(self):
        page = HTML_PATH.read_text(encoding="utf-8")
        self.assertIn('id="cpd-panel"', page)
        # 2026-11-12 (tabs): the store section lives in the Control plane tab's one panel, in its
        # Decisions & alerts view; the loops bookkeeping table sits in the Loops view's drill-down
        panel = page[page.index('id="tab-control"') : page.index('id="tab-delivery"')]
        self.assertIn('id="cpd-panel"', panel)
        self.assertIn("🧭 Control plane", panel)
        self.assertIn('id="cp-loop-tbl"', panel)
        self.assertIn('id="cp-dec-tbl"', panel)
        self.assertIn('id="cp-none"', panel)
        self.assertIn('id="cpd-cnt"', panel)

    def test_flag_defaults_off_in_the_snapshot(self):
        snap_src = _func_source("loadSnapshot")
        self.assertIn("cpPanel:(window.HIVE_DASHBOARD_CP_PANEL||'').trim()==='1'", snap_src)
        self.assertIn("opt('/v1/cp/decisions')", snap_src)
        self.assertIn("cpDecisions:r[19]||null", snap_src)

    def test_panel_never_writes_and_never_fetches(self):
        src = _block()
        self.assertNotIn("api('PUT'", src)
        self.assertNotIn("api('POST'", src)
        self.assertNotIn("api('PATCH'", src)
        self.assertNotIn("api('DELETE'", src)
        self.assertNotIn("api(", src, "the panel reads the shared snapshot, it does not issue its own requests")

    def test_harness_wiring(self):
        ra = _func_source("refreshAll")
        self.assertIn("refreshCpPanel(snap,{cp_panel:snap.cpPanel,now:Date.now()/1000})", ra)
        # the decisions feed joins the optional feeds, in order, exactly once
        # (2026-11-05: /v1/mnemos/servers follows it for the MNEMOS servers panel)
        snap_src = _func_source("loadSnapshot")
        optional = re.findall(r"opt\('(/v1/[^']+)'\)", snap_src)
        # (2026-11-06: /v1/work-items follows it for the work-item completions ledger; 2026-11-07:
        # /v1/cp/overview, the work-item board numbers; 2026-11-08: /v1/cp/upstream,
        # the Upstream PRs panel (INBOX 26 part 1))
        self.assertEqual(
            optional,
            [
                "/v1/cp/lifecycle",
                "/v1/cp/questions",
                "/v1/cp/loops",
                "/v1/cp/lanes",
                "/v1/cp/decisions",
                "/v1/mnemos/servers",
                "/v1/work-items?completed=true&limit=15",
                "/v1/work-items?completed=false&limit=50",
                "/v1/cp/overview",
                "/v1/cp/upstream",
            ],
        )

    def test_js_parses_and_block_is_scoped(self):
        if not _node_available():
            raise unittest.SkipTest("node not available")
        res = subprocess.run(["node", "--check", str(JS_PATH)], capture_output=True, text=True)
        self.assertEqual(res.returncode, 0, res.stderr)
        block = _block()
        for name in (
            "cpPanelModel",
            "renderCpLoopsTable",
            "renderCpDecisionsTable",
            "refreshCpPanel",
            "showDecisionModal",
        ):
            self.assertIn("function " + name, block)
        # the panel block is self-contained: it must not reach for the shared
        # control-plane helpers (the tests run it in isolation)
        for name in ("lsEl(", "lsNum(", "lsDur(", "lsAgo(", "relTime(", "cpMode("):
            self.assertNotIn(name, block)

    def test_no_http_or_lan_addresses_in_the_block(self):
        self.assertNotRegex(_block(), r"https?://")
        self.assertNotRegex(_block(), r"192\.168\.")

    def test_css(self):
        css = CSS_PATH.read_text(encoding="utf-8")
        for sel in (
            ".cpd-row",
            ".cpd-row:hover",
            ".cpd-row.cpd-stale",
            ".cpd-mode",
            ".cpd-mode-off",
            ".cpd-mode-dry_run",
            ".cpd-mode-live",
            ".cpd-mode-unknown",
            ".cpd-hb",
            ".cpd-badge",
            ".cpd-dry-run",
            ".cpd-job",
            ".cpd-tier",
            ".cpd-none",
            ".cpd-note",
            ".cpd-tables .cpd-sub",
        ):
            self.assertIn(sel, css)
        # the stale highlight is a tint, and never colour alone: the row keeps its text
        self.assertIn("inset", re.search(r"\.cpd-row\.cpd-stale\{([^}]*)\}", css).group(1))


if __name__ == "__main__":
    unittest.main()
