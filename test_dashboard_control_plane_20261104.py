"""Dashboard redesign of the Doctor and Merge Pass parts (design-dashboard-doctor-mergepass, 2026-11-04).

Three contracts pinned here:

1. The Triage Queue's STUCK BY CLASS board: one line per class with count,
   owner (loop · named human), next automatic action, when, oldest row; each
   line is a keyboard-focusable filter button. Rows stay listed ONCE, as the
   cards below. A row that waits for a person shows the exact question on its
   card (GET /v1/cp/questions by job, else the doctor's own ``decision:`` text).
2. One place per fact: the control-plane block never lists triage rows, the
   doctor card no longer repeats the needs-human count or the merge-pass
   heartbeat, and ``/v1/hive/status`` is fetched once, in ``loadSnapshot()``.
3. The optional ``/v1/cp/*`` feeds degrade: a 404 is remembered for ten minutes
   (``optGet``) and counted as absent, not as a failed request.

The JS runs in Node against the extracted blocks, the same way as
test_dashboard_triage_colors_20261103 / test_dashboard_doctor_status_20261102.
"""

from __future__ import annotations

import json
import re
import subprocess
import unittest
from html.parser import HTMLParser
from pathlib import Path

HERE = Path(__file__).resolve().parent
JS_PATH = HERE / "static" / "dashboard.js"
HTML_PATH = HERE / "dashboard.html"
CSS_PATH = HERE / "static" / "dashboard.css"
JS = JS_PATH.read_text(encoding="utf-8")

TQ_START = "// ── triage queue: why each row is here"
TQ_END = "// ── end triage queue"
NOW = 1_793_720_000.0
HOSTILE = "<img src=x onerror=alert(1)><script>alert(2)</script>\"'&"

CATS = [
    {"key": "new", "label": "NEW", "icon": "+", "desc": "first review pending"},
    {"key": "re_review", "label": "RE-REVIEW", "icon": "↻", "desc": "second or later review"},
    {"key": "code_change", "label": "CODE CHANGE", "icon": "✎", "desc": "reviewer asked for changes"},
    {"key": "merge_ready", "label": "MERGE READY", "icon": "✓", "desc": "verified: the merge pass merges it next"},
    {"key": "verifying", "label": "VERIFYING", "icon": "…", "desc": "approved"},
    {"key": "stale_base", "label": "STALE BASE", "icon": "⇅", "desc": "rebase"},
    {"key": "failed", "label": "FAILED", "icon": "!", "desc": "job failed: doctor remediation requeues or escalates"},
    {"key": "owner_wait", "label": "OWNER WAIT", "icon": "‖", "desc": "no automation moves it"},
    {"key": "report", "label": "REPORT", "icon": "≡", "desc": "settles with its parent"},
    {"key": "other", "label": "DOCTOR", "icon": "·", "desc": "the doctor is settling the row"},
]


def _node_available():
    return subprocess.run(["node", "--version"], capture_output=True).returncode == 0


def _tq_block() -> str:
    return JS[JS.index(TQ_START) : JS.index(TQ_END)]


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


_TQ_HARNESS = r"""
'use strict';
global.localStorage={_d:{},getItem(k){return this._d[k]??null;},setItem(k,v){this._d[k]=String(v);}};
const els={};
class El{constructor(id){this.id=id;this.innerHTML='';this.textContent='';this.clicks=[];}
  querySelectorAll(sel){
    if(sel==='.tq-class'){ return [...this.innerHTML.matchAll(/class="tq-class [^"]*" role="button" tabindex="0" data-cat="([^"]*)"/g)]
      .map(m=>({_cat:m[1],getAttribute(k){return k==='data-cat'?this._cat:null;},onclick:null,onkeydown:null})); }
    const ids=[...this.innerHTML.matchAll(/class="failed-card tq-card[^"]*" data-job="([^"]*)"/g)].map(m=>m[1]);
    return ids.map(id=>({dataset:{job:id},onclick:null,setAttribute(){}})); } }
for(const id of ['failed-list','tq-filters','tq-legend','failed-cnt','tq-classes']) els[id]=new El(id);
global.document={getElementById:id=>els[id]||null};
global.badgeCls=s=>'badge badge-'+(s||'queued');
function untilTime(ts){if(!ts)return '';const d=(ts-Date.now()/1000);if(d<=0)return 'expired';if(d<60)return 'in '+Math.round(d)+'s';if(d<3600)return 'in '+Math.round(d/60)+'m';return 'in '+Math.round(d/3600)+'h';}
let _failedJobs={};
const _panelSig={};
function unchanged(key,data){const s=JSON.stringify(data);if(_panelSig[key]===s)return true;_panelSig[key]=s;return false;}
global.showJobModal=()=>{};
Date.now=()=>%NOW%*1000;
const SNAP=%SNAP%;
%ESC%
%BLOCK%
(async()=>{
  await refreshFailed(SNAP);
  const out={};
  const grab=()=>({list:els['failed-list'].innerHTML, bar:els['tq-filters'].innerHTML, board:els['tq-classes'].innerHTML, cnt:els['failed-cnt'].textContent});
  out.first=grab();
  // click the class lines the way a keyboard user would (the board's own handlers)
  const lines=els['tq-classes'].querySelectorAll('.tq-class');
  out.cats=lines.map(l=>l._cat);
  for(const key of %CLICK%){ tqSetFilter(key); out[key]=grab(); }
  process.stdout.write(JSON.stringify(out));
})().catch(e=>{ process.stderr.write(String(e&&e.stack||e)); process.exit(1); });
"""


def _render_tq(snap, click=()):
    if not _node_available():
        raise unittest.SkipTest("node not available for JS render test")
    prog = (
        _TQ_HARNESS.replace("%SNAP%", json.dumps(snap))
        .replace("%NOW%", repr(NOW))
        .replace("%CLICK%", json.dumps(list(click)))
        .replace("%ESC%", _esc_src())
        .replace("%BLOCK%", _tq_block())
    )
    res = subprocess.run(["node", "-e", prog], capture_output=True, text=True, timeout=30)
    if res.returncode != 0:
        raise AssertionError(f"node render failed: {res.stderr}")
    return json.loads(res.stdout)


def _row(jid, category, reason, owner, *, why="", needs_human=None, age=600.0, since=None, **extra):
    cat = next(c for c in CATS if c["key"] == category)
    row = {
        "id": jid,
        "status": "needs-review",
        "kind": "build:zeroclaw",
        "repo": "graeae-hive",
        "head_branch": f"hv/x-{jid}",  # one work item per row (the board counts repo + head branch)
        "description": "d",
        "result": {},
        "triage": {
            "v": 1,
            "category": category,
            "label": cat["label"],
            "state": reason or "waiting",
            "sub": reason.replace("_", " "),
            "reason": reason,
            "why": why,
            "owner": owner,
            "needs_human": (owner in ("operator", "orchestrator")) if needs_human is None else needs_human,
            "attempt": None,
            "max_attempts": None,
            "model": None,
            "model_role": None,
            "tried": [],
            "since": NOW - 300 if since is None else since,
            "in_state_sec": 300.0,
            "started_at": NOW - age,
            "age_sec": age,
        },
    }
    row.update(extra)
    return row


def _rows():
    return [
        _row("01a10000-0000-7000-8000-000000000001", "code_change", "fix_in_flight", "doctor", age=7800.0,
             why="fix 01a1 (claimed, deepseek-flash) is working"),
        _row("01a10000-0000-7000-8000-000000000002", "code_change", "request_changes", "doctor", age=600.0),
        _row("01a10000-0000-7000-8000-000000000003", "merge_ready", "merge_ready", "merge_pass", age=1080.0),
        _row("01a10000-0000-7000-8000-000000000004", "owner_wait", "merge_pass_blocked_tests", "operator", age=21720.0,
             why=f"merge pass blocked 9f3c2a1b (tests); decision: rerun the base suite on HYDRA, or revert 9f3c2a? {HOSTILE}"),
        _row("01a10000-0000-7000-8000-000000000005", "failed", "", "doctor", age=540.0, status="failed"),
    ]


def _snap(rows, lifecycle=None, questions=None):
    return {
        "triage": {"v": 1, "rows": rows, "categories": CATS, "counts": {}, "totals": {}},
        "deadLetter": [],
        "failed": [],
        "needsReview": [],
        "cpLifecycle": lifecycle,
        "cpQuestions": questions,
    }


class ClassBoardTest(unittest.TestCase):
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

    def test_board_derived_from_the_triage_rows(self):
        out = _render_tq(_snap(_rows()))
        board = out["first"]["board"]
        self.assert_safe(board)
        self.assertIn("STUCK BY CLASS", board)
        # one line per non-empty class, in category order, then the needs-a-person line
        self.assertEqual(out["cats"], ["code_change", "merge_ready", "failed", "owner_wait", "needs_human"])
        lines = board.split('<div class="tq-class ')[1:]
        code = lines[0]
        self.assertIn(">CODE CHANGE</span>", code)
        self.assertIn('<b class="tq-n">2</b>', code)
        self.assertIn('<span class="tq-owner">doctor</span>', code)  # most common triage.owner
        self.assertIn("reviewer asked for changes", code)  # next automatic action = the legend text
        self.assertIn("oldest 2h 10m", code)
        self.assertIn('title="oldest row: fix 01a1 (claimed, deepseek-flash) is working"', code)
        self.assertIn("next time unknown without /v1/cp/lifecycle", code)  # when: not derivable
        self.assertIn('role="button" tabindex="0"', code)  # keyboard-focusable
        wait = lines[3]
        self.assertIn('<span class="tq-owner">operator</span>', wait)
        self.assertIn("&lt;img src=x", wait)  # the hostile why reaches the title escaped only
        human = lines[4]
        self.assertIn("NEEDS YOU", human)
        # no escalation in the questions feed: nothing needs a person (the decision logic decides the rest)
        self.assertIn('<b class="tq-n">0</b>', human)
        self.assertIn("nothing needs you", human)
        self.assertNotIn("DECISION LOGIC", board)
        self.assertIn("owners from the loop map", board)  # no class table served: the source says so

    def test_board_uses_the_lifecycle_feed(self):
        lifecycle = {"v": 1, "rows": [
            {"class": "code_change", "owner_loop": "reviewer", "human": "jperlow", "next_action": "doctor dispatches a fix",
             "next_at": NOW + 720, "escalate_at": NOW + 3600, "count": 3, "oldest_sec": 7800},
            {"class": "owner_wait", "owner_loop": "disposition", "human": HOSTILE, "next_action": "nothing: a person decides",
             "escalate_at": NOW - 10},
            {"class": "verifying", "owner_loop": "verifier", "count": 0},
        ]}
        out = _render_tq(_snap(_rows(), lifecycle=lifecycle))
        board = out["first"]["board"]
        self.assert_safe(board)
        lines = board.split('<div class="tq-class ')[1:]
        code = lines[0]
        self.assertIn('<span class="tq-owner">reviewer · <span class="tq-human-name">jperlow</span></span>', code)
        self.assertIn("doctor dispatches a fix", code)
        self.assertIn('>in 12m</span>', code)
        self.assertIn("escalates in 1h", code)
        self.assertIn('<b class="tq-n">2</b>', code)  # the rows on the board win over the feed's count
        wait = lines[3]
        self.assertIn('class="tq-when tq-escalated"', wait)
        self.assertIn(">escalated<", wait)
        self.assertIn("&lt;script&gt;", wait)
        self.assertNotIn("VERIFYING", board)  # an empty class stays hidden
        self.assertIn("from /v1/cp/lifecycle", board)

    def test_class_line_filters_the_queue(self):
        out = _render_tq(_snap(_rows()), click=["merge_ready", "needs_human", "all"])
        self.assertEqual(len(re.findall(r'data-job="', out["merge_ready"]["list"])), 1)
        self.assertIn('tqc-merge_ready on" role="button"', out["merge_ready"]["board"])
        self.assertIn('aria-pressed="true"', out["merge_ready"]["board"])
        self.assertEqual(len(re.findall(r'data-job="', out["needs_human"]["list"])), 0)
        self.assertIn('tqc-needs_human on"', out["needs_human"]["board"])
        self.assertEqual(len(re.findall(r'data-job="', out["all"]["list"])), 5)
        # the handlers are attached by the renderer, not inline
        self.assertNotIn("onclick", out["first"]["board"])
        src = _func_source("renderTriage")
        self.assertIn("el.onclick=()=>tqSetFilter(key)", src)
        self.assertIn("e.key==='Enter'||e.key===' '", src)

    def test_question_on_the_card(self):
        out = _render_tq(_snap(_rows()))
        cards = out["first"]["list"].split('<div class="failed-card tq-card')[1:]
        wait = next(c for c in cards if "tqc-owner_wait" in c)
        self.assertIn('<div class="tq-question"', wait)
        self.assertIn("<b>operator</b>: rerun the base suite on HYDRA, or revert 9f3c2a? &lt;img src=x", wait)
        self.assertIn('class="tq-meta tq-owner-line" title="who moves this row next">owner: operator</span>', wait)
        self.assertRegex(wait, r'title="[^"]*next owner: operator')  # the tooltip stays
        for c in cards:
            if "tqc-owner_wait" not in c:
                self.assertNotIn("tq-question", c)  # only a row that waits for a person carries a question
        # the questions feed wins over the derived text and names the human + options
        questions = {"v": 1, "questions": [
            {"id": "q1", "job": "01a10000-0000-7000-8000-000000000004", "to": "jperlow", "owner": "operator",
             "question": HOSTILE, "options": ["rerun", "revert"]},
            {"id": "q2", "job": "01a10000-0000-7000-8000-000000000003", "to": "jperlow", "question": "ship it?"},
        ]}
        out = _render_tq(_snap(_rows(), questions=questions))
        cards = out["first"]["list"].split('<div class="failed-card tq-card')[1:]
        wait = next(c for c in cards if "tqc-owner_wait" in c)
        self.assertIn("<b>jperlow</b>: &lt;img src=x", wait)
        self.assertIn("options: rerun / revert", wait)
        ready = next(c for c in cards if "tqc-merge_ready" in c)
        self.assertIn("<b>jperlow</b>: ship it?", ready)  # a question from the feed shows on any row

    def test_needs_you_counts_only_escalations_that_name_a_person(self):
        jid = "01a10000-0000-7000-8000-000000000002"
        questions = {"v": 1, "questions": [
            {"id": "q1", "job_id": jid, "owner": "disposition", "question": "01a10000: rebase conflicts; decide?",
             "escalated": True, "human": "jperlow", "to": "jperlow", "deadline_at": NOW + 7200, "default_action": "abandon"},
            # a question the decision logic has not reached yet, and one with no named person, never count
            {"id": "q2", "job_id": "01a10000-0000-7000-8000-000000000004", "owner": "verifier", "question": "x?"},
            {"id": "q3", "job_id": "01a10000-0000-7000-8000-000000000003", "escalated": True, "question": "y?"},
        ]}
        out = _render_tq(_snap(_rows(), questions=questions), click=["needs_human"])
        human = out["first"]["board"].split('<div class="tq-class ')[1:][-1]
        self.assertIn("NEEDS YOU", human)
        self.assertIn('<b class="tq-n">1</b>', human)
        cards = out["needs_human"]["list"].split('<div class="failed-card tq-card')[1:]
        self.assertEqual(len(cards), 1)
        self.assertIn(jid, cards[0])
        self.assertIn("✋ needs you", cards[0])
        self.assertIn("default: abandon in 2h", cards[0])
        self.assertNotIn("waiting on decision logic", JS.lower())  # never a resting state on the board
        self.assertNotIn("decision logic decides", JS.lower())

    def test_empty_queue_hides_the_board(self):
        out = _render_tq(_snap([]))
        self.assertEqual(out["first"]["board"], "")
        self.assertIn("Nothing needs triage", out["first"]["list"])


class OnePlacePerFactTest(unittest.TestCase):
    def test_doctor_card_no_longer_repeats_other_panels_facts(self):
        src = _func_source("renderDoctorCard")
        self.assertNotIn("needs-human", src)
        self.assertNotIn("merge_pass_heartbeat_age_sec", src)
        self.assertNotIn("lsJobRef(r)", src, "in-flight reviews are Triage rows, not a second list")
        self.assertNotIn("renderMergePassCard", JS)
        self.assertNotIn("recent merges and declines", JS)  # the old merge card lists are gone

    def test_control_plane_block_never_lists_triage_cards(self):
        block = JS[JS.index("// ── control plane") : JS.index("// ── end control plane")]
        self.assertNotIn("tqCardHTML", block)
        self.assertNotIn("failed-card", block)
        self.assertNotIn("_failedJobs", block)

    def test_status_fetched_once_in_the_snapshot(self):
        self.assertEqual(JS.count("'/v1/hive/status'"), 1)
        self.assertIn("get('/v1/hive/status')", _func_source("loadSnapshot"))
        for fn in ("refreshControlLoops", "refreshMergePass", "cpLoopsModel", "lanesModel"):
            self.assertNotIn("api(", _func_source(fn), f"{fn} issues its own request")

    def test_markup_and_theme(self):
        page = HTML_PATH.read_text(encoding="utf-8")
        panel = page[page.index('id="failed-panel"') :]
        panel = panel[: panel.index('id="cp-panel"')]
        self.assertLess(panel.index('id="tq-classes"'), panel.index('id="tq-filters"'))
        css = CSS_PATH.read_text(encoding="utf-8")
        for sel in (".tq-classes", ".tq-class", ".tq-class.on", ".tq-class:focus-visible", ".tq-question", ".tq-escalated",
                    ".cp-tbl", ".cp-select", ".lane-grid", ".lane-card", ".lane-bar", ".lane-spark"):
            self.assertIn(sel, css)
        # class lines take their colour from the triage tokens, and the new surfaces from the theme tokens
        self.assertIn("border-left:4px solid var(--tq-c)", re.search(r"\.tq-class\{([^}]*)\}", css).group(1))
        self.assertIn("var(--tq-card-bg)", re.search(r"\.tq-class\{([^}]*)\}", css).group(1))
        self.assertIn("var(--panel-2)", re.search(r"\.dc-chip\{([^}]*)\}", css).group(1))
        # phone widths restack the class line and the lanes
        narrow = css[css.index("@media (max-width:700px){\n  .lane-grid"):]
        self.assertIn("grid-template-areas", narrow)
        self.assertNotRegex(_tq_block(), r"https?://")


_OPT_HARNESS = r"""
'use strict';
const calls=[];
let status=404;
global.api=(m,p)=>{ calls.push(p); const e=new Error('nf'); e.status=status; return Promise.reject(e); };
let clock=1000000; Date.now=()=>clock;
%ABSENT%
%OPTGET%
(async()=>{
  const a=await optGet('/v1/cp/lanes');           // 404 → absent
  const b=await optGet('/v1/cp/lanes');           // remembered: no request
  clock+=11*60*1000;
  const c=await optGet('/v1/cp/lanes');           // memo expired: asked again
  status=500;
  const d=await optGet('/v1/cp/loops');           // a real failure is null, not absent
  process.stdout.write(JSON.stringify({a,b,c,d,calls}));
})();
"""


class OptionalFeedTest(unittest.TestCase):
    def test_404_is_remembered_and_is_not_a_failure(self):
        if not _node_available():
            raise unittest.SkipTest("node not available")
        absent = re.search(r"^const _absent=.*$", JS, re.M).group(0)
        prog = _OPT_HARNESS.replace("%ABSENT%", absent).replace("%OPTGET%", _func_source("optGet"))
        res = subprocess.run(["node", "-e", prog], capture_output=True, text=True, timeout=30)
        self.assertEqual(res.returncode, 0, res.stderr)
        out = json.loads(res.stdout)
        self.assertEqual((out["a"], out["b"], out["c"], out["d"]), (False, False, False, None))
        self.assertEqual(out["calls"], ["/v1/cp/lanes", "/v1/cp/lanes", "/v1/cp/loops"])
        # api() carries the HTTP status so optGet can tell 404 from any other error
        self.assertIn("e.status=r.status", _func_source("api"))
        snap = _func_source("loadSnapshot")
        self.assertIn("failures:r.filter(x=>x===null).length", snap)  # absent (false) is not a failure
        self.assertIn("cpLanes:r[18]||null", snap)


if __name__ == "__main__":
    unittest.main()
