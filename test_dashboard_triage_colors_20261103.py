"""Triage Queue colour coding (operator 2026-11-03).

"we need to better color code the triage based on status, whether it is new or
a re-do on a review or a code change needed". Three layers, each pinned here:

1. ``hive/core/triage_view.classify``: one display category per row, derived
   from the doctor's own ``result.doctor_next`` / ``review_state`` and the row
   status (the browser never re-derives the doctor's rules).
2. ``GET /v1/hive/triage``: the needs-review / failed / dead-letter rows with
   that ``triage`` record, oldest first, plus counts and the category legend;
   anonymous read like ``/v1/hive/status``.
3. ``static/dashboard.js`` triage block: renders a card per row (left bar,
   chip + icon + text, attempt, model, age, reason tooltip), filter chips with
   counts, oldest-first order, and escapes every dynamic string. Run in Node
   against the extracted block (same approach as
   ``test_dashboard_doctor_status_20261102``).
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import tempfile
import time
import unittest
from html.parser import HTMLParser
from pathlib import Path
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import httpx  # noqa: E402

import agent_bus  # noqa: E402
from hive.bus.deps import hive_repo  # noqa: E402
from hive.bus.routers import live_status as router  # noqa: E402
from hive.core import triage_view as tv  # noqa: E402

HERE = Path(__file__).resolve().parent
JS_PATH = HERE / "static" / "dashboard.js"
HTML_PATH = HERE / "dashboard.html"
CSS_PATH = HERE / "static" / "dashboard.css"
START = "// ── triage queue: why each row is here"
END = "// ── end triage queue"

NOW = 1_793_720_000.0
HOSTILE = "<img src=x onerror=alert(1)><script>alert(2)</script>\"'&"
TOKENISH = "ghp_abcdefABCDEF0123456789"
HOSTILE_MODEL = "<script>x</script>\"'&"


def _row(reason=None, owner="doctor", action="", status="needs-review", kind="build:zeroclaw", rs=None, **extra):
    res: dict = {}
    if reason is not None:
        res["doctor_next"] = {"reason": reason, "owner": owner, "action": action, "since": NOW - 600}
    if rs is not None:
        res["review_state"] = rs
    row = {
        "id": (jid := extra.pop("id", "01a1a1c0-db97-7370-a871-d2d8286424bf")),
        "status": status,
        "kind": kind,
        "project": "graeae-hive",
        "repo": "graeae-hive",
        "head_branch": f"hv/x-20261103-{jid}",  # one work item per row (the board counts repo + head branch)
        "result": res,
    }
    row.update(extra)
    return row


def _cls(row):
    return tv.classify(row, now=NOW)


class ClassifyTests(unittest.TestCase):
    def test_new_first_review_pending(self):
        t = _cls(_row("awaiting_strong_review", rs={"attempt": 1, "max_attempts": 3, "strong_review": {"model": "m1"}}))
        self.assertEqual((t["category"], t["label"]), ("new", "WAITING FOR REVIEW"))
        self.assertEqual((t["attempt"], t["max_attempts"], t["model"], t["model_role"]), (1, 3, "m1", "reviewer"))
        self.assertFalse(t["needs_human"])

    def test_unswept_row_is_new(self):
        t = _cls(_row(None))
        self.assertEqual((t["category"], t["state"]), ("new", "unswept"))

    def test_re_review_signals(self):
        for rs in (
            {"attempt": 2, "max_attempts": 3},
            {"attempt": 0, "last_failure": "review_head_mismatch"},
            {"attempt": 1, "adopted_head": "abc"},
            {"attempt": 1, "request_changes": {"x": 1}},
            {"attempt": 1, "strong_review": {"model": "m2", "tried": [{"ran_as": "m1", "failure": ""}]}},
        ):
            with self.subTest(rs=rs):
                self.assertEqual(_cls(_row("review_in_flight", rs=rs))["category"], "re_review")

    def test_reviewer_failure_kinds_are_re_review(self):
        for reason, sub in (
            ("strong_review_failed", "reviewer failed"),
            ("strong_review_truncated", "reviewer truncated"),
            ("strong_review_cooldown", "reviewers cooling down"),
            ("strong_review_waiting", "reviewer route busy"),
            ("all_reviewers_unavailable", "reviewers unavailable"),
            ("no_strong_reviewer", "no reviewer route"),
        ):
            with self.subTest(reason=reason):
                t = _cls(_row(reason, rs={"attempt": 1, "max_attempts": 3}))
                self.assertEqual((t["category"], t["sub"]), ("re_review", sub))

    def test_re_review_names_the_model_that_failed(self):
        sr = {"model": "grok-4.7", "tried": [{"model_id": "grok-4.7", "failure": "review_missing"}]}
        t = _cls(_row("strong_review_failed", rs={"attempt": 3, "max_attempts": 3, "strong_review": sr}))
        self.assertEqual(t["tried"], [{"model": "grok-4.7", "failure": "review_missing"}])
        self.assertEqual((t["attempt"], t["max_attempts"]), (3, 3))

    def test_reviewers_exhausted_needs_a_person(self):
        t = _cls(_row("strong_review_exhausted", owner="operator"))
        self.assertEqual(t["category"], "re_review")
        self.assertTrue(t["needs_human"])

    def test_code_change_fix_in_flight_names_the_fixer(self):
        t = _cls(_row("fix_in_flight", action="fix 01a1a238-2a99 (claimed, deepseek-flash) is working on hv/x"))
        self.assertEqual(
            (t["category"], t["state"], t["model"], t["model_role"]),
            ("code_change", "fix_in_flight", "deepseek-flash", "fixer"),
        )
        t = _cls(_row("fix_in_flight", action="doctor fix 01a1 (qwen38) is open on abc"))
        self.assertEqual(t["model"], "qwen38")
        t = _cls(_row("fix_in_flight", action="fix 01a1 (queued, unclaimed) is working on hv/x"))
        self.assertIsNone(t["model"])

    def test_code_change_waiting_for_fixer(self):
        for reason in ("request_changes", "gates_failed", "grind_grace", "no_fixer_available"):
            with self.subTest(reason=reason):
                t = _cls(_row(reason))
                self.assertEqual((t["category"], t["state"]), ("code_change", "fix_waiting"))
                self.assertFalse(t["needs_human"])

    def test_code_change_exhausted_needs_a_person(self):
        t = _cls(
            _row(
                "author_gap_exhausted",
                owner="orchestrator",
                action="3 doctor fix(es) (qwen38, deepseek-flash, MiniMax-M3) did not clear muse's request; decision: x",
            )
        )
        self.assertEqual((t["category"], t["state"]), ("code_change", "fix_exhausted"))
        self.assertTrue(t["needs_human"])
        self.assertEqual((t["model"], t["model_role"]), ("qwen38, deepseek-flash, MiniMax-M3", "fixers"))
        # decision_needed keeps the reason but hands it to the orchestrator
        t = _cls(_row("request_changes", owner="orchestrator", action="request_changes for 3.0h; decision: x"))
        self.assertEqual((t["state"], t["needs_human"]), ("fix_exhausted", True))
        for reason in ("split_required", "too_large"):
            self.assertEqual(_cls(_row(reason, owner="author"))["state"], "fix_exhausted")

    def test_merge_ready_verifying_stale_base(self):
        self.assertEqual(_cls(_row("merge_ready", owner="merge_pass"))["category"], "merge_ready")
        self.assertEqual(_cls(_row("strong_approved"))["category"], "verifying")
        self.assertEqual(_cls(_row("green_recorded", owner="merge_pass"))["category"], "verifying")
        t = _cls(_row("stale_base", action="merge conflict with main; the doctor opens continuation 1/2"))
        self.assertEqual((t["category"], t["sub"], t["needs_human"]), ("stale_base", "rebase continuation", False))
        t = _cls(_row("stale_base", owner="orchestrator"))
        self.assertEqual((t["category"], t["needs_human"]), ("stale_base", True))
        t = _cls(_row("merge_pass_blocked_conflict", owner="operator"))
        self.assertEqual((t["category"], t["needs_human"]), ("stale_base", True))
        t = _cls(_row("merge_pass_blocked_tests", owner="operator"))
        self.assertEqual((t["category"], t["needs_human"]), ("owner_wait", True))

    def test_failed_rows(self):
        t = _cls(_row(None, status="failed", retry_count=0, max_retries=2, claimed_model="qwen38"))
        self.assertEqual(
            (t["category"], t["sub"], t["attempt"], t["max_attempts"]), ("failed", "doctor remediation requeues", 0, 2)
        )
        self.assertEqual((t["model"], t["model_role"]), ("qwen38", "author"))
        t = _cls(_row(None, status="failed", retry_count=2, max_retries=2))
        self.assertIn("retries spent", t["sub"])
        t = _cls(_row(None, status="dead-letter"))
        self.assertEqual((t["category"], t["needs_human"]), ("failed", True))
        t = _cls(_row("empty_delivery", action="author delivered nothing: the doctor requeues it (1/3)"))
        self.assertEqual((t["category"], t["needs_human"]), ("failed", False))
        t = _cls(_row("empty_delivery_exhausted", owner="operator"))
        self.assertEqual((t["category"], t["needs_human"]), ("owner_wait", True))

    def test_owner_wait(self):
        t = _cls(_row(None, project="riskyeats", repo="riskyeats"))
        self.assertEqual((t["category"], t["state"], t["needs_human"]), ("owner_wait", "lane_b", True))
        t = _cls(_row(None, head_branch="feat/lane-b-thing"))
        self.assertEqual(t["category"], "owner_wait")
        t = _cls(_row("upstream_pr_queue", owner="orchestrator"))
        self.assertEqual((t["category"], t["needs_human"]), ("owner_wait", False))  # informational
        t = _cls(_row("something_new", owner="operator", action="decision: pick"))
        self.assertEqual((t["category"], t["needs_human"]), ("owner_wait", True))

    def test_reports_and_unknown(self):
        for kind in ("review:build:zeroclaw", "verify:build:zeroclaw", "triage:build"):
            self.assertEqual(_cls(_row("report_row", kind=kind))["category"], "report")
        t = _cls(_row("superseded"))
        self.assertEqual((t["category"], t["label"]), ("other", "SETTLING"))
        self.assertEqual(_cls(_row("brand_new_merge_word", owner="merge_pass"))["category"], "merge_ready")

    def test_ages_and_strings_are_bounded_and_redacted(self):
        row = _row("fix_in_flight", action=f"fix x ({HOSTILE}) token {TOKENISH} " + "y" * 900)
        t = _cls(row)
        self.assertLessEqual(len(t["why"]), 400)
        self.assertNotIn(TOKENISH, json.dumps(t))
        self.assertEqual(t["in_state_sec"], 600.0)
        started = int("01a1a1c0db97", 16) / 1000.0
        self.assertEqual(t["started_at"], started)
        self.assertAlmostEqual(t["age_sec"], round(NOW - started, 1))

    def test_every_category_has_legend_text_and_counts_cover_all(self):
        keys = [c["key"] for c in tv.CATEGORIES]
        self.assertEqual(len(keys), len(set(keys)))
        for c in tv.CATEGORIES:
            self.assertTrue(c["label"] and c["icon"] and c["desc"])
        rows = tv.triage_rows([_row("merge_ready", owner="merge_pass"), _row(None, status="failed")], now=NOW)
        self.assertEqual(set(tv.counts(rows)), set(keys))
        self.assertEqual(tv.counts(rows)["merge_ready"], 1)

    def test_triage_rows_oldest_first(self):
        old = _row("merge_ready", id="01a10000-0000-7000-8000-000000000001")
        new = _row("merge_ready", id="01a1ffff-0000-7000-8000-000000000002")
        odd = _row("merge_ready", id="not-a-uuid")
        out = tv.triage_rows([new, odd, old], now=NOW)
        self.assertEqual([r["id"] for r in out], [old["id"], new["id"], "not-a-uuid"])


class TriageRouteTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        from hive.bus import deps

        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        env = mock.patch.dict(os.environ, {"AGENT_BUS_DB": os.path.join(self._td.name, "tq.db")})
        env.start()
        self.addCleanup(env.stop)
        repository = mock.patch.object(deps, "_HIVE_REPO", None)
        repository.start()
        self.addCleanup(repository.stop)
        cache = mock.patch.dict(router._triage_cache, {}, clear=True)
        cache.start()
        self.addCleanup(cache.stop)
        await hive_repo().init()
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t")

    async def asyncTearDown(self):
        await self.client.aclose()

    async def _insert(self, jid, status, result, kind="code-edit", started=None, branch="hv/x"):
        r = await self.client.post(
            "/v1/agents/register", json={"kind": "claude", "runtime": "claude", "host": "studio", "auth_method": "api"}
        )
        submitter = r.json()["urn"]
        async with hive_repo().connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, description, status, repo, head_branch, started_at, result) "
                "VALUES (?, ?, ?, 'd', ?, 'graeae-hive', ?, ?, ?)",
                (jid, submitter, kind, status, branch, started or time.time(), json.dumps(result)),
            )
            await tx.commit()

    async def test_lists_triage_statuses_with_categories_oldest_first(self):
        await self._insert(
            "01a1a000-0000-7000-8000-000000000003",
            "needs-review",
            {
                "doctor_next": {
                    "reason": "fix_in_flight",
                    "owner": "doctor",
                    "action": f"fix a (claimed, {HOSTILE_MODEL})",
                }
            },
        )
        await self._insert("01a19000-0000-7000-8000-000000000001", "failed", {"failure_reason": "boom"})
        await self._insert("01a19500-0000-7000-8000-000000000002", "dead-letter", {})
        await self._insert("01a19600-0000-7000-8000-000000000004", "queued", {})  # not triage
        await self._insert(
            "01a19700-0000-7000-8000-000000000005",
            "needs-review",
            {"doctor_next": {"reason": "merge_ready", "owner": "merge_pass", "action": f"t {TOKENISH}"}},
        )
        r = await self.client.get("/v1/hive/triage")  # anonymous read
        self.assertEqual(r.status_code, 200, r.text)
        body = r.json()
        self.assertEqual(body["v"], 1)
        self.assertEqual([row["id"][:8] for row in body["rows"]], ["01a19000", "01a19500", "01a19700", "01a1a000"])
        self.assertEqual(
            [row["triage"]["category"] for row in body["rows"]], ["failed", "failed", "merge_ready", "code_change"]
        )
        self.assertEqual(body["totals"], {"dead-letter": 1, "failed": 1, "needs-review": 2})
        self.assertEqual(body["counts"]["failed"], 2)
        self.assertEqual([c["key"] for c in body["categories"]], [c["key"] for c in tv.CATEGORIES])
        self.assertEqual(body["rows"][3]["triage"]["model"], HOSTILE_MODEL)  # data, escaped by the renderer
        self.assertNotIn(TOKENISH, json.dumps([row["triage"] for row in body["rows"]]))

    async def test_limit_follows_the_pagination_contract(self):
        """Absent / 0 / negative = default, above the max = clamped (docs/API_REFERENCE.md "Pagination")."""
        for i in range(4):
            await self._insert(f"01a19{i}00-0000-7000-8000-00000000000{i}", "failed", {})
        for limit, want in ((None, 4), (0, 4), (-5, 4), (2, 2), (100000, 4)):
            router._triage_cache.clear()
            params = {} if limit is None else {"limit": limit}
            r = await self.client.get("/v1/hive/triage", params=params)
            self.assertEqual(r.status_code, 200, (limit, r.text))
            self.assertEqual(len(r.json()["rows"]), want, limit)
        self.assertEqual((await self.client.get("/v1/hive/triage", params={"limit": "abc"})).status_code, 422)
        self.assertEqual(
            list(router._triage_cache), [router.TRIAGE_LIMIT_MAX]
        )  # clamped key, one cached body: no per-query growth


# ── JS render ──────────────────────────────────────────────────────────────


def _block() -> str:
    src = JS_PATH.read_text(encoding="utf-8")
    return src[src.index(START) : src.index(END)]


def _esc_src() -> str:
    src = JS_PATH.read_text(encoding="utf-8")
    return re.search(r"^function esc\(v\)\{.*\}$", src, re.M).group(0)


_HARNESS = r"""
'use strict';
global.localStorage={_d:{},getItem(k){return this._d[k]??null;},setItem(k,v){this._d[k]=String(v);}};
const els={};
class El{constructor(id){this.id=id;this.innerHTML='';this.textContent='';}
  querySelectorAll(){ const ids=[...this.innerHTML.matchAll(/class="failed-card tq-card[^"]*" data-job="([^"]*)"/g)].map(m=>m[1]);
    return ids.map(id=>({dataset:{job:id},onclick:null,setAttribute(){}})); } }
for(const id of ['failed-list','tq-filters','tq-legend','failed-cnt']) els[id]=new El(id);
global.document={getElementById:id=>els[id]||null};
global.badgeCls=s=>'badge badge-'+(s||'queued');
let _failedJobs={};
const _panelSig={};
function unchanged(key,data){const s=JSON.stringify(data);if(_panelSig[key]===s)return true;_panelSig[key]=s;return false;}
global.showJobModal=()=>{};
const FIX=%FIXTURE%;
global.api=(m,p)=>{ if(p.startsWith('/v1/hive/triage')) return FIX===null?Promise.reject(new Error('404')):Promise.resolve(FIX);
  if(p.includes('status=failed')) return Promise.resolve({jobs:[{id:'f1',status:'failed',kind:'build',result:{failure_reason:'x'}}]});
  return Promise.resolve({jobs:[]}); };
%ESC%
%BLOCK%
(async()=>{
  await refreshFailed({triage:FIX,deadLetter:[],needsReview:[],failed:[{id:'f1',status:'failed',kind:'build',result:{failure_reason:'x'}}]});
  const out={};
  out.first={list:els['failed-list'].innerHTML, bar:els['tq-filters'].innerHTML, legend:els['tq-legend'].innerHTML, cnt:els['failed-cnt'].textContent};
  for(const f of %FILTERS%){ tqSetFilter(f); out[f]={list:els['failed-list'].innerHTML, bar:els['tq-filters'].innerHTML}; }
  out.stored=localStorage.getItem('tqFilter');
  process.stdout.write(JSON.stringify(out));
})().catch(e=>{ process.stderr.write(String(e&&e.stack||e)); process.exit(1); });
"""


def _render(fixture, filters=()):
    if subprocess.run(["node", "--version"], capture_output=True).returncode != 0:
        raise unittest.SkipTest("node not available for JS render test")
    prog = (
        _HARNESS.replace("%FIXTURE%", json.dumps(fixture))
        .replace("%FILTERS%", json.dumps(list(filters)))
        .replace("%ESC%", _esc_src())
        .replace("%BLOCK%", _block())
    )
    res = subprocess.run(["node", "-e", prog], capture_output=True, text=True, timeout=30)
    if res.returncode != 0:
        raise AssertionError(f"node render failed: {res.stderr}")
    return json.loads(res.stdout)


def _fixture():
    rows = [
        _row(
            "fix_in_flight",
            action="fix 01a1 (claimed, deepseek-flash) is working",
            id="01a1a000-0000-7000-8000-000000000003",
            rs={"attempt": 2, "max_attempts": 3},
        ),
        _row(
            "merge_ready",
            owner="merge_pass",
            action="merge pass merges abc into main",
            id="01a19000-0000-7000-8000-000000000001",
        ),
        _row(
            "strong_review_failed",
            action=f"{HOSTILE}: review_missing",
            id="01a19500-0000-7000-8000-000000000002",
            kind=HOSTILE,
            head_branch=HOSTILE,
            description=HOSTILE,
            rs={
                "attempt": 3,
                "max_attempts": 3,
                "strong_review": {"model": HOSTILE, "tried": [{"ran_as": HOSTILE, "failure": "timeout"}]},
            },
        ),
        _row(
            "author_gap_exhausted",
            owner="orchestrator",
            action="decision: name a fixer",
            id="01a19800-0000-7000-8000-000000000004",
        ),
    ]
    listed = tv.triage_rows(rows, now=NOW)
    return {"v": 1, "rows": listed, "counts": tv.counts(listed), "categories": list(tv.CATEGORIES), "totals": {}}


class DashboardTriageRenderTest(unittest.TestCase):
    def assert_safe(self, html):
        """The hostile strings only ever reach the page as text: no img/script element, no on* attribute
        other than the page's own onclick handlers."""
        seen = []

        class P(HTMLParser):
            def handle_starttag(self, tag, attrs):
                seen.append((tag, [k for k, _ in attrs]))

        P().feed(html)
        self.assertTrue(seen)
        for tag, names in seen:
            self.assertNotIn(tag, ("img", "script"))
            self.assertFalse([n for n in names if n.startswith("on") and n != "onclick"], (tag, names))

    def test_cards_carry_bar_chip_icon_attempt_model_age_and_tooltip(self):
        out = _render(_fixture())
        html = out["first"]["list"]
        self.assert_safe(html)
        self.assertEqual(out["first"]["cnt"], "(4)")
        # oldest first
        order = re.findall(r'data-job="([^"]+)"', html)
        self.assertEqual([o[:8] for o in order], ["01a19000", "01a19500", "01a19800", "01a1a000"])
        cards = html.split('<div class="failed-card tq-card')[1:]
        self.assertIn("tqc-merge_ready", cards[0])
        self.assertIn(">READY TO MERGE<", cards[0])
        self.assertIn("tqc-re_review", cards[1])
        self.assertIn("attempt 3/3", cards[1])
        self.assertIn("timeout", cards[1])  # the reviewer that failed and how
        self.assertIn("tqs-fix_exhausted", cards[2])
        self.assertNotIn("tq-needs-human", cards[2])  # the orchestrator owns it: not a question for the operator
        self.assertIn("orchestrator queue", cards[2])
        self.assertIn("tqs-fix_in_flight", cards[3])
        self.assertIn("fixer: deepseek-flash", cards[3])
        self.assertIn("attempt 2/3", cards[3])
        for card in cards:
            self.assertRegex(card, r'class="tq-chip"[^>]*><span class="tq-ico" aria-hidden="true">[^<]+</span>[A-Z]')
            self.assertRegex(card, r"age \d")
            self.assertRegex(card, r'title="[^"]*next owner: ')
            # existing action buttons stay wired
            for fn in ("resubmitFailed(", "triageAndResubmit(", "dismissFailed("):
                self.assertIn(fn, card)

    def test_filter_chips_counts_and_filtering(self):
        out = _render(_fixture(), filters=["code_change", "orch", "all"])
        bar = out["first"]["bar"]
        self.assertRegex(bar, r"ALL <b>4</b>")
        self.assertRegex(bar, r"FIX IN PROGRESS <b>2</b>")
        self.assertRegex(bar, r"ORCHESTRATOR QUEUE <b>1</b>")
        self.assertNotIn("CHECKING", bar)  # empty categories hide from the bar
        self.assertIn('aria-pressed="true"', bar)
        self.assertEqual(len(re.findall(r'data-job="', out["code_change"]["list"])), 2)
        self.assertIn('tqc-code_change on"', out["code_change"]["bar"])
        self.assertEqual(len(re.findall(r'data-job="', out["orch"]["list"])), 1)
        self.assertEqual(len(re.findall(r'data-job="', out["all"]["list"])), 4)
        self.assertEqual(out["stored"], "all")
        legend = out["first"]["legend"]
        for c in tv.CATEGORIES:
            self.assertIn(c["label"], legend)
        self.assertIn("hatched bar", legend)

    def test_old_bus_without_the_route_falls_back_to_status_cards(self):
        out = _render(None)
        self.assertIn("tqc-failed", out["first"]["list"])
        self.assertIn(">FAILED<", out["first"]["list"])
        self.assertEqual(out["first"]["cnt"], "(1)")

    def test_empty(self):
        out = _render({"v": 1, "rows": [], "counts": {}, "categories": list(tv.CATEGORIES)})
        self.assertIn("Nothing needs triage", out["first"]["list"])

    def test_page_and_css_wiring(self):
        page = HTML_PATH.read_text(encoding="utf-8")
        panel = page[page.index('id="failed-panel"') :]
        panel = panel[: panel.index("</div>\n\n")]
        for want in ('id="tq-filters"', 'id="tq-legend"', 'id="failed-list"'):
            self.assertIn(want, panel)
        css = CSS_PATH.read_text(encoding="utf-8")
        root = css[css.index(":root{") :]
        root = root[: root.index("}")]
        for token in (
            "--tq-new",
            "--tq-rereview",
            "--tq-code",
            "--tq-merge",
            "--tq-failed",
            "--tq-owner",
            "--tq-neutral",
        ):
            self.assertIn(token + ":", root)
        self.assertIn(':root[data-theme="light"]', css)
        for c in tv.CATEGORIES:
            self.assertIn(f".tqc-{c['key']}", css)
        for state in ("fix_waiting", "fix_exhausted"):
            self.assertIn(f".tqs-{state}", css)
        # the category colours are tokens, not hard-coded per rule
        rules = re.findall(r"\.tqc-[a-z_]+[^{]*\{([^}]*)\}", css)
        for body in rules:
            self.assertNotRegex(body, r"--tq-c:#")
        js = _block()
        self.assertNotRegex(js, r"https?://")


if __name__ == "__main__":
    unittest.main()
