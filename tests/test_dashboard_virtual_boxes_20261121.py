"""Virtual host boxes + four provider cards (dashboard JS, operator 2026-11-21).

Pinned here (JS runs in Node against the extracted blocks, same approach as
``test_dashboard_kind_colors_20261109``):

1. ``virtualHostModel`` returns the two virtual boxes (``codex`` /
   ``claude-code``) with agents, jobs, and **which physical host** each one
   runs on; missing registration fields are said on the box.
2. ``renderProviderCards`` draws exactly five cards — Codex (tool), GPT
   (OpenAI API), Claude (tool), Anthropic (API), then Gemini (seat, added
   2026-11-22 because Gemini seat reviewers are not Claude) — kept separate,
   each with an explicit ``no data`` state and reason when a source is missing.
"""

from __future__ import annotations

import json
import re
import subprocess
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent.parent
JS_PATH = HERE / "static" / "dashboard.js"


def _src() -> str:
    return JS_PATH.read_text(encoding="utf-8")


def _func_source(name: str) -> str:
    src = _src()
    m = re.search(r"(?:async\s+)?function\s+" + name + r"\s*\([^)]*\)\s*\{", src)
    assert m, f"{name}() not found"
    depth, i = 0, m.end() - 1
    while i < len(src):
        if src[i] == "{":
            depth += 1
        elif src[i] == "}":
            depth -= 1
            if depth == 0:
                return src[m.start() : i + 1]
        i += 1
    raise AssertionError(f"unbalanced braces in {name}()")


def _esc_src() -> str:
    return re.search(r"^function esc\(v\)\{.*\}$", _src(), re.M).group(0)


_HARNESS = r"""
'use strict';
%(helpers)s
const fn = %(fn)s;
const out = fn(%(args)s);
console.log(JSON.stringify(out));
"""


def _run_js(fn_src: str, args_json: str, helpers: str = "") -> dict | list:
    script = _HARNESS % {"fn": fn_src, "args": args_json, "helpers": helpers}
    proc = subprocess.run(["node", "-e", script], capture_output=True, text=True, timeout=30)
    if proc.returncode != 0:
        raise AssertionError(f"node failed: {proc.stderr}")
    return json.loads(proc.stdout.strip())


class VirtualHostBoxesModel(unittest.TestCase):
    def test_shape_with_physical_host_named(self):
        fn = _func_source("virtualHostModel")
        helpers = "".join(
            _func_source(n) for n in ("provFamilyOf", "virtualHostOf")
        )
        snap = {
            "agents": [
                {
                    "urn": "urn:agent:codex:hostA:codex-session-1",
                    "kind": "codex",
                    "runtime": "codex",
                    "host": "hostA",
                    "model": "gpt-6-luna",
                    "provider": "codex",
                    "family": "codex",
                    "status": "online",
                    "last_heartbeat": 99999999999.0,
                    "metadata": {"cwd": "/workspace"},
                },
                {
                    "urn": "urn:agent:claude-code:hostB:orch-session-1",
                    "kind": "claude-code",
                    "runtime": "claude-code",
                    "host": "hostB",
                    # The bus maps registration/heartbeat metadata to physical_host.
                    "physical_host": "build-host-1",
                    "model": "claude-sonnet-4-6",
                    "provider": "claude-code",
                    "family": "claude-code",
                    "status": "online",
                    "last_heartbeat": 99999999999.0,
                    "metadata": {"workstation": "build-host-1"},
                },
                {
                    "urn": "urn:agent:zeroclaw:hostC:zc-1",
                    "kind": "zeroclaw",
                    "runtime": "zeroclaw",
                    "host": "hostC",
                    "model": "minimax-m3",
                    "provider": "local",
                    "family": "local",
                    "status": "online",
                    "last_heartbeat": 99999999999.0,
                },
            ],
            "running": [
                {
                    "id": "job-1",
                    "kind": "code-edit",
                    "claimed_by": "urn:agent:codex:hostA:codex-session-1",
                    "claimed_model": "gpt-6-luna",
                    "claimed_provider": "codex",
                    "claimed_runtime": "codex",
                    "status": "running",
                },
                {
                    "id": "job-2",
                    "kind": "review",
                    "claimed_by": "urn:agent:claude-code:hostB:orch-session-1",
                    "claimed_model": "claude-sonnet-4-6",
                    "claimed_provider": "google",
                    "claimed_runtime": "claude-code",
                    "status": "running",
                },
            ],
            "claimed": [
                {
                    "id": "job-3",
                    "kind": "build",
                    "claimed_by": "urn:agent:zeroclaw:hostC:zc-1",
                    "claimed_model": "minimax-m3",
                    "claimed_provider": "local",
                    "claimed_runtime": "zoder:coder",
                    "status": "claimed",
                },
            ],
        }
        boxes = _run_js(fn, json.dumps(snap), helpers=helpers)
        self.assertEqual(len(boxes), 2)
        by_kind = {b["kind"]: b for b in boxes}
        self.assertEqual(by_kind["codex"]["name"], "Codex")
        self.assertEqual(by_kind["claude-code"]["name"], "Claude Code")
        # Codex box: one agent on hostA, one job on hostA.
        self.assertEqual(len(by_kind["codex"]["agents"]), 1)
        self.assertEqual(by_kind["codex"]["agents"][0]["host"], "hostA")
        self.assertTrue(by_kind["codex"]["agents"][0]["hostKnown"])
        self.assertEqual(len(by_kind["codex"]["jobs"]), 1)
        self.assertEqual(by_kind["codex"]["jobs"][0]["host"], "hostA")
        self.assertEqual(by_kind["codex"]["jobs"][0]["model"], "gpt-6-luna")
        # Claude Code box: one session, physical host from registration metadata.
        self.assertEqual(len(by_kind["claude-code"]["agents"]), 1)
        self.assertEqual(by_kind["claude-code"]["agents"][0]["host"], "build-host-1")
        self.assertEqual(by_kind["claude-code"]["jobs"][0]["host"], "hostB")
        # zeroclaw job must not leak into either box.
        for b in boxes:
            self.assertNotIn("job-3", [j["id"] for j in b["jobs"]])

    def test_gemini_seat_work_is_not_in_the_claude_box(self):
        # Seat reviewers register as claude-code agents but run Gemini: neither the
        # agent nor its jobs belong in the Claude Code box (2026-11-22).
        fn = _func_source("virtualHostModel")
        helpers = "".join(_func_source(n) for n in ("provFamilyOf", "virtualHostOf"))
        snap = {
            "agents": [
                {"urn": "urn:agent:claude-code:studio:seat", "kind": "claude-code", "runtime": "claude-code",
                 "host": "studio", "model": "gemini-3.8-flash", "provider": "google", "family": "claude-code",
                 "status": "online", "last_heartbeat": 99999999999.0},
                {"urn": "urn:agent:claude-code:studio:orch", "kind": "claude-code", "runtime": "claude-code",
                 "host": "studio", "model": "claude-sonnet-5-5", "provider": "anthropic", "family": "claude-code",
                 "status": "online", "last_heartbeat": 99999999999.0},
            ],
            "running": [
                {"id": "seat-job", "kind": "review:build:zeroclaw", "claimed_by": "urn:agent:claude-code:studio:seat",
                 "claimed_model": "gemini-3.8-flash", "claimed_provider": "google", "claimed_runtime": "claude-code",
                 "status": "running"},
            ],
            "claimed": [],
        }
        boxes = _run_js(fn, json.dumps(snap), helpers=helpers)
        claude = {b["kind"]: b for b in boxes}["claude-code"]
        self.assertEqual([a["urn"] for a in claude["agents"]], ["urn:agent:claude-code:studio:orch"])
        self.assertEqual(claude["jobs"], [])

    def test_missing_host_field_said_on_box(self):
        fn = _func_source("virtualHostModel")
        helpers = "".join(
            _func_source(n) for n in ("provFamilyOf", "virtualHostOf")
        )
        snap = {
            "agents": [
                {
                    "urn": "urn:agent:claude-code:unknownhost:orch-1",
                    "kind": "claude-code",
                    "runtime": "claude-code",
                    "host": "",
                    "model": "claude-sonnet-4-6",
                    "family": "claude-code",
                    "status": "online",
                    "last_heartbeat": 99999999999.0,
                    "metadata": {},
                }
            ],
            "running": [],
            "claimed": [],
        }
        boxes = _run_js(fn, json.dumps(snap), helpers=helpers)
        cc = next(b for b in boxes if b["kind"] == "claude-code")
        self.assertFalse(cc["agents"][0]["hostKnown"])
        self.assertIsNone(cc["agents"][0]["host"])
        self.assertIn("missing", cc["note"])


class ProviderCardsRender(unittest.TestCase):
    def test_bad_timestamp_does_not_stop_cards_and_note_is_escaped_once(self):
        fn_body = _func_source("renderProviderCards")
        timestamp = _func_source("formatProviderTimestamp")
        esc = _esc_src()
        helper_bodies = "".join(
            _func_source(n) for n in ("provFamilyOf", "virtualHostOf", "virtualHostModel")
        )
        script = f"""
'use strict';
const container = {{ children: [], appendChild: function(c){{ this.children.push(c); }}, get firstChild(){{ return this.children[0] || null; }}, removeChild: function(c){{ this.children.splice(this.children.indexOf(c),1); }} }};
const document = {{ getElementById: id => id === 'provider-cards' ? container : null, createElement: tag => ({{ tagName: tag, className: '', id: '', innerHTML: '', appendChild: function(){{}} }}) }};
const esc = {esc};
{helper_bodies}
{timestamp}
{fn_body.replace('function renderProviderCards', 'globalThis.renderProviderCards = function renderProviderCards')}
const snap = {{ providerFacts: {{ facts: [
  {{ provider_family: 'codex', metric: 'weekly_quota_remaining_pct', value: 62.5, unit: '%', source_note: 'source & <note>' }},
  {{ provider_family: 'codex', metric: 'weekly_quota_reset_at', value: 1e100 }},
  {{ provider_family: 'openai', metric: 'credit_grant_balance_usd', value: 25, unit: 'USD', source_note: 'source & <note>' }}
] }}, agents: [], running: [], claimed: [] }};
globalThis.renderProviderCards(snap, container);
console.log(JSON.stringify(container.children.map(c => c.innerHTML)));
"""
        proc = subprocess.run(["node", "-e", script], capture_output=True, text=True, timeout=30)
        if proc.returncode != 0:
            raise AssertionError(f"node failed: {proc.stderr}")
        cards = json.loads(proc.stdout.strip())
        self.assertEqual(len(cards), 5)
        self.assertIn("source &amp; &lt;note&gt;", cards[0])
        self.assertNotIn("&amp;amp;", cards[0])
        self.assertIn("source &amp; &lt;note&gt;", cards[1])
        self.assertNotIn("&amp;amp;", cards[1])
        self.assertIn("Anthropic (API)", cards[3])

    def test_four_cards_with_no_data_states(self):
        # No summary, no facts, no spend: every card must show an explicit
        # "no data" state with the reason.
        fn_body = _func_source("renderProviderCards")
        esc = _esc_src()
        helper_bodies = "".join(
            _func_source(n) for n in ("provFamilyOf", "virtualHostOf", "virtualHostModel")
        )
        script = f"""
'use strict';
const container = {{ children: [], appendChild: function(c){{ this.children.push(c); }}, get firstChild(){{ return this.children[0] || null; }}, removeChild: function(c){{ this.children.splice(this.children.indexOf(c),1); }} }};
const document = {{ getElementById: id => id === 'provider-cards' ? container : null, createElement: tag => ({{ tagName: tag, className: '', id: '', innerHTML: '', appendChild: function(){{}} }}) }};
const esc = {esc};
{helper_bodies}
{fn_body.replace('function renderProviderCards', 'globalThis.renderProviderCards = function renderProviderCards')}
globalThis.renderProviderCards(null, container);
const cards = [...container.children];
console.log(JSON.stringify({{
  count: cards.length,
  ids: cards.map(c => c.id),
  texts: cards.map(c => c.innerHTML),
}}));
"""
        proc = subprocess.run(["node", "-e", script], capture_output=True, text=True, timeout=30)
        if proc.returncode != 0:
            raise AssertionError(f"node failed: {proc.stderr}")
        out = json.loads(proc.stdout.strip())
        self.assertEqual(out["count"], 5)
        self.assertEqual(
            out["ids"],
            ["prov-card-codex", "prov-card-openai", "prov-card-claude-code", "prov-card-anthropic", "prov-card-google"],
        )
        texts = out["texts"]
        # Codex card: no plan quota recorded.
        self.assertIn("no data", texts[0])
        self.assertIn("plan quota not recorded", texts[0])
        # GPT card: no credit grant recorded.
        self.assertIn("no data", texts[1])
        self.assertIn("credit grant not recorded", texts[1])
        self.assertIn("collector not running", texts[1])
        # Claude card: no agents registered.
        self.assertIn("no claude-code agents registered", texts[2])
        # Anthropic card: no credit recorded.
        self.assertIn("no data", texts[3])
        self.assertIn("Claude API credit not recorded", texts[3])
        self.assertIn("collector not running", texts[3])

    def test_cards_kept_separate_with_data(self):
        fn_body = _func_source("renderProviderCards")
        esc = _esc_src()
        helper_bodies = "".join(
            _func_source(n) for n in ("provFamilyOf", "virtualHostOf", "virtualHostModel")
        )
        script = f"""
'use strict';
const container = {{ children: [], appendChild: function(c){{ this.children.push(c); }}, get firstChild(){{ return this.children[0] || null; }}, removeChild: function(c){{ this.children.splice(this.children.indexOf(c),1); }} }};
const document = {{ getElementById: id => id === 'provider-cards' ? container : null, createElement: tag => ({{ tagName: tag, className: '', id: '', innerHTML: '', appendChild: function(){{}} }}) }};
const esc = {esc};
{helper_bodies}
{fn_body.replace('function renderProviderCards', 'globalThis.renderProviderCards = function renderProviderCards')}
const snap = {{
  providerSummary: {{ families: {{
    codex: {{ jobs: 10, in_flight: 2, cost_usd: null, models: {{}} }},
    openai: {{ jobs: 3, in_flight: 0, cost_usd: 1.5, models: {{}} }},
    'claude-code': {{ jobs: 4, in_flight: 1, cost_usd: null, models: {{}} }},
    anthropic: {{ jobs: 1, in_flight: 1, cost_usd: 2.0, models: {{}} }},
  }} }},
  providerFacts: {{ stale_after_seconds: 129600, facts: [
    {{ provider_family: 'codex', metric: 'weekly_quota_remaining_pct', value: 62.5, unit: '%', as_of: 99999999999, stale: false }},
    {{ provider_family: 'openai', metric: 'credit_grant_balance_usd', value: 25, unit: 'USD', as_of: 99999999999, stale: false }},
    {{ provider_family: 'anthropic', metric: 'credit_remaining_usd', value: 80, unit: 'USD', as_of: 99999999999, stale: false }},
  ] }},
  spendStats: {{ metered: {{ openai: {{ state: 'ok', windows: {{ '24h': {{ usd: 0.75 }} }} }}, anthropic: {{ state: 'unconfigured', windows: {{}} }} }} }},
  agents: [], running: [], claimed: [],
}};
globalThis.renderProviderCards(snap, container);
const cards = [...container.children].map(c => c.innerHTML);
console.log(JSON.stringify({{ codex: cards[0], gpt: cards[1], claude: cards[2], anthropic: cards[3] }}));
"""
        proc = subprocess.run(["node", "-e", script], capture_output=True, text=True, timeout=30)
        if proc.returncode != 0:
            raise AssertionError(f"node failed: {proc.stderr}")
        out = json.loads(proc.stdout.strip())
        # Codex shows its recorded plan quota, kept separate from GPT.
        self.assertIn("62.5", out["codex"])
        self.assertNotIn("credit grant", out["codex"])
        # GPT shows the credit grant and metered spend.
        self.assertIn("credit grant", out["gpt"])
        self.assertIn("$0.75", out["gpt"])
        # Anthropic shows its credit and the collector state.
        self.assertIn("credit remaining", out["anthropic"])
        self.assertIn("unconfigured", out["anthropic"])
        # Claude shows sessions/jobs, never API credit.
        self.assertNotIn("credit remaining", out["claude"])
