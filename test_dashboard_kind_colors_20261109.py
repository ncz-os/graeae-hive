"""Dashboard: kind colours -- REVIEW work vs CODE/authoring work (operator 2026-11-09).

"let's color code review versus code ... in the Worker Pool, the queue/claimed
lists and the lifecycle drill-down. Include a small legend. Keep both themes
readable. Also show the model a worker is actually running (claimed_model /
claimed_runtime ...) next to the colour."

Pinned here:

1. ``static/dashboard.js`` kind block (``// ── kind colours``): ``kindClass``
   maps a job kind to one of two colours (``review:*`` / ``verify:*`` →
   REVIEW; ``build:*``, ``loop``, ``e2e*``, ``fix*``, ``code-edit`` → CODE;
   anything else stays neutral), ``modelRuntimeLabel`` shows the model a
   worker runs plus the runtime that reports it, and ``kindLegendHTML`` is
   the small legend.
2. Every named row surface carries the class: Worker Pool slot chips
   (``hostCard``), the queue/claimed lists (``refreshJobs`` raw rows and the
   work-item stage rows), and the lifecycle drill-down (``lcPanelHTML``).
3. ``static/dashboard.css``: ``--kind-review`` / ``--kind-code`` tokens in
   BOTH themes (``:root`` dark and ``:root[data-theme="light"]``), read as
   ``var(--kind-*)``.

JS runs in Node against the extracted blocks (same approach as
``test_dashboard_triage_colors_20261103``). Bus strings are hostile and must
reach the page as text only.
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
KIND_START = "// ── kind colours: review vs code (operator 2026-11-09)"
KIND_END = "// ── end kind colours"
LC_START = "// ── lifecycle panel (operator 2026-11-06)"
LC_END = "// ── end lifecycle panel"
WI_START = "// ── work-item ledger (operator 2026-11-06)"
WI_END = "// ── end work-item ledger"

HOSTILE = "<img src=x onerror=alert(1)>\"'&"


def _src() -> str:
    return JS_PATH.read_text(encoding="utf-8")


def _block(start: str, end: str) -> str:
    src = _src()
    return src[src.index(start) : src.index(end)]


def _esc_src() -> str:
    return re.search(r"^function esc\(v\)\{.*\}$", _src(), re.M).group(0)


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


_HARNESS = r"""
'use strict';
global.localStorage={_d:{},getItem(k){return this._d[k]??null;},setItem(k,v){this._d[k]=String(v);}};
global.document={getElementById:()=>null};
const _panelSig={};
function unchanged(key,data){const s=JSON.stringify(data);if(_panelSig[key]===s)return true;_panelSig[key]=s;return false;}
%ESC%
%KIND%
%LC%
%WI%
const out={};
out.kinds=%KINDS%.map(k=>[k,kindClass(k)]);
out.labelBoth=modelRuntimeLabel({claimed_model:'gpt-oss',claimed_runtime:'cerberus-reviewer'});
out.labelEqual=modelRuntimeLabel({claimed_model:'qwen38',claimed_runtime:'qwen38'});
out.labelModel=modelRuntimeLabel({claimed_model:'gemma-4-26b'});
out.labelRuntime=modelRuntimeLabel({claimed_runtime:'tydeus-reviewer'});
out.labelNone=modelRuntimeLabel({});
out.labelZoder=modelRuntimeLabel({claimed_model:'zoder'});
out.labelHostile=modelRuntimeLabel({claimed_model:%HOSTILE%,claimed_runtime:%HOSTILE2%});
out.legend=kindLegendHTML();
out.lc=lcPanelHTML(%LCFIX%,%NOW%);
const st=[{stage:'reviewed',label:'review 1 of 1',id:'id1',kind:'review:build:zeroclaw',status:'done',in_flight:false,model:'m1'},
          {stage:'authored',label:'authored by m2',id:'id2',kind:'build:zeroclaw',status:'done',in_flight:true},
          {stage:'verified',label:'verify 1 of 1',id:'id3',kind:'verify:build:zeroclaw',status:'done',in_flight:false},
          {stage:'merged',label:'merged',id:null,kind:null,status:'merged',in_flight:false}];
out.stages=wiStagesHTML({stages:st});
process.stdout.write(JSON.stringify(out));
"""


def _render(kind_cases, lc, now=1_794_200_000.0):
    if subprocess.run(["node", "--version"], capture_output=True).returncode != 0:
        raise unittest.SkipTest("node not available for JS render test")
    prog = (
        _HARNESS.replace("%KINDS%", json.dumps(list(kind_cases)))
        .replace("%LCFIX%", json.dumps(lc))
        .replace("%NOW%", json.dumps(now))
        .replace("%HOSTILE%", json.dumps(HOSTILE))
        .replace("%HOSTILE2%", json.dumps("cerberus-" + HOSTILE))
        .replace("%ESC%", _esc_src())
        .replace("%KIND%", _block(KIND_START, KIND_END))
        .replace("%LC%", _block(LC_START, LC_END))
        .replace("%WI%", _block(WI_START, WI_END))
    )
    res = subprocess.run(["node", "-e", prog], capture_output=True, text=True, timeout=30)
    if res.returncode != 0:
        raise AssertionError(f"node render failed: {res.stderr}")
    return json.loads(res.stdout)


_LC = {
    "store_present": True,
    "total": 2,
    "phases": [
        {
            "phase": "awaiting_review",
            "count": 2,
            "oldest_age_s": 120,
            "jobs": [
                {
                    "job_id": "01a1a000-0000-7000-8000-000000000001",
                    "repo": "graeae-hive",
                    "head_branch": "hv/x",
                    "kind": "review:build:zeroclaw",
                    "age_s": 60,
                    "claimed_model": "gpt-oss",
                    "claimed_runtime": "cerberus-reviewer",
                },
                {
                    "job_id": "01a1a000-0000-7000-8000-000000000002",
                    "repo": "graeae-hive",
                    "head_branch": "hv/y",
                    "kind": "build:zeroclaw",
                    "age_s": 30,
                },
            ],
        }
    ],
}

KIND_CASES = [
    "review:build:zeroclaw",
    "review:zeroclaw",
    "verify:build:zeroclaw",
    "build:zeroclaw",
    "build",
    "loop",
    "e2e:contract",
    "fix",
    "fix:something",
    "code-edit",
    "triage:build",
    "",
    None,
]


class KindClassTests(unittest.TestCase):
    def test_two_colours_plus_neutral(self):
        out = _render(KIND_CASES, _LC)
        got = dict((k if k is not None else "", v) for k, v in out["kinds"])
        for k in ("review:build:zeroclaw", "review:zeroclaw", "verify:build:zeroclaw"):
            self.assertEqual(got[k], "kind-review", k)
        for k in ("build:zeroclaw", "build", "loop", "e2e:contract", "fix", "fix:something", "code-edit"):
            self.assertEqual(got[k], "kind-code", k)
        for k in ("triage:build", ""):
            self.assertEqual(got[k], "kind-other", k)


class ModelRuntimeLabelTests(unittest.TestCase):
    def test_model_and_runtime_are_both_shown(self):
        out = _render([], _LC)
        self.assertEqual(out["labelBoth"], "gpt-oss (cerberus-reviewer)")
        self.assertEqual(out["labelEqual"], "qwen38")  # one spelling, shown once
        self.assertEqual(out["labelModel"], "gemma-4-26b")
        self.assertEqual(out["labelRuntime"], "tydeus-reviewer")
        self.assertEqual(out["labelNone"], "zoder · model unreported")

    def test_labels_are_escaped(self):
        out = _render([], _LC)
        self.assertNotIn("<img", out["labelBoth"])
        self.assertNotIn("<img", out["labelHostile"])
        self.assertIn("&lt;img", out["labelHostile"])


class LegendTests(unittest.TestCase):
    def test_legend_names_both_kinds(self):
        out = _render([], _LC)
        legend = out["legend"]
        self.assertIn("kind-review", legend)
        self.assertIn("kind-code", legend)
        self.assertIn("REVIEW", legend)
        self.assertIn("CODE", legend)
        self.assertNotRegex(legend, r"https?://")

    def test_page_has_one_legend_box_filled_from_js(self):
        page = HTML_PATH.read_text(encoding="utf-8")
        self.assertEqual(page.count('id="kind-legend"'), 1)
        self.assertIn("kindLegendHTML(", _func_source("refreshFleet"))


class RowSurfaceTests(unittest.TestCase):
    def test_lifecycle_rows_carry_the_kind_colour_and_the_model(self):
        out = _render([], _LC)
        self.assertIn('class="lc-job kind-review"', out["lc"])
        self.assertIn('class="lc-job kind-code"', out["lc"])
        self.assertIn("gpt-oss (cerberus-reviewer)", out["lc"])  # model next to the colour

    def test_work_item_stage_rows_carry_the_kind_colour(self):
        out = _render([], _LC)
        stages = re.findall(r'<li class="wi-stage wi-s-[a-z_-]+ ([^"]*)"', out["stages"])
        self.assertEqual(
            [s for s in stages],
            ["kind-review", "kind-code wi-inflight", "kind-review", "kind-other"],
        )

    def test_every_named_surface_calls_kind_class(self):
        for fn in ("hostCard", "refreshJobs", "refreshRawResults", "lcPanelHTML", "wiStagesHTML"):
            with self.subTest(fn=fn):
                self.assertIn("kindClass(", _func_source(fn))
        self.assertIn("modelRuntimeLabel(", _func_source("hostCard"))


class CssWiringTests(unittest.TestCase):
    def test_tokens_exist_in_both_themes_with_readable_values(self):
        css = CSS_PATH.read_text(encoding="utf-8")
        dark = css[css.index(":root{") :]
        dark = dark[: dark.index("}")]
        light = css[css.index(':root[data-theme="light"]') :]
        light = light[: light.index("}")]
        for token in ("--kind-review", "--kind-code", "--kind-other"):
            self.assertIn(token + ":", dark)
            self.assertIn(token + ":", light)
        for token in ("--kind-review", "--kind-code"):
            d = re.search(re.escape(token) + r":\s*([^;}]+)", dark).group(1).strip()
            lv = re.search(re.escape(token) + r":\s*([^;}]+)", light).group(1).strip()
            self.assertTrue(d and lv, token)
            self.assertNotEqual(d, lv, f"{token} identical in both themes")

    def test_class_rules_read_the_tokens(self):
        css = CSS_PATH.read_text(encoding="utf-8")
        for cls, token in (("kind-review", "--kind-review"), ("kind-code", "--kind-code")):
            rule = re.search(r"\." + cls + r"[^{]*\{([^}]*)\}", css)
            self.assertIsNotNone(rule, cls)
            self.assertIn(f"var({token})", rule.group(1), cls)


if __name__ == "__main__":
    unittest.main()
