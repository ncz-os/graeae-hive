"""Slot chips are coloured by work kind (operator 2026-11-11).

The worker-card chip rule used to come after the kind colours with the same specificity, so every slot chip
rendered in the link colour. Pinned here: four kinds (review, verify, code, other), each with a theme colour,
and the per-kind chip rules sit after the base chip rule.
"""

import json
import re
import shutil
import subprocess
import unittest
from pathlib import Path

STATIC = Path(__file__).resolve().parents[2] / "static"
CSS = (STATIC / "dashboard.css").read_text()
JS = (STATIC / "dashboard.js").read_text()
KINDS = ("review", "verify", "code", "other")


class KindColourTests(unittest.TestCase):
    def test_each_kind_has_a_colour_in_every_theme(self):
        for kind in KINDS:
            self.assertEqual(len(re.findall(rf"--kind-{kind}:#", CSS)), 3, kind)

    def test_kind_chip_rules_come_after_the_base_chip_rule(self):
        base = CSS.index(".worker-card .wc-jobchip{")
        for kind in KINDS:
            self.assertGreater(CSS.index(f".worker-card .wc-jobchip.kind-{kind}{{"), base, kind)

    def test_verify_has_its_own_class(self):
        self.assertIn("return \x27kind-verify\x27", JS)
        for kind in KINDS:
            self.assertIn(f"kind-sw kind-{kind}", JS)


class SeatLaneTests(unittest.TestCase):
    def _label(self, job):
        if not shutil.which("node"):
            raise unittest.SkipTest("node not available")
        block = JS[JS.index("const SEAT_LANES") : JS.index("function kindLegendHTML")]
        prog = (
            "const esc=s=>String(s);\n" + block + "\nprocess.stdout.write(modelRuntimeLabel(" + json.dumps(job) + "));"
        )
        return subprocess.run(["node", "-e", prog], capture_output=True, text=True, check=True).stdout

    def test_agy_and_freebuff_seats_get_a_badge_not_the_runtime(self):
        agy = self._label(
            {
                "preferred_models": ["studio-agy-reviewer"],
                "claimed_model": "gemini-3.8-flash",
                "claimed_runtime": "claude-code",
            }
        )
        self.assertIn("lane-agy", agy)
        self.assertNotIn("claude-code", agy)
        self.assertIn("lane-freebuff", self._label({"preferred_models": ["studio-freebuff-reviewer"]}))

    def test_other_jobs_keep_the_model_runtime_label(self):
        out = self._label({"preferred_models": ["qwen38"], "claimed_model": "qwen38", "claimed_runtime": "zoder:coder"})
        self.assertEqual(out, "qwen38 (zoder:coder)")
        self.assertNotIn("lane-badge", self._label({"preferred_models": ["legacy-route"], "claimed_model": "m"}))


class VerifyPresentationTests(unittest.TestCase):
    def _run(self, start, end, expr):
        if not shutil.which("node"):
            raise unittest.SkipTest("node not available")
        block = JS[JS.index(start) : JS.index(end)]
        prog = "const esc=s=>String(s);\n" + block + "\nprocess.stdout.write(JSON.stringify(" + expr + "));"
        return json.loads(subprocess.run(["node", "-e", prog], capture_output=True, text=True, check=True).stdout)

    def test_a_verify_job_says_it_runs_no_model(self):
        job = {"kind": "verify:build:zeroclaw", "claimed_model": "qwen38", "claimed_runtime": "zeroclaw"}
        out = self._run("const SEAT_LANES", "function kindLegendHTML", "modelRuntimeLabel(" + json.dumps(job) + ")")
        self.assertEqual(out, "tests · no model")

    def test_checking_and_verifying_are_one_lifecycle_phase(self):
        phases = [
            {"phase": "verifying", "count": 0, "jobs": []},
            {"phase": "awaiting_review", "count": 5, "jobs": []},
            {"phase": "checking", "count": 9, "oldest_age_s": 7200, "jobs": [{"job_id": "a"}]},
        ]
        out = self._run("function lcMergeVerify", "function lcPanelHTML", "lcMergeVerify(" + json.dumps(phases) + ")")
        self.assertEqual([p["phase"] for p in out], ["awaiting_review", "verifying"])
        self.assertEqual(out[1]["count"], 9)
        self.assertEqual(out[1]["oldest_age_s"], 7200)

    def test_the_review_merge_flow_names_the_verify_hosts(self):
        if not shutil.which("node"):
            raise unittest.SkipTest("node not available")
        snap = {
            "claimed": [
                {"kind": "verify:build:zeroclaw", "claimed_by": "urn:agent:zeroclaw:pool-chimera:1"},
                {"kind": "verify:build:zeroclaw", "claimed_by": "urn:agent:zeroclaw:pool-chimera:2"},
                {"kind": "verify:build:zeroclaw", "claimed_by": "urn:agent:zeroclaw:hydra:3"},
                {"kind": "build:zeroclaw", "claimed_by": "urn:agent:zeroclaw:ultra:4"},
            ]
        }
        blocks = (
            JS[JS.index("function isVerifyJob") : JS.index("function modelRuntimeLabel")]
            + JS[JS.index("function verifyHostsLabel") : JS.index("// [label, count, who acts]")]
        )
        prog = blocks + "\nprocess.stdout.write(verifyHostsLabel(" + json.dumps(snap) + "));"
        out = subprocess.run(["node", "-e", prog], capture_output=True, text=True, check=True).stdout
        self.assertEqual(out, " · on chimera 2, hydra 1")


class HostJobGroupTests(unittest.TestCase):
    def test_one_chip_per_type_and_model_with_a_multiplier(self):
        if not shutil.which("node"):
            raise unittest.SkipTest("node not available")
        jobs = [
            {"id": "a1", "kind": "review:build:zeroclaw", "claimed_model": "qwen38", "claimed_runtime": "zoder:coder"},
            {"id": "a2", "kind": "review:build:zeroclaw", "claimed_model": "qwen38", "claimed_runtime": "zoder:coder"},
            {"id": "v1", "kind": "verify:build:zeroclaw", "claimed_model": "qwen38"},
            {"id": "v2", "kind": "verify:build:zeroclaw", "claimed_model": "qwen38"},
            {"id": "v3", "kind": "verify:build:zeroclaw", "claimed_model": "qwen38"},
            {"id": "b1", "kind": "build:zeroclaw", "claimed_model": "qwen38", "claimed_runtime": "zoder:coder"},
        ]
        blocks = (
            JS[JS.index("const SEAT_LANES") : JS.index("function kindLegendHTML")]
            + JS[JS.index("function hostJobGroups") : JS.index("function hostCard")]
        )
        prog = (
            "const esc=s=>String(s);\n"
            + blocks
            + "\nprocess.stdout.write(JSON.stringify(hostJobGroups("
            + json.dumps(jobs)
            + ").map(g=>[g.type,g.label,g.ids.length])));"
        )
        out = json.loads(subprocess.run(["node", "-e", prog], capture_output=True, text=True, check=True).stdout)
        self.assertEqual(
            out,
            [
                ["verify", "tests · no model", 3],
                ["review", "qwen38 (zoder:coder)", 2],
                ["build", "qwen38 (zoder:coder)", 1],
            ],
        )


class HostEngineLineTests(unittest.TestCase):
    def test_an_engine_labelled_with_a_host_shows_on_that_host(self):
        if not shutil.which("node"):
            raise unittest.SkipTest("node not available")
        block = JS[JS.index("let _apiuEngines=[];") : JS.index("function renderApiUsage(u){")]
        prog = (
            "const esc=s=>String(s);\n"
            + block
            + "\n_apiuEngines=[{engine:'muse-glimmer-30b (CERBERUS)',reachable:true,running:0,slots:8},"
            + "{engine:'qwen38',reachable:true,running:24,waiting:2}];"
            + "process.stdout.write(JSON.stringify([hostEngines('cerberus').map(engineLine),hostEngines('tydeus').length]));"
        )
        out = json.loads(subprocess.run(["node", "-e", prog], capture_output=True, text=True, check=True).stdout)
        self.assertEqual(len(out[0]), 1)
        self.assertIn("muse-glimmer-30b", out[0][0])
        self.assertIn("0/8 slots", out[0][0])
        self.assertIn("(idle)", out[0][0])
        self.assertEqual(out[1], 0)


class VerifyWorkerCountTests(unittest.TestCase):
    def test_verify_only_workers_are_counted_apart(self):
        if not shutil.which("node"):
            raise unittest.SkipTest("node not available")
        start = JS.index("function buildFleetModel")
        end = JS.index("// GET /v1/hosts carries the agent pools per host")
        agents = [
            {
                "urn": "urn:agent:zeroclaw:h1:a",
                "kind": "zeroclaw",
                "model": "qwen38",
                "capabilities": ["linux-compile"],
            },
            {"urn": "urn:agent:zeroclaw:h1:b", "kind": "zeroclaw", "model": "qwen38", "capabilities": ["verify-only"]},
            {"urn": "urn:agent:zeroclaw:h1:c", "kind": "zeroclaw", "model": "qwen38", "capabilities": ["verify-only"]},
        ]
        jobs = [{"id": "v", "kind": "verify:build:zeroclaw", "claimed_by": "urn:agent:zeroclaw:h1:b"}]
        prog = (
            'const hostKey=s=>String(s||"").toLowerCase(); const hostHealth=()=>({level:"ok",reasons:[]});\n'
            + JS[start:end]
            + "\nconst m=buildFleetModel("
            + json.dumps(agents)
            + ","
            + json.dumps(jobs)
            + ",[]); const h=m.list[0];"
            + "process.stdout.write(JSON.stringify([h.total,h.busy,h.vtotal,h.vbusy,h.pools.length]));"
        )
        out = json.loads(subprocess.run(["node", "-e", prog], capture_output=True, text=True, check=True).stdout)
        self.assertEqual(out, [1, 0, 2, 1, 2])


if __name__ == "__main__":
    unittest.main()
