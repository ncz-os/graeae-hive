"""Dashboard side of the bus data contract (operator 2026-11-07).

The data-model functions of ``static/dashboard.js`` run in Node against feeds
shaped like the bus's: questions attach to the card by job OR work item
(DSH-01), the STUCK tile and the review-and-merge flow read the work-item
overview (Astra finding a, DSH-06, DSH-14), a running job past its lease marks
the FLOW tile (DSH-08), and the hosts feed's pools replace the /v1/agents fetch
(DSH-11). Layout is not tested here: only the numbers and their wording.
"""

from __future__ import annotations

import json
import re
import shutil
import subprocess
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
JS = (ROOT / "static" / "dashboard.js").read_text(encoding="utf-8")
NOW = 1_794_000_000.0


def _block(start: str, end: str) -> str:
    return JS[JS.index(start) : JS.index(end)]


def _func(name: str) -> str:
    m = re.search(r"(?:async\s+)?function\s+" + name + r"\s*\([^)]*\)\s*\{", JS)
    assert m, name
    depth, i = 0, m.end() - 1
    while i < len(JS):
        depth += {"{": 1, "}": -1}.get(JS[i], 0)
        if depth == 0:
            return JS[m.start() : i + 1]
        i += 1
    raise AssertionError(name)


_HARNESS = r"""
'use strict';
global.localStorage={_d:{},getItem(k){return this._d[k]??null;},setItem(k,v){this._d[k]=String(v);}};
global.document={getElementById:()=>null};
Date.now=()=>%NOW%*1000;
%HELPERS%
%FLEET%
%OVERVIEW%
%CP%
%TRIAGE%
%STRIP%
const IN=%INPUT%;
const out={};
// DSH-01: a question about a review child attaches to the delivery's card through its work item
_tqData={rows:IN.triage,cats:[],questions:tqQuestionMap(IN.questions),lifecycle:null};
out.who=IN.triage.map(r=>tqWho(r));
out.qhtml=tqQuestionHTML(IN.triage[0],IN.triage[0].triage);
out.keys=tqQuestionKeys(IN.questions[0]);
out.root=[tqBranchRoot('hv/x-r1-r2'),tqBranchRoot('hv/x-rc'),tqBranchRoot('hv/r1')];
// DSH-11: the hosts feed's pools give the same fleet model as the /v1/agents list
const fromHosts=fleetAgentsFromHosts(IN.hostsFeed);
const a=buildFleetModel(IN.agents,IN.jobs,IN.hostsFeed.hosts),b=buildFleetModel(fromHosts,IN.jobs,IN.hostsFeed.hosts);
const shape=m=>m.list.map(h=>[h.key,h.total,h.busy,h.building,h.pools.length]).sort();
out.fleetSame=JSON.stringify(shape(a))===JSON.stringify(shape(b));
out.fleet=shape(b);out.other=b.other.length;
out.noPools=fleetAgentsFromHosts({hosts:[]});
// STUCK tile + FLOW tile from the overview; the derived path without it
const snap={agents:IN.agents,hosts:IN.hostsFeed.hosts,running:IN.running,claimed:[],queued:[],offered:[],
  deadLetter:[],failed:[],needsReview:[],triage:{rows:IN.triage},cpOverview:IN.overview};
out.strip=stripModel(snap);
out.stripPartial=stripModel(Object.assign({},snap,{cpOverview:Object.assign({},IN.overview,{complete:false,incomplete:['triage']})}));
out.stripNoOv=stripModel(Object.assign({},snap,{cpOverview:null}));
out.flow=reviewMergeFlow({cpOverview:IN.overview,cpLoops:{loops:[{loop:'reviewer',mode:'live'},{loop:'merge_train',mode:'dry_run'}]}});
out.flowPartial=reviewMergeFlow({cpOverview:Object.assign({},IN.overview,{complete:false}),cpLoops:{loops:[]}});
out.overdue=leaseOverdue(IN.running,%NOW%).map(j=>j.id);
// the triage queue's own stuck count, for the reconciliation check
out.tqStuck=tqStuckSummary(IN.triage);
process.stdout.write(JSON.stringify(out));
"""


def _helpers() -> str:
    lines = [
        line
        for line in JS.splitlines()
        if line.startswith(("function esc(", "function relTime(", "function untilTime("))
    ]
    return "\n".join(lines)


def _render(inputs):
    if not shutil.which("node"):
        raise unittest.SkipTest("node not available")
    # the triage block declares _tqData itself; the harness assigns it
    triage = _block("// ── triage queue: why each row is here", "// ── end triage queue")
    prog = (
        _HARNESS.replace("%NOW%", json.dumps(NOW))
        .replace("%HELPERS%", _helpers())
        .replace("%FLEET%", _block("// ── fleet model", "// ── end fleet model"))
        .replace("%OVERVIEW%", _block("// ── work-item overview", "// ── end work-item overview"))
        .replace("%CP%", _block("// ── control plane: loops", "// ── end control plane"))
        .replace("%TRIAGE%", triage)
        .replace("%STRIP%", _func("stripModel"))
        .replace("%INPUT%", json.dumps(inputs))
    )
    res = subprocess.run(["node", "-e", prog], capture_output=True, text=True, timeout=30)
    if res.returncode != 0:
        raise AssertionError(res.stderr)
    return json.loads(res.stdout)


def _inputs():
    triage = [
        {
            "id": "deliv-1",
            "repo": "mnemos",
            "head_branch": "hv/x-r1",
            "status": "needs-review",
            "triage": {"category": "owner_wait", "needs_human": True, "started_at": NOW - 600},
        },
        {
            "id": "deliv-2",
            "repo": "zoder",
            "head_branch": "hv/y",
            "status": "needs-review",
            "triage": {"category": "new", "needs_human": False, "started_at": NOW - 60},
        },
        {
            "id": "deliv-3",
            "repo": "zoder",
            "head_branch": "hv/z",
            "status": "failed",
            "triage": {"category": "failed", "needs_human": False, "started_at": NOW - 60},
        },
    ]
    questions = [
        {
            "id": "q1",
            "job_id": "review-child",
            "job": "review-child",
            "repo": "mnemos",
            "head_branch": "hv/x",
            "work_item": ["mnemos", "hv/x"],
            "question": "Rebase it by hand, or close?",
            "escalated": True,
            "human": "jperlow",
            "to": "jperlow",
            "deadline_at": NOW + 3600,
            "default_action": "close",
        },
        {
            "id": "q2",
            "job_id": "other",
            "repo": "mnemos",
            "head_branch": "hv/x",
            "question": "plain",
            "escalated": False,
        },
    ]
    agents = [
        {
            "urn": "urn:agent:zeroclaw:hydra:1",
            "kind": "zeroclaw",
            "host": "hydra",
            "model": "",
            "cost_tier": "A",
            "metadata": {"build_busy": "bitbake"},
        },
        {
            "urn": "urn:agent:zeroclaw:hydra:2",
            "kind": "zeroclaw",
            "host": "hydra",
            "model": "",
            "cost_tier": "A",
            "metadata": {},
        },
        {
            "urn": "urn:agent:opencode:studio:1",
            "kind": "opencode",
            "host": "studio",
            "model": "m3",
            "cost_tier": "B",
            "metadata": {},
        },
    ]
    hosts_feed = {
        "hosts": [
            {
                "host": "hydra",
                "stale": False,
                "age_s": 5,
                "volumes": [],
                "gpus": [],
                "gpus_runtime": [],
                "pools": [
                    {
                        "kind": "zeroclaw",
                        "model": "",
                        "tier": "A",
                        "count": 2,
                        "instances": [
                            {"urn": "urn:agent:zeroclaw:hydra:1", "build_busy": "bitbake", "disk_full": ""},
                            {"urn": "urn:agent:zeroclaw:hydra:2", "build_busy": "", "disk_full": ""},
                        ],
                    }
                ],
            }
        ],
        "agent_pools": [
            {"host": "studio", "kind": "opencode", "model": "m3", "tier": "B", "count": 1, "instances": []}
        ],
    }
    running = [
        {
            "id": "run-ok",
            "status": "running",
            "claimed_by": "urn:agent:zeroclaw:hydra:2",
            "claim_lease_expires_at": NOW + 60,
        },
        {
            "id": "run-late",
            "status": "running",
            "claimed_by": "urn:agent:zeroclaw:hydra:1",
            "claim_lease_expires_at": NOW - 5,
        },
    ]
    counts = {
        "merged_24h": 4,
        "merged_older": 9,
        "needs_you": 1,
        "stuck": 2,
        "closed": 0,
        "lane_b_hold": 0,
        "queued": 0,
        "authoring": 1,
        "fixing": 1,
        "reviewing": 2,
        "checking": 1,
        "waiting_for_review": 3,
        "ready_to_merge": 5,
        "other": 0,
    }
    ov = {
        "v": 1,
        "unit": "work_item",
        "complete": True,
        "incomplete": [],
        "counts": counts,
        "reasons": {"stuck": {"failed": 1, "stale_base": 1}},
        "reconcile": {"triage_stuck_items": 2, "stuck_outside_triage": 0},
    }
    return {
        "triage": triage,
        "questions": questions,
        "agents": agents,
        "hostsFeed": hosts_feed,
        "jobs": running,
        "running": running,
        "overview": ov,
    }


class DataContractTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.out = _render(_inputs())

    def test_question_attaches_by_work_item_and_escalation_wins(self):
        out = self.out
        self.assertEqual(out["who"][0], "you")  # escalated on a review child, the card is the delivery's
        self.assertIn("Rebase it by hand, or close?", out["qhtml"])
        self.assertIn("default: close", out["qhtml"])
        self.assertEqual(out["keys"], ["review-child", "b:mnemos\u0000hv/x", "r:mnemos\u0000hv/x"])
        self.assertEqual(out["root"], ["hv/x", "hv/x-rc", "hv/r1"])
        self.assertNotEqual(out["who"][1], "you")

    def test_hosts_pools_replace_the_agents_fetch(self):
        self.assertTrue(self.out["fleetSame"], self.out["fleet"])
        self.assertEqual(self.out["fleet"], [["hydra", 2, 2, "bitbake", 1]])
        self.assertEqual(self.out["other"], 1)
        self.assertIsNone(self.out["noPools"])

    def test_stuck_tile_reads_the_overview_in_work_items(self):
        stuck = self.out["strip"]["stuck"]
        self.assertEqual(stuck["value"], "2 stuck")
        self.assertEqual(stuck["level"], "warn")
        self.assertIn("1 need you", stuck["sub"])
        self.assertIn("6 in review pipeline", stuck["sub"])  # waiting 3 + reviewing 2 + checking 1
        partial = self.out["stripPartial"]["stuck"]
        self.assertEqual(partial["value"], "≥ 2 stuck")
        self.assertIn("partial: triage", partial["sub"])
        # without the overview the tile still derives from the triage rows (an older bus)
        self.assertEqual(self.out["stripNoOv"]["stuck"]["value"], f"{self.out['tqStuck']['stuck']} stuck")

    def test_stuck_matches_the_triage_queue_count_when_nothing_is_outside_it(self):
        # the server's reconcile block names the triage queue's own count; with no stuck item outside
        # the queue, the STUCK tile equals the queue's stuck chip
        self.assertEqual(self.out["tqStuck"]["stuck"], 2)
        self.assertEqual(self.out["strip"]["stuck"]["value"], f"{self.out['tqStuck']['stuck']} stuck")

    def test_partial_overview_shows_every_flow_count_as_a_lower_bound(self):
        # needs rebase included: a partial feed never renders a bare (healthy-looking) number
        self.assertTrue(all(str(s[1]).startswith("≥ ") for s in self.out["flowPartial"]), self.out["flowPartial"])
        self.assertEqual(dict((s[0], s[1]) for s in self.out["flowPartial"])["needs rebase"], "≥ 1")

    def test_flow_tile_flags_a_running_job_past_its_lease(self):
        self.assertEqual(self.out["overdue"], ["run-late"])
        flow = self.out["strip"]["flow"]
        self.assertEqual(flow["level"], "warn")
        self.assertIn("1 past lease", flow["sub"])

    def test_review_merge_flow_reads_the_overview(self):
        steps = {s[0]: (s[1], s[2]) for s in self.out["flow"]}
        self.assertEqual(steps["waiting for review"], ("3", "reviewer loop: live"))
        self.assertEqual(steps["reviewing"][0], "2")
        self.assertEqual(steps["verifying (tests, no model)"][0], "1")
        self.assertEqual(steps["ready to merge"], ("5", "merge train: dry_run"))
        self.assertEqual(steps["needs rebase"][0], "1")
        self.assertEqual(steps["merged 24 h"][0], "4")


class WiringTest(unittest.TestCase):
    def test_snapshot_asks_agents_only_without_host_pools(self):
        snap = _func("loadSnapshot")
        self.assertIn("opt('/v1/cp/overview')", snap)
        self.assertIn("cpOverview:r[23]||null", snap)
        # One agents request per cycle; skipped when the hosts feed carries the pools and the tab is not Fleet.
        self.assertIn("if(Array.isArray(pools)&&tab!=='fleet')return SNAP_SKIP;", snap)
        self.assertIn("get('/v1/agents?status=online')", snap)
        self.assertIn("fleetAgentsFromHosts(r[1])", snap)

    def test_overview_block_issues_no_requests_and_escapes_nothing_raw(self):
        block = _block("// ── work-item overview", "// ── end work-item overview")
        self.assertNotIn("api(", block)
        self.assertNotIn("innerHTML", block)


if __name__ == "__main__":
    unittest.main()
