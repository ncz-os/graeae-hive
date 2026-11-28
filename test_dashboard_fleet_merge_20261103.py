"""Merged Fleet view (operator 2026-11-03).

The Worker Pool cards, Online agents table, GPU Status table and Fleet Hosts
table repeated the same host facts four times. They are now ONE card per host
built by ``buildFleetModel()`` in static/dashboard.js from a single shared
snapshot (``loadSnapshot()``), with the two tables kept as drill-downs and a
five-tile status strip on top. The pure functions run under node (skipped when
node is absent); the markup and fetch-sharing contracts are checked as text.
"""

import json
import re
import shutil
import subprocess
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
JS = (HERE / "static" / "dashboard.js").read_text(encoding="utf-8")
CSS = (HERE / "static" / "dashboard.css").read_text(encoding="utf-8")
HTML = (HERE / "dashboard.html").read_text(encoding="utf-8")
START = "// ── fleet model"
END = "// ── end fleet model"


def _func_source(src: str, name: str) -> str:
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


def _run(expr: str, **inputs):
    if not shutil.which("node"):
        raise unittest.SkipTest("node not available")
    esc = next(line for line in JS.splitlines() if line.startswith("function esc("))
    section = JS[JS.index(START) : JS.index(END)]
    script = (
        "'use strict';\n"
        + esc
        + "\n"
        + section
        + "\n"
        + "const INPUT="
        + json.dumps(inputs)
        + ";\n"
        + "process.stdout.write(JSON.stringify("
        + expr
        + "));\n"
    )
    res = subprocess.run(["node", "-e", script], capture_output=True, text=True, timeout=30)
    if res.returncode != 0:
        raise AssertionError(res.stderr)
    return json.loads(res.stdout)


def _agent(kind, host, n, **kw):
    a = {
        "urn": f"urn:agent:{kind}:{host}:{n}",
        "kind": kind,
        "host": host,
        "model": kw.get("model", ""),
        "cost_tier": kw.get("tier", "A"),
        "metadata": kw.get("metadata", {}),
    }
    return a


def _host(name, **kw):
    h = {
        "host": name,
        "stale": False,
        "age_s": 5.0,
        "volumes": [],
        "gpus": [],
        "gpus_runtime": [],
        "has_npu": False,
        "capabilities": [],
        "cpu_used_pct": 10.0,
        "ram_used_pct": 20.0,
    }
    h.update(kw)
    return h


class FleetModel(unittest.TestCase):
    def test_one_record_per_host_merged_case_insensitively(self):
        agents = [
            _agent("zeroclaw", "ULTRA", 0, model="deepseek-flash"),
            _agent("zeroclaw", "ULTRA", 1, model="deepseek-flash"),
            _agent("doctor", "ULTRA", 0),
            _agent("human", "dashboard-browser", 1),
        ]
        jobs = [{"id": "j1", "kind": "code-edit", "claimed_by": "urn:agent:zeroclaw:ULTRA:0"}]
        hosts = [_host("ultra", gpus_runtime=[{"vendor": "nvidia", "name": "RTX 6000", "util_pct": 50.0}])]
        m = _run("buildFleetModel(INPUT.agents,INPUT.jobs,INPUT.hosts)", agents=agents, jobs=jobs, hosts=hosts)
        self.assertEqual(len(m["list"]), 1, "agents 'ULTRA' and watcher 'ultra' are the same host")
        h = m["list"][0]
        self.assertEqual((h["total"], h["busy"]), (2, 1))
        self.assertEqual([j["id"] for j in h["jobs"]], ["j1"])
        self.assertIsNotNone(h["sys"])
        pools = {(p["kind"], p["count"]) for p in h["pools"]}
        self.assertEqual(pools, {("zeroclaw", 2), ("doctor", 1)})
        # an agent on a host no watcher/worker knows goes to 'other', never a phantom card
        self.assertEqual([(p["kind"], p["host"]) for p in m["other"]], [("human", "dashboard-browser")])
        self.assertFalse(m["degraded"])
        self.assertEqual((m["pools"], m["instances"]), (3, 4))

    def test_build_gate_and_degraded_fallback(self):
        agents = [_agent("zeroclaw", "hydra", 0, metadata={"build_busy": "pipeline x"}), _agent("zeroclaw", "hydra", 1)]
        m = _run("buildFleetModel(INPUT.agents,[],[])", agents=agents)
        self.assertEqual(m["list"][0]["building"], "pipeline x")
        # /v1/agents unavailable → hosts derived from the running claims, flagged degraded
        jobs = [{"id": "j", "kind": "k", "claimed_by": "urn:agent:zeroclaw:achilles:0"}]
        m = _run("buildFleetModel(null,INPUT.jobs,[])", jobs=jobs)
        self.assertTrue(m["degraded"])
        self.assertEqual([(h["host"], h["busy"]) for h in m["list"]], [("achilles", 1)])

    def test_hostile_host_keys_do_not_pollute(self):
        agents = [_agent("zeroclaw", "__proto__", 0), _agent("zeroclaw", "constructor", 0)]
        m = _run("buildFleetModel(INPUT.agents,[],[])", agents=agents)
        self.assertEqual(sorted(h["host"] for h in m["list"]), ["__proto__", "constructor"])

    def test_health_levels(self):
        cases = {
            "ok": _host("a"),
            "warn": _host("b", cpu_used_pct=97.0),
            "warn-disk": _host("c", volumes=[{"mount": "/", "free_gb": 7.0, "total_gb": 100, "used_pct": 93}]),
            "crit": _host("d", volumes=[{"mount": "/srv", "free_gb": 2.0, "total_gb": 100, "used_pct": 98}]),
            "crit-ram": _host("e", ram_used_pct=96.0),
            "crit-gpu": _host("f", gpus_runtime=[{"vendor": "amd", "name": "W7900", "util_pct": 1, "temp_c": 91}]),
            "stale": _host("g", stale=True, age_s=900.0),
            "sysmount-ignored": _host(
                "h", volumes=[{"mount": "/boot/efi", "free_gb": 0.5, "total_gb": 1, "used_pct": 50}]
            ),
        }
        got = {k: _run("hostHealth({sys:INPUT.h,total:1})", h=v) for k, v in cases.items()}
        self.assertEqual(got["ok"]["level"], "ok")
        self.assertEqual(got["warn"]["level"], "warn")
        self.assertEqual(got["warn-disk"]["level"], "warn")
        self.assertEqual(got["crit"]["level"], "crit")
        self.assertIn("/srv 2.0 GB free", got["crit"]["reasons"])
        self.assertEqual(got["crit-ram"]["level"], "crit")
        self.assertEqual(got["crit-gpu"]["level"], "crit")
        self.assertEqual(got["stale"]["level"], "stale")
        self.assertEqual(got["sysmount-ignored"]["level"], "ok", "/boot/efi is 1 GB by design, never an alarm")
        self.assertEqual(_run("hostHealth({sys:null,total:0})")["level"], "unknown")

    def test_accelerator_chips_gpu_and_npu_escaped(self):
        h = _host(
            "x",
            has_npu=True,
            capabilities=["npu", "xdna"],
            gpus_runtime=[
                {
                    "vendor": "nvidia",
                    "name": "NVIDIA RTX <6000> Ada Generation",
                    "util_pct": 92.0,
                    "mem_used_mib": 44000,
                    "mem_total_mib": 49140,
                    "temp_c": 78.0,
                },
                {"vendor": "amd", "name": "Radeon 780M", "util_pct": None, "unified_memory": True},
            ],
        )
        html = _run("accelChips(INPUT.h)", h=h)
        self.assertEqual(html.count('class="acc-chip"'), 3, "two GPUs + one NPU chip")
        self.assertIn("&lt;6000&gt;", html)
        self.assertNotIn("<6000>", html)
        self.assertIn(">NVIDIA<", html)
        self.assertIn("92%", html)
        self.assertIn("43/48G", html)
        self.assertIn("78°", html)
        self.assertIn("acc-hot", html)  # 92% util reads hot
        self.assertIn(">NPU<", html)
        self.assertIn("XDNA", html)
        self.assertIn("APU shared memory", html)
        # static spec fallback when no runtime rows
        html = _run("accelChips(INPUT.h)", h=_host("y", gpus=[{"vendor": "apple", "name": "Apple M3 Max"}]))
        self.assertEqual(html.count('class="acc-chip"'), 1)
        self.assertIn("APPLE", html)

    def test_chips_wrap_and_are_never_clipped(self):
        rule = re.search(r"\.wc-accel\{([^}]*)\}", CSS)
        self.assertIsNotNone(rule)
        self.assertIn("flex-wrap:wrap", rule.group(1))
        chip = re.search(r"\.acc-chip\{([^}]*)\}", CSS).group(1)
        self.assertNotIn("text-overflow", chip)
        self.assertNotIn("nowrap", chip)
        self.assertNotIn("overflow:hidden", chip)
        self.assertIn("max-width:100%", chip)


class FleetMarkup(unittest.TestCase):
    def test_four_panels_became_one_fleet_panel_with_drilldowns(self):
        self.assertIn('id="fleet-panel"', HTML)
        self.assertIn('id="workers-grid"', HTML)
        self.assertNotIn('id="agent-tbl"', HTML, "Online agents table merged into host cards")
        self.assertNotIn('id="realwork-panel"', HTML, "dead panel (nothing rendered it) removed")
        self.assertNotIn('id="gpu-panel"', HTML)
        self.assertNotIn('id="hosts-panel"', HTML)
        # both tables survive as drill-downs INSIDE the fleet panel
        # 2026-11-12: the Fleet & spend tab; the MNEMOS servers panel follows the fleet panel
        fleet = HTML[HTML.index('id="fleet-panel"') : HTML.index('id="mns-panel"')]
        self.assertIn('<details class="drill" id="gpu-details">', fleet)
        self.assertIn('id="gpu-tbl"', fleet)
        self.assertIn('<details class="drill" id="hosts-details">', fleet)
        self.assertIn('id="hosts-tbl"', fleet)

    def test_status_strip_then_triage_above_the_fleet(self):
        for tid in ("st-flow", "st-queue", "st-workers", "st-stuck", "st-hosts"):
            self.assertIn(f'id="{tid}"', HTML)
        self.assertLess(HTML.index('id="status-strip"'), HTML.index('id="failed-panel"'))
        self.assertLess(HTML.index('id="failed-panel"'), HTML.index('id="fleet-panel"'))
        self.assertLess(HTML.index('id="fleet-panel"'), HTML.index('id="jobs-tbl"'))
        # 2026-11-12 (tabs): costs and worker scores joined the Fleet & spend tab; schedules and the live
        # event stream are the collapsed secondary sections at the bottom of the Jobs tab
        fleet_tab = HTML[HTML.index('id="tab-fleet"') : HTML.index('id="tab-jobs"')]
        for tid in ("cost-tbl", "wstats-tbl"):
            self.assertIn(tid, fleet_tab)
        jobs_tab = HTML[HTML.index('id="tab-jobs"') : HTML.index("<!-- Job Detail Modal -->")]
        self.assertLess(
            jobs_tab.index('id="jobs-tbl"'),
            jobs_tab.index('<details class="drill panel full-width" id="sched-details">'),
        )
        self.assertIn('id="sched-tbl"', jobs_tab[jobs_tab.index('id="sched-details"') :])
        self.assertIn('id="events"', jobs_tab[jobs_tab.index('id="events-details"') :])

    def test_host_card_keeps_build_badge_and_adds_health_gauges_accelerators(self):
        card = _func_source(JS, "hostCard")
        for s in (
            "wc-build-badge",
            "PIPELINE",
            "BUILDING",
            "not claiming",
            "wc-health",
            "wc-gauges",
            "accelChips(s)",
            "wc-jobchip",
            'data-job="${esc(j.id)}"',
            "wc-more",
        ):
            self.assertIn(s, card)
        # unhealthy hosts sort first, then building, then busiest
        fleet = _func_source(JS, "refreshFleet")
        self.assertIn(
            "(rank[b.health.level]-rank[a.health.level])||(!!b.building-!!a.building)||(b.busy-a.busy)", fleet
        )

    def test_stuck_tile_counts_dead_failed_review(self):
        strip = _func_source(JS, "stripModel")
        self.assertIn("nDL+nF+nNR", strip)
        self.assertIn("'crit':(nF+nNR)?'warn':'ok'", strip)
        self.assertIn("queue not draining with idle workers", strip)


class SharedFetch(unittest.TestCase):
    def test_each_endpoint_fetched_once_per_cycle(self):
        snap = _func_source(JS, "loadSnapshot")
        paths = re.findall(r"(?:get|opt)\('(/v1/[^']+)'\)", snap)
        self.assertEqual(len(paths), len(set(paths)), f"duplicate fetch in loadSnapshot: {paths}")
        self.assertEqual(sum(p.startswith("/v1/agents") for p in paths), 1)
        self.assertEqual(sum(p.startswith("/v1/hosts") for p in paths), 1)
        # 2026-11-04: /v1/hive/status joined the snapshot (the doctor card used to fetch it on its
        # own) and the optional control-plane feeds are asked through opt() (404 remembered).
        self.assertEqual(sum(p == "/v1/hive/status" for p in paths), 1)
        optional = re.findall(r"opt\('(/v1/[^']+)'\)", snap)
        # the fifth feed, /v1/cp/decisions, joined for the Control plane panel
        # (HIVE_DASHBOARD_CP_PANEL; test_dashboard_cp_panel_20261104), and the
        # sixth, /v1/mnemos/servers, for the MNEMOS servers panel (2026-11-05).
        # seventh, /v1/work-items, for the work-item completions ledger (2026-11-06); eighth,
        # /v1/cp/overview, the work-item board numbers (2026-11-07); ninth,
        # /v1/cp/upstream, the Upstream PRs panel (INBOX 26 part 1, 2026-11-08).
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
        self.assertEqual(len(paths), 25)

    def test_panels_render_from_the_snapshot_not_their_own_requests(self):
        for fn in (
            "refreshFleet",
            "refreshJobs",
            "refreshResults",
            "refreshFailed",
            "refreshCosts",
            "refreshWorkers",
            "refreshSchedules",
            "renderStatusStrip",
            "refreshControlLoops",
            "refreshMergePass",
            "renderTriage",
        ):
            self.assertNotIn("api(", _func_source(JS, fn), f"{fn} issues its own request")
        # the drill-down tables read the shared hosts list and fetch only without one
        for fn in ("refreshGPU", "refreshHosts"):
            src = _func_source(JS, fn)
            self.assertIn("_snapHosts", src)
            self.assertIn("if(!Array.isArray(hosts))", src)
        ra = _func_source(JS, "refreshAll")
        self.assertIn("await loadSnapshot()", ra)
        self.assertIn("_snapHosts=snap.hosts", ra)
        self.assertNotIn("api(", ra)

    def test_refresh_cadence_unchanged(self):
        self.assertIn("setInterval(refreshAll, 15000)", JS)
        self.assertIn("scheduleRefresh()", JS)


class ThemeAndKeyboard(unittest.TestCase):
    def test_light_and_dark_tokens(self):
        self.assertIn("--bg:#0d1117", CSS)
        self.assertIn("@media (prefers-color-scheme: light)", CSS)
        self.assertIn(':root[data-theme="light"]', CSS)
        self.assertIn('data-theme="auto"', HTML)
        self.assertIn("function toggleTheme", JS)
        self.assertIn('id="theme-toggle"', HTML)

    def test_building_card_is_still_amber(self):
        rule = re.search(r"\.worker-card\.building\{([^}]*)\}", CSS).group(1)
        self.assertIn("#d29922", rule)

    def test_cards_focusable_and_enter_activates(self):
        self.assertIn("card.tabIndex=0", _func_source(JS, "renderTriage"))
        self.assertIn("card.tabIndex=0", _func_source(JS, "refreshRawResults"))  # raw list (2026-11-06)
        self.assertIn("r.className='row-clickable';r.tabIndex=0;", JS)
        self.assertIn(":focus-visible{outline:2px solid var(--accent)", CSS)
        self.assertIn("e.key==='Escape'", JS)
        # 2026-11-09: the chip carries the kind colour class after "wc-jobchip" (test_dashboard_kind_colors_20261109)
        self.assertIn('<button type="button" class="wc-jobchip', JS)

    def test_js_parses(self):
        if not shutil.which("node"):
            raise unittest.SkipTest("node not available")
        res = subprocess.run(["node", "--check", str(HERE / "static" / "dashboard.js")], capture_output=True, text=True)
        self.assertEqual(res.returncode, 0, res.stderr)


if __name__ == "__main__":
    unittest.main()
