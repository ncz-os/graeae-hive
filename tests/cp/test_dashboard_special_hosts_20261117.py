import json
import subprocess
from pathlib import Path

JS = (Path(__file__).resolve().parents[2] / "static/dashboard.js").read_text()


def run(expr):
    block = JS[JS.index("function hostKey") : JS.index("// ── work-item overview")]
    prelude = """
const esc=s=>String(s).replaceAll('<','&lt;');
const document={createElement:()=>({setAttribute(){},innerHTML:''})};
const loadBar=x=>String(x), hostEngines=()=>[], modelRuntimeLabel=()=>'', kindClass=()=>'';
"""
    return json.loads(
        subprocess.run(
            ["node", "-e", prelude + block + "\nconsole.log(JSON.stringify(" + expr + "));"],
            text=True,
            capture_output=True,
            check=True,
        ).stdout
    )


def card(sys, building=""):
    return run(
        "hostCard("
        + json.dumps(
            dict(
                host="argonas",
                sys=sys,
                health=dict(level="ok", reasons=[]),
                building=building,
                pools=[],
                jobs=[],
                total=0,
                busy=0,
            )
        )
        + ").innerHTML"
    )


def test_storage_card():
    data = dict(
        pools=[
            dict(
                name="datapool",
                health="ONLINE",
                size=12000000000000,
                alloc=3000000000000,
                free=9000000000000,
                used_pct=25,
                frag=4,
                scrub_age_days=23,
                scrub=dict(status="completed", errors=0),
                error_totals=dict(read=0, write=0, cksum=0),
            )
        ],
        alerts=[dict(level="crit", code="io_errors", text="checksum errors")],
        datasets=[dict(name="datapool/projects", used=1000, compressratio=1.29)],
        snapshot_count=226,
        arc=dict(size=33009937528, hit_ratio=97.9),
        nfs_clients=19,
        smb_clients=1,
        disks=[{}] * 8,
        disk_raw_bytes=12000000000000,
    )
    out = card(dict(metadata=dict(plugins=dict(storage=dict(ok=True, data=data)))), "marker ncz-test-activity")
    for text in [
        "STORAGE",
        "datapool",
        "ONLINE",
        "25%",
        "9.00 TB",
        "23 days",
        "226",
        "97.9",
        "NFS 19",
        "SMB 1",
        "8 disks",
        "1.29",
        "checksum errors",
    ]:
        assert text in out
    for text in ["model workers", "BUILDING", "IN USE", "no workers"]:
        assert text not in out
    assert "STORAGE" in card(dict(capabilities=["storage"]))


def test_special_cards_show_cpu_and_ram():
    plugins = dict(metadata=dict(plugins=dict(storage=dict(ok=True, data=dict(pools=[])))))
    out = card(dict(cpu_used_pct=12.5, ram_used_pct=61.0, cpu_threads=16, ram_gb=64, load_1min=1.25, uptime_sec=7200, **plugins))
    for text in [">cpu<", ">ram<", "12.5", "61", "16 threads", "ram 64 GB", "load 1.25", "up 2h"]:
        assert text in out
    work = dict(metadata=dict(plugins=dict(processes=dict(ok=True, data=dict(groups=[])))))
    assert ">cpu<" in card(dict(cpu_used_pct=3, ram_used_pct=40, **work))


def test_workstation_card():
    data = dict(
        groups=[
            dict(
                name="freebuff",
                label="FREEBUFF",
                kind="seat",
                expected=True,
                running=False,
                count=0,
                oldest_etime_s=0,
                cpu_pct=0,
                rss_mb=0,
            ),
            dict(
                name="claude",
                label="CLAUDE",
                kind="agent",
                running=True,
                count=2,
                oldest_etime_s=3600,
                cpu_pct=4,
                rss_mb=100,
                cwd_basenames=["repo"],
            ),
        ]
    )
    out = card(dict(metadata=dict(plugins=dict(processes=dict(ok=True, data=data)))))
    for text in ["STUDIO", "WORKSTATION", "lane-freebuff", "s-claimed", "sessions: 2", "repo", "100 MB"]:
        assert text in out
    assert "no workers" not in out


def test_marker_badge():
    for marker in ["marker ncz-test-activity abc", "marker hive-pool-lease-watch user", "hive-pool-lease-watch"]:
        out = card({}, marker)
        assert "IN USE" in out and "a person or test is using this host" in out
        assert "BUILDING" not in out
    assert "BUILDING" in card({}, "build-orchestrator pid=123")
    assert "PIPELINE" in card({}, "pipeline pid=123")


def test_offline_filter_and_toggle():
    expr = "buildFleetModel([{host:'old',kind:'zeroclaw',status:'offline'},{host:'live',kind:'zeroclaw',status:'online'}],[],[{host:'old',stale:true},{host:'live',stale:false}])"
    out = run(expr)
    assert [h["host"] for h in out["list"]] == ["live"]
    assert out["instances"] == 1
    out = run(expr[:-1] + ",true)")
    assert len(out["list"]) == 2 and out["instances"] == 2


def test_summary_prunes_expired_agents_using_bus_window():
    fleet = JS[JS.index("function hostKey") : JS.index("// ── work-item overview")]
    summary = JS[JS.index("function renderFleetSummary") : JS.index("// After the open tab rendered:")]
    prelude = """
const esc=String;
const box={children:[],appendChild(x){this.children.push(x)}};
const document={getElementById:()=>box};
const lsEl=(tag,cls,text)=>({text,children:[],setAttribute(){},appendChild(x){this.children.push(x)}});
const mnemosServersModel=()=>({visible:false}),_apiuLast=null;
const snap={hideOfflineAfterS:3600,hosts:[],agents:[
 {host:'live',kind:'zeroclaw',status:'online'},
 {host:'recent',kind:'zeroclaw',status:'offline',last_heartbeat:Date.now()/1000-120},
 {host:'expired',kind:'zeroclaw',status:'offline',last_heartbeat:Date.now()/1000-4000}]};
"""
    script = (
        prelude
        + fleet
        + summary
        + "\nrenderFleetSummary(snap); console.log(JSON.stringify(box.children[1].children.map(x=>x.text)));"
    )
    result = json.loads(subprocess.run(["node", "-e", script], text=True, capture_output=True, check=True).stdout)
    assert result[1] == "0/2 busy"


def test_storage_health_uses_pool_alerts():
    result = run("hostHealth({sys:{ram_used_pct:99,metadata:{plugins:{storage:{ok:true,data:{alerts:[]}}}}}})")
    assert result["level"] == "ok"
    result = run(
        "hostHealth({sys:{metadata:{plugins:{storage:{ok:true,data:{alerts:[{level:'crit',text:'disk failed'}]}}}}}})"
    )
    assert result["level"] == "crit" and result["reasons"] == ["disk failed"]


def test_cards_show_the_kernel():
    storage = dict(metadata=dict(plugins=dict(storage=dict(ok=True, data=dict(pools=[])))))
    assert "kernel 6.18.52-production+truenas" in card(dict(kernel="6.18.52-production+truenas", **storage))
    assert "kernel 7.3.4-t2-ncz" in card(dict(kernel="7.3.4-t2-ncz", cpu_used_pct=5, ram_used_pct=5))


def test_cards_show_the_distro_and_kernel():
    storage = dict(metadata=dict(plugins=dict(storage=dict(ok=True, data=dict(pools=[])))))
    out = card(dict(distro="TrueNAS SCALE 25.04", kernel="6.12.105-production+truenas", **storage))
    assert "TrueNAS SCALE 25.04" in out and "kernel 6.12.105-production+truenas" in out
    out2 = card(dict(distro="Debian GNU/Linux forky/sid", kernel="7.3.4-t2-ncz", cpu_used_pct=5, ram_used_pct=5))
    assert "Debian GNU/Linux forky/sid" in out2 and "kernel 7.3.4-t2-ncz" in out2
