"""Merge lanes: table, merge-pass.toml loader, retarget decision, dry-run report."""

from __future__ import annotations

import importlib.util
import json
import sqlite3
import sys
from pathlib import Path

import pytest

from hive.cp import merge_lanes as ml
from hive.cp.lifecycle import create_schema as create_lifecycle_schema

HERE = Path(__file__).parent
FIXTURES = HERE / "fixtures"
TOML = FIXTURES / "merge-pass.toml"
FROZEN = FIXTURES / "merge_ready_frozen.json"
PROTOTYPE = HERE.parent.parent / "docs" / "control-plane" / "prototype" / "disposition.py.txt"

sys.path.insert(0, str(HERE))
import disposition_double as double  # noqa: E402  (test double for hive.cp.disposition)


@pytest.fixture
def lanes():
    return ml.load_lanes_toml(TOML)


@pytest.fixture
def frozen_rows():
    return json.loads(FROZEN.read_text())["rows"]


@pytest.fixture
def db():
    connection = sqlite3.connect(":memory:")
    create_lifecycle_schema(connection)
    ml.create_schema(connection)
    return connection


def _row(job_id="j1", repo="worker", base="deploy/hive-canonical-20261029", merged=None, **extra):
    row = {
        "id": job_id,
        "repo": repo,
        "head_branch": f"hv/{job_id}",
        "base_branch": base,
        "submitter": "submitter-a",
        "base_merged_into_target": merged,
        "age_min": 90,
    }
    row.update(extra)
    return row


# ---- schema -------------------------------------------------------------------


def test_schema_creates_merge_lanes_table_additively_and_idempotently():
    connection = sqlite3.connect(":memory:")
    ml.create_schema(connection)
    ml.create_schema(connection)
    tables = {r[0] for r in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert "merge_lanes" in tables
    columns = {r[1]: r for r in connection.execute("PRAGMA table_info(merge_lanes)")}
    assert {
        "name",
        "project",
        "repo",
        "target",
        "targets_json",
        "aliases_json",
        "kind",
        "apply",
        "build_hosts_json",
        "repo_class",
        "repo_owner",
        "updated_at",
    } <= set(columns)
    # every column except the key is nullable
    for name, info in columns.items():
        if name != "name":
            assert info[3] == 0, f"{name} must be nullable"


def test_bus_sqlite_schema_includes_merge_lanes():
    from hive.persistence import sqlite as sqlite_backend

    assert "merge_lanes" in sqlite_backend.CONTROL_PLANE_DDL + sqlite_backend.MERGE_LANES_DDL


# ---- loader -------------------------------------------------------------------


def test_loader_reads_every_lane_with_target_targets_kind_apply_and_build_hosts(lanes):
    assert set(lanes) == {"kernel", "worker", "installer", "graeae-hive"}
    kernel = lanes["kernel"]
    assert kernel.project == "kernel"
    assert kernel.repo == "example/linux-kernel"
    assert kernel.target == "main"
    assert kernel.targets == ("main", "release/6.12", "release/6.12-*")
    assert kernel.kind == "kernel"
    assert kernel.apply is False
    assert kernel.build_hosts == ("kernel-builder",)
    assert kernel.repo_class == "kernel"
    assert kernel.repo_owner == "kernel-owner"
    worker = lanes["worker"]
    assert worker.target == "deploy/hive-canonical-20261029"
    assert worker.targets == ("deploy/hive-canonical-20261029",)
    assert worker.aliases == ("deploy/integrate-*",)
    assert worker.apply is True
    assert lanes["graeae-hive"].repo_owner == "operator"
    assert lanes["graeae-hive"].build_hosts == ("general-builder", "arm-builder")


def test_lane_accepts_exact_names_and_trailing_star_globs_only(lanes):
    kernel = lanes["kernel"]
    assert kernel.is_target("main")
    assert kernel.is_target("release/6.12")
    assert kernel.is_target("release/6.12-rt")
    assert not kernel.is_target("release/6.6")
    assert not kernel.is_target("release/6.12x"), "a trailing-* glob is a prefix match on the text before the star"
    assert not kernel.is_target("main-old")
    assert not kernel.is_target("")
    worker = lanes["worker"]
    assert worker.is_alias("deploy/integrate-20261017")
    assert not worker.is_alias("deploy/hive-canonical-20261029")
    assert not worker.is_target("deploy/integrate-20261017")


@pytest.mark.parametrize(
    ("section", "message"),
    [
        ('[repos.a]\ntarget = "main"\ntargets = ["main"]\n', "either target or targets"),
        ('[repos.a]\nkind = "pytest"\n', "either target or targets"),
        ("[repos.a]\ntargets = []\n", "at least one"),
        ('[repos.a]\ntarget = "main"\naliases = ["re*lease"]\n', "trailing"),
        ('[repos.a]\ntarget = "main"\napply = "yes"\n', "apply must be a boolean"),
        ('[repos.a]\ntarget = "main"\nbuild_hosts = "host"\n', "build_hosts must be a list"),
        ("[repos.a]\ntarget = 3\n", "target must be a string"),
        ("[other]\nx = 1\n", r"no \[repos\.<name>\] sections"),
        ('[repos.a]\ntargets = ["main", ""]\n', "non-empty strings"),
        ('[repos.a]\ntarget = "main"\nbuild_hosts = ["h", 3]\n', "non-empty strings"),
        ('[repos.a]\ntarget = "rel/*"\n', "exact name"),
        ('[repos.a]\ntarget = "main"\nkind = 7\n', "kind must be a string"),
        ('[repos.a]\ntarget = "main"\nclass = "firmware"\n', "class must be one of"),
        ('[repos.a]\ntarget = "main"\nowner = ["x"]\n', "owner must be a string"),
        ("[repos]\na = 1\n", r"\[repos\.a\] must be a table"),
    ],
)
def test_loader_rejects_malformed_tables(section, message):
    with pytest.raises(ValueError, match=message):
        ml.load_lanes_toml_text(section)


def test_loader_defaults_apply_to_false_when_absent_and_keeps_apply_for_kernel_and_image():
    text = (
        '[repos.plain]\ntarget = "main"\nkind = "pytest"\n'
        '[repos.k]\ntarget = "main"\nkind = "kernel"\napply = true\n'
        '[repos.img]\ntarget = "main"\nkind = "image"\napply = true\n'
        '[repos.custom]\ntarget = "main"\nkind = "make"\nclass = "image"\napply = true\n'
    )
    lanes = ml.load_lanes_toml_text(text)
    assert lanes["plain"].apply is False
    assert lanes["plain"].repo_class == "normal"
    # operator 2026-11-07: the class no longer forces apply off
    assert lanes["k"].apply is True and lanes["k"].repo_class == "kernel"
    assert lanes["img"].apply is True and lanes["img"].repo_class == "image"
    assert lanes["custom"].apply is True and lanes["custom"].repo_class == "image"
    assert ml.forced_apply_false(lanes) == []


# ---- sync to the table ---------------------------------------------------------


def test_mode_comes_from_the_argument_then_the_env_and_defaults_to_dry_run(monkeypatch):
    monkeypatch.delenv("HIVE_MERGE_LANES_MODE", raising=False)
    assert ml.resolve_mode() == "dry_run"
    monkeypatch.setenv("HIVE_MERGE_LANES_MODE", "live")
    assert ml.resolve_mode() == "live"
    assert ml.resolve_mode("dry_run") == "dry_run"
    monkeypatch.setenv("HIVE_MERGE_LANES_MODE", "sideways")
    with pytest.raises(ValueError, match="HIVE_MERGE_LANES_MODE"):
        ml.resolve_mode()


def test_sync_dry_run_plans_without_writing_and_live_upserts(db, lanes, monkeypatch):
    monkeypatch.delenv("HIVE_MERGE_LANES_MODE", raising=False)
    plan = ml.sync_lanes(db, lanes)
    assert plan["mode"] == "dry_run" and plan["written"] is False
    assert sorted(plan["insert"]) == ["graeae-hive", "installer", "kernel", "worker"]
    assert db.execute("SELECT count(*) FROM merge_lanes").fetchone()[0] == 0

    plan = ml.sync_lanes(db, lanes, mode="live")
    assert plan["written"] is True
    assert db.execute("SELECT count(*) FROM merge_lanes").fetchone()[0] == 4
    stored = ml.load_lanes(db)
    assert stored == lanes

    again = ml.sync_lanes(db, lanes, mode="live")
    assert again["insert"] == [] and again["update"] == []
    assert sorted(again["unchanged"]) == ["graeae-hive", "installer", "kernel", "worker"]


def test_sync_never_flips_a_stored_apply_false_lane_to_true(db, lanes):
    ml.sync_lanes(db, lanes, mode="live")
    flipped = dict(lanes)
    flipped["installer"] = ml.replace_lane(lanes["installer"], apply=True, kind="shell-v2")
    plan = ml.sync_lanes(db, flipped, mode="live")
    assert plan["apply_flip_refused"] == ["installer"]
    assert plan["update"] == ["installer"]
    row = db.execute("SELECT apply, kind FROM merge_lanes WHERE name='installer'").fetchone()
    assert row == (0, "shell-v2"), "other columns update; apply stays 0"
    # the reverse direction (true -> false) is always allowed
    off = dict(lanes)
    off["worker"] = ml.replace_lane(lanes["worker"], apply=False)
    plan = ml.sync_lanes(db, off, mode="live")
    assert plan["apply_flip_refused"] == []
    assert db.execute("SELECT apply FROM merge_lanes WHERE name='worker'").fetchone() == (0,)


# ---- retarget decision -----------------------------------------------------


def test_base_that_is_a_merged_ancestor_is_retargeted_to_the_lane_target(lanes):
    d = ml.decide_retarget(_row(repo="installer", base="develop", merged=True), lanes, engine=double)
    assert d.outcome == "retarget"
    assert d.rule == "ancestor"
    assert d.action == "retarget_to_configured_branch"
    assert d.tier == "automatic"
    assert d.target == "main"
    assert d.question is None and d.human is None
    assert "apply=false" in d.reason and "needs_approval" in d.reason


def test_base_on_an_older_long_lived_line_is_retargeted_by_the_alias_rule(lanes):
    d = ml.decide_retarget(_row(base="deploy/integrate-20261017", merged=None), lanes, engine=double)
    assert d.outcome == "retarget" and d.rule == "alias"
    assert d.target == "deploy/hive-canonical-20261029"
    assert d.tier == "automatic"
    assert "merge after retarget: automatic" in d.reason


def test_diverged_base_asks_exactly_one_named_question_to_the_submitter(lanes):
    for merged, rule in ((False, "diverged"), (None, "unknown_history")):
        d = ml.decide_retarget(_row(base="feature/old-line", merged=merged), lanes, engine=double)
        assert d.outcome == "ask" and d.rule == rule
        assert d.action == "ask_human" and d.tier == "needs_approval"
        assert d.human == "submitter-a"
        assert d.question and "j1" in d.question and "feature/old-line" in d.question
        assert "deploy/hive-canonical-20261029" in d.question
        assert d.target is None


def test_repo_without_a_lane_asks_the_repo_owner(lanes):
    d = ml.decide_retarget(_row(repo="fleet-ops", base="main", repo_owner="fleet-ops-owner"), lanes, engine=double)
    assert d.outcome == "ask" and d.rule == "repo_not_configured"
    assert d.lane is None and d.target is None
    assert d.human == "fleet-ops-owner"
    assert "merge-pass.toml" in d.question
    anonymous = ml.decide_retarget(_row(repo="fleet-ops", base="main"), lanes, engine=double)
    assert anonymous.human == "operator"


def test_base_already_on_target_merges_and_apply_false_lanes_need_approval(lanes):
    auto = ml.decide_retarget(_row(repo="graeae-hive", base="deploy/integrate-20261017"), lanes, engine=double)
    assert auto.outcome == "merge" and auto.rule == "base_is_target"
    assert auto.action == "merge" and auto.tier == "automatic"
    gated = ml.decide_retarget(_row(repo="installer", base="main"), lanes, engine=double)
    assert gated.outcome == "merge" and gated.tier == "needs_approval"
    assert "apply=false" in gated.reason
    kernel = ml.decide_retarget(_row(repo="kernel", base="release/6.12-rt"), lanes, engine=double)
    assert kernel.outcome == "merge" and kernel.tier == "needs_approval"


def test_retarget_decision_never_touches_lane_apply(lanes):
    before = {name: lane.apply for name, lane in lanes.items()}
    for base in ("release/6.6", "main", "nowhere"):
        ml.decide_retarget(_row(repo="kernel", base=base, merged=True), lanes, engine=double)
    assert {name: lane.apply for name, lane in lanes.items()} == before


# ---- the dry-run report over the nine frozen rows -------------------------------


def _load_prototype_engine():
    name = "cp_prototype_disposition"
    spec = importlib.util.spec_from_loader(name, loader=None)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module  # dataclasses resolve string annotations through sys.modules
    exec(compile(PROTOTYPE.read_text(), str(PROTOTYPE), "exec"), module.__dict__)
    return module


@pytest.mark.parametrize("engine_name", ["double", "prototype"])
def test_dry_run_report_over_frozen_rows_yields_eight_retargets_and_one_question(lanes, frozen_rows, engine_name):
    engine = double if engine_name == "double" else _load_prototype_engine()
    report = ml.dry_run_report(frozen_rows, lanes, engine=engine)
    assert report["dry_run"] is True
    assert report["counts"] == {"rows": 9, "retargeted": 8, "questions": 1, "merge_pending": 0}
    assert report["by_rule"] == {"ancestor": 6, "alias": 2, "repo_not_configured": 1}
    by_id = {d["job_id"]: d for d in report["decisions"]}
    assert {k: by_id[k]["outcome"] for k in ("k1", "k2", "k3", "k4", "k5")} == dict.fromkeys(
        ("k1", "k2", "k3", "k4", "k5"), "retarget"
    )
    assert all(by_id[k]["target"] == "main" for k in ("k1", "k2", "k3", "k4", "k5"))
    assert all("needs_approval" in by_id[k]["reason"] for k in ("k1", "k2", "k3", "k4", "k5"))
    assert by_id["w1"]["rule"] == "alias" and by_id["w1"]["target"] == "deploy/hive-canonical-20261029"
    assert by_id["inst1"]["rule"] == "ancestor" and by_id["inst1"]["target"] == "main"
    assert by_id["fo1"]["outcome"] == "ask" and by_id["fo1"]["human"] == "fleet-ops-owner"
    questions = [d for d in report["decisions"] if d["outcome"] == "ask"]
    assert len(questions) == 1 and questions[0]["question"]


def test_formatted_report_prints_the_reasoning_for_every_row(lanes, frozen_rows, capsys):
    report = ml.dry_run_report(frozen_rows, lanes, engine=double)
    text = ml.format_report(report)
    print(text)
    out = capsys.readouterr().out
    for row in frozen_rows:
        assert row["id"] in out
    assert "rule=ancestor" in out and "rule=alias" in out and "rule=repo_not_configured" in out
    assert "retargeted=8" in out and "questions=1" in out
    assert "dry_run" in out


def test_report_row_input_accepts_job_id_and_base_aliases(lanes):
    rows = [{"job_id": "x", "repo": "worker", "base": "deploy/hive-canonical-20261029"}]
    report = ml.dry_run_report(rows, lanes, engine=double)
    assert report["decisions"][0]["job_id"] == "x" and report["decisions"][0]["outcome"] == "merge"
    with pytest.raises(ValueError, match="repo"):
        ml.dry_run_report([{"id": "y", "base_branch": "main"}], lanes, engine=double)


# ---- decisions + lifecycle writes --------------------------------------------------


def test_record_decisions_writes_replayable_rows_tagged_with_the_mode(db, lanes, frozen_rows):
    report = ml.dry_run_report(frozen_rows, lanes, engine=double)
    written = ml.record_decisions(db, report)
    assert written == 9
    rows = db.execute(
        "SELECT job_id, loop, rule, action, tier, mode, inputs_json, outcome_json FROM decisions"
    ).fetchall()
    assert len(rows) == 9
    by_job = {r[0]: r for r in rows}
    assert by_job["k1"][1] == "merge_train" and by_job["k1"][2] == "retarget:ancestor"
    assert by_job["k1"][3] == "retarget_to_configured_branch" and by_job["k1"][5] == "dry_run"
    assert json.loads(by_job["k1"][6])["base_branch"] == "release/6.6"
    assert json.loads(by_job["k1"][7])["target"] == "main"
    assert by_job["fo1"][3] == "ask_human" and json.loads(by_job["fo1"][7])["human"] == "fleet-ops-owner"


def test_apply_retargets_dry_run_changes_nothing_and_live_sets_lifecycle_target_branch(db, lanes, frozen_rows):
    for row in frozen_rows:
        db.execute(
            "INSERT INTO lifecycle (job_id, state, target_branch) VALUES (?, 'merge_ready', ?)",
            (row["id"], row["base_branch"]),
        )
    ml.sync_lanes(db, lanes, mode="live")
    report = ml.dry_run_report(frozen_rows, lanes, engine=double)

    dry = ml.apply_retargets(db, report, mode="dry_run")
    assert dry == {"mode": "dry_run", "written": False, "retargeted": [], "skipped": []}
    assert {r[0] for r in db.execute("SELECT target_branch FROM lifecycle")} == {
        "release/6.6",
        "main",
        "deploy/integrate-20261017",
        "develop",
    }

    live = ml.apply_retargets(db, report, mode="live")
    assert live["written"] is True and sorted(live["retargeted"]) == ["inst1", "k1", "k2", "k3", "k4", "k5", "w1", "w2"]
    assert live["skipped"] == ["fo1"]
    targets = dict(db.execute("SELECT job_id, target_branch FROM lifecycle"))
    assert all(targets[k] == "main" for k in ("k1", "k2", "k3", "k4", "k5", "inst1"))
    assert targets["w1"] == targets["w2"] == "deploy/hive-canonical-20261029"
    assert targets["fo1"] == "main", "a question leaves the row alone"
    # the apply gate is not a retarget side effect
    assert dict(db.execute("SELECT name, apply FROM merge_lanes")) == {
        "kernel": 0,
        "worker": 1,
        "installer": 0,
        "graeae-hive": 1,
    }


def test_apply_retargets_live_only_touches_existing_lifecycle_rows(db, lanes, frozen_rows):
    report = ml.dry_run_report(frozen_rows, lanes, engine=double)
    live = ml.apply_retargets(db, report, mode="live")
    assert live["retargeted"] == []
    assert sorted(live["skipped"]) == sorted(r["id"] for r in frozen_rows)
    assert db.execute("SELECT count(*) FROM lifecycle").fetchone()[0] == 0


# ---- command line --------------------------------------------------------------


def test_cli_prints_the_dry_run_report_and_writes_nothing(tmp_path, capsys, monkeypatch):
    monkeypatch.delenv("HIVE_MERGE_LANES_MODE", raising=False)
    monkeypatch.setattr(ml, "_default_engine", lambda name=None: double)
    db_path = tmp_path / "bus.db"
    code = ml.main(["--toml", str(TOML), "--rows", str(FROZEN), "--db", str(db_path)])
    out = capsys.readouterr().out
    assert code == 0
    assert "retargeted=8" in out and "questions=1" in out
    connection = sqlite3.connect(db_path)
    assert connection.execute("SELECT count(*) FROM merge_lanes").fetchone()[0] == 0
    assert connection.execute("SELECT count(*) FROM decisions").fetchone()[0] == 9
    assert {r[0] for r in connection.execute("SELECT mode FROM decisions")} == {"dry_run"}


def test_default_engine_is_the_control_plane_disposition_module(monkeypatch):
    sentinel = object()
    monkeypatch.setitem(sys.modules, "hive.cp.disposition", sentinel)
    assert ml._default_engine() is sentinel
    with pytest.raises(RuntimeError, match="not importable"):
        ml._default_engine("hive.cp.no_such_engine")


def test_cli_engine_option_names_the_disposition_module(capsys, monkeypatch):
    monkeypatch.delenv("HIVE_MERGE_LANES_MODE", raising=False)
    code = ml.main(["--toml", str(TOML), "--rows", str(FROZEN), "--engine", "disposition_double"])
    assert code == 0
    assert "retargeted=8 questions=1" in capsys.readouterr().out


def test_cli_accepts_a_bare_json_list_and_prints_no_forced_line_without_kernel_lanes(tmp_path, capsys):
    toml = tmp_path / "lanes.toml"
    toml.write_text('[repos.worker]\ntarget = "deploy/hive-canonical-20261029"\nkind = "pytest"\napply = true\n')
    rows = tmp_path / "rows.json"
    rows.write_text(json.dumps([{"id": "w9", "repo": "worker", "base_branch": "deploy/hive-canonical-20261029"}]))
    assert ml.main(["--toml", str(toml), "--rows", str(rows), "--engine", "disposition_double"]) == 0
    out = capsys.readouterr().out
    assert "merge_pending=1" in out and "apply forced off" not in out
    rows.write_text(json.dumps({"rows": "not a list"}))
    with pytest.raises(ValueError, match="rows file"):
        ml.main(["--toml", str(toml), "--rows", str(rows), "--engine", "disposition_double"])


def test_glob_only_lane_loads_and_never_retargets_onto_a_pattern():
    lanes = ml.load_lanes_toml_text(
        '[repos.meta]\ntargets = ["feat/sky1-*", "kb/sky1-*"]\nkind = "command"\napply = false\n'
    )
    lane = lanes["meta"]
    assert lane.is_target("feat/sky1-20261101") and not lane.is_target("main")
    row = _row(repo="meta", base="develop", merged=True)
    d = ml.decide_retarget(row, lanes, engine=double)
    assert d.outcome == "ask" and d.rule == "no_exact_target" and d.target is None
    merge = ml.decide_retarget(_row(repo="meta", base="kb/sky1-1"), lanes, engine=double)
    assert merge.outcome == "merge"
