"""hive.engine.bus_gate: the bus accepts a review only with a valid envelope (dry_run counts, enforce refuses)."""

from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from hive.engine import bus_gate
from hive.engine import envelope as env_mod

KEY = b"b" * 32
HEAD = "c" * 40


def _child(signed=True, model="muse-spark-1.3-contributor", head=HEAD, key=KEY):
    env = env_mod.new_envelope(
        job_id="j",
        repo="r",
        host="hydra",
        command="review",
        key_id=env_mod.key_id_for(key),
    )
    env["head_sha"] = head
    env_mod.set_section(env, "verdict", {"verdict": "approve", "model": model})
    env_mod.set_outcome(env, "done")
    if signed:
        env_mod.attach_hmac(env, key)
    return {"reviewer": {"verdict": "approve", "model": model}, "review_envelope": env}


VERDICT = {"verdict": "approve", "head": HEAD}
FAMILIES = {"muse-spark-1.3-contributor": "meta", "deepseek-flash": "deepseek"}


def test_off_is_a_no_op(tmp_path):
    child = _child(signed=False)
    assert (
        bus_gate.screen(
            VERDICT,
            child,
            env={"HIVE_ENGINE_GATE": "off"},
            keys={},
            stats_path=tmp_path / "s.json",
        )
        == VERDICT
    )
    assert bus_gate.CHECK_FIELD not in child and not (tmp_path / "s.json").exists()
    assert bus_gate.mode({"HIVE_ENGINE_GATE": "bogus"}) == "off"
    assert bus_gate.mode({}) == "off"


def test_dry_run_keeps_the_verdict_and_counts(tmp_path):
    stats = tmp_path / "s.json"
    env = {"HIVE_ENGINE_GATE": "dry_run"}
    keys = {"hydra": KEY}
    good = _child()
    assert bus_gate.screen(VERDICT, good, delivered_head=HEAD, keys=keys, env=env, stats_path=stats) == VERDICT
    assert good[bus_gate.CHECK_FIELD]["valid"] is True and good[bus_gate.CHECK_FIELD]["mode"] == "dry_run"
    unsigned = {"reviewer": {"verdict": "approve", "model": "m"}}
    assert bus_gate.screen(VERDICT, unsigned, delivered_head=HEAD, keys=keys, env=env, stats_path=stats) == VERDICT
    assert unsigned[bus_gate.CHECK_FIELD] == {
        **unsigned[bus_gate.CHECK_FIELD],
        "signed": False,
        "valid": False,
        "reason": "no_envelope",
    }
    tampered = _child()
    tampered["review_envelope"]["sections"]["verdict"]["verdict"] = "request_changes"
    assert bus_gate.screen(VERDICT, tampered, delivered_head=HEAD, keys=keys, env=env, stats_path=stats) == VERDICT
    assert tampered[bus_gate.CHECK_FIELD]["signed"] and not tampered[bus_gate.CHECK_FIELD]["valid"]
    counts = json.loads(stats.read_text())
    assert (
        counts["seen"] == 3
        and counts["signed"] == 2
        and counts["valid"] == 1
        and counts["unsigned"] == 1
        and counts["invalid"] == 1
    )
    assert counts["by_host"] == {"hydra": 2, "(none)": 1}
    assert counts["by_reason"]["no_envelope"] == 1 and counts["by_reason"]["ok"] == 1


def test_enforce_refuses_unsigned_invalid_wrong_head_and_same_family(tmp_path):
    env = {"HIVE_ENGINE_GATE": "enforce"}
    keys = {"hydra": KEY}
    stats = tmp_path / "s.json"
    fam = FAMILIES.get
    assert (
        bus_gate.screen(
            VERDICT,
            _child(),
            delivered_head=HEAD,
            author_family="deepseek",
            family_of=fam,
            keys=keys,
            env=env,
            stats_path=stats,
        )
        == VERDICT
    )
    assert (
        bus_gate.screen(
            VERDICT,
            {"reviewer": {}},
            delivered_head=HEAD,
            keys=keys,
            env=env,
            stats_path=stats,
        )
        is None
    )
    assert (
        bus_gate.screen(
            VERDICT,
            _child(signed=False),
            delivered_head=HEAD,
            keys=keys,
            env=env,
            stats_path=stats,
        )
        is None
    )
    assert (
        bus_gate.screen(
            VERDICT,
            _child(key=b"x" * 32),
            delivered_head=HEAD,
            keys=keys,
            env=env,
            stats_path=stats,
        )
        is None
    )
    assert (
        bus_gate.screen(
            VERDICT,
            _child(head="d" * 40),
            delivered_head=HEAD,
            keys=keys,
            env=env,
            stats_path=stats,
        )
        is None
    )
    same = _child(model="deepseek-flash")
    assert (
        bus_gate.screen(
            VERDICT,
            same,
            delivered_head=HEAD,
            author_family="deepseek",
            family_of=fam,
            keys=keys,
            env=env,
            stats_path=stats,
        )
        is None
    )
    assert same[bus_gate.CHECK_FIELD]["family_ok"] is False
    unknown_family = _child(model="mystery-model")
    assert (
        bus_gate.screen(
            VERDICT,
            unknown_family,
            delivered_head=HEAD,
            author_family="deepseek",
            family_of=fam,
            keys=keys,
            env=env,
            stats_path=stats,
        )
        is None
    )
    unknown_host = _child()
    unknown_host["review_envelope"]["host"] = "nowhere"
    assert (
        bus_gate.screen(
            VERDICT,
            unknown_host,
            delivered_head=HEAD,
            keys=keys,
            env=env,
            stats_path=stats,
        )
        is None
    )
    assert unknown_host[bus_gate.CHECK_FIELD]["reason"] == "key_unknown"
    assert json.loads(stats.read_text())["seen"] == 8


def test_check_reports_the_model(tmp_path):
    answer = bus_gate.check(_child(), keys={"hydra": KEY}, delivered_head=HEAD)
    assert answer["valid"] and answer["model"] == "muse-spark-1.3-contributor" and answer["family_ok"] is None
    nameless = _child(model="")
    assert bus_gate.check(nameless, keys={"hydra": KEY})["reason"] == "verdict names no model"


def test_keys_come_from_the_keys_dir_when_not_given(tmp_path):
    kd = tmp_path / "keys"
    kd.mkdir()
    (kd / "hydra.key").write_bytes(KEY)
    (kd / "hydra.key").chmod(0o600)
    env = {
        "HIVE_ENGINE_GATE": "enforce",
        "HIVE_ENGINE_KEYS_DIR": str(kd),
        "HIVE_ENGINE_GATE_STATS": str(tmp_path / "s.json"),
    }
    assert bus_gate.screen(VERDICT, _child(), delivered_head=HEAD, env=env) == VERDICT
    assert json.loads((tmp_path / "s.json").read_text())["valid"] == 1


def test_record_survives_a_corrupt_stats_file(tmp_path):
    stats = tmp_path / "s.json"
    stats.write_text("{not json")
    bus_gate.record({"signed": True, "valid": True, "reason": "ok", "host": "h"}, stats_path=stats)
    assert json.loads(stats.read_text())["seen"] == 1


def test_record_survives_a_stats_file_of_the_wrong_shape(tmp_path):
    for bad in (
        "[]",
        "0",
        '"x"',
        '{"seen": "many", "by_host": []}',
        '{"by_reason": {"ok": "oops"}, "by_host": {"h": null}}',
    ):
        stats = tmp_path / "s.json"
        stats.write_text(bad)
        bus_gate.record(
            {"signed": True, "valid": True, "reason": "ok", "host": "h"},
            stats_path=stats,
        )
        out = json.loads(stats.read_text())
        assert out["seen"] == 1 and out["by_host"] == {"h": 1}


def test_a_raising_family_lookup_is_invalid_not_an_exception(tmp_path):
    def boom(_name):
        raise LookupError("no table")

    answer = bus_gate.check(
        _child(),
        keys={"hydra": KEY},
        delivered_head=HEAD,
        author_family="deepseek",
        family_of=boom,
    )
    assert answer["valid"] is False and answer["family_ok"] is False and "no table" in answer["family_error"]
    env = {"HIVE_ENGINE_GATE": "enforce"}
    assert (
        bus_gate.screen(
            VERDICT,
            _child(),
            delivered_head=HEAD,
            author_family="deepseek",
            family_of=boom,
            keys={"hydra": KEY},
            env=env,
            stats_path=tmp_path / "s.json",
        )
        is None
    )


def test_head_binding_applies_to_approvals_only(tmp_path):
    """A request_changes of another commit is a real verdict; only an approve must cover the judged head."""
    env = {"HIVE_ENGINE_GATE": "enforce"}
    keys = {"hydra": KEY}
    other = "d" * 40
    changes = _child()
    changes["review_envelope"]["head_sha"] = other
    changes["review_envelope"]["sections"]["verdict"]["verdict"] = "request_changes"
    env_mod.attach_hmac(changes["review_envelope"], KEY)
    rc_verdict = {"verdict": "request_changes", "head": other}
    assert (
        bus_gate.screen(rc_verdict, changes, delivered_head=HEAD, keys=keys, env=env, stats_path=tmp_path / "s.json")
        == rc_verdict
    )
    chk = changes[bus_gate.CHECK_FIELD]
    assert (
        chk["valid"] and chk["head_bound"] is False and chk["envelope_head"] == other and chk["expected_head"] == HEAD
    )
    approve = _child(head=other)
    assert (
        bus_gate.screen(VERDICT, approve, delivered_head=HEAD, keys=keys, env=env, stats_path=tmp_path / "s.json")
        is None
    )
    chk = approve[bus_gate.CHECK_FIELD]
    assert chk["head_bound"] is True and chk["envelope_head"] == other and "head_sha" in chk["reason"]


def test_check_never_raises_on_malformed_sections():
    for sections in ("prose", ["x"], {"verdict": "approve"}, {"verdict": ["approve"]}, {"verdict": {"verdict": 7}}):
        child = _child()
        child["review_envelope"]["sections"] = sections
        answer = bus_gate.check(child, keys={"hydra": KEY}, delivered_head=HEAD)
        # an unreadable verdict word is not a known non-approve: the head stays bound
        assert answer["valid"] is False and answer["head_bound"] is True
    assert (
        bus_gate._envelope_verdict_word(None) == ""
        and bus_gate._envelope_verdict_word({"sections": {"verdict": {"verdict": " Approve "}}}) == "approve"
    )


def test_head_bound_is_recorded_only_when_a_binding_is_enforced():
    keys = {"hydra": KEY}

    def bound(word, delivered):
        child = _child()
        child["review_envelope"]["sections"]["verdict"]["verdict"] = word
        env_mod.attach_hmac(child["review_envelope"], KEY)
        return bus_gate.check(child, keys=keys, delivered_head=delivered)["head_bound"]

    assert bound("approve", HEAD) is True
    assert bound("approved", HEAD) is True  # not a known non-approve word
    assert bound("request_changes", HEAD) is False
    assert bound("comment", HEAD) is False
    assert bound("approve", "") is False  # nothing to bind to
    assert bound("approve", None) is False


def test_an_unsigned_verdict_cannot_unbind_the_head(tmp_path):
    """The signed word is request_changes for another head, the unsigned child says approve: refused, not passed."""
    other = "d" * 40
    child = _child(head=other)
    child["review_envelope"]["sections"]["verdict"]["verdict"] = "request_changes"
    env_mod.attach_hmac(child["review_envelope"], KEY)
    out = bus_gate.screen(
        dict(VERDICT),
        child,
        delivered_head=HEAD,
        keys={"hydra": KEY},
        env={"HIVE_ENGINE_GATE": "enforce"},
        stats_path=tmp_path / "s.json",
    )
    assert out is None
    assert "differs from the reported verdict" in child[bus_gate.CHECK_FIELD]["reason"]
