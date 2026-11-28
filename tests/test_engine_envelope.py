"""hive.engine.envelope: the signed envelope contract and key custody (REVIEW-ENGINE phase 2)."""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from hive.engine import envelope as env_mod
from hive.engine.outcomes import OUTCOMES


def _key(tmp_path, name="host.key", data=b"k" * 32, mode=0o600):
    path = tmp_path / name
    path.write_bytes(data)
    path.chmod(mode)
    return path


def _signed(key, **over):
    env = env_mod.new_envelope(
        job_id="j1",
        repo="r",
        host="h1",
        command="review",
        key_id=env_mod.key_id_for(key),
    )
    env["head_sha"] = "a" * 40
    env_mod.set_section(
        env, "verdict", {"verdict": "approve", "model": "muse-spark-1.3-contributor"}
    )
    env_mod.set_outcome(env, "done", "ok")
    env.update(over)
    return env_mod.attach_hmac(env, key)


class TestKeys:
    def test_ensure_host_key_creates_0600_32_bytes_and_never_overwrites(self, tmp_path):
        path, key_id = env_mod.ensure_host_key(tmp_path / "d" / "host.key")
        assert path.exists() and len(path.read_bytes()) == 32
        assert (path.stat().st_mode & 0o777) == 0o600
        again, key_id2 = env_mod.ensure_host_key(path)
        assert again == path and key_id2 == key_id

    def test_custody_rules(self, tmp_path):
        env_mod.load_key(_key(tmp_path))
        with pytest.raises(env_mod.KeyError_, match="0600"):
            env_mod.load_key(_key(tmp_path, "loose.key", mode=0o644))
        with pytest.raises(env_mod.KeyError_, match="32 bytes"):
            env_mod.load_key(_key(tmp_path, "short.key", data=b"x" * 8))
        link = tmp_path / "link.key"
        link.symlink_to(tmp_path / "host.key")
        with pytest.raises(env_mod.KeyError_, match="symlink"):
            env_mod.load_key(link)
        with pytest.raises(env_mod.KeyError_, match="cannot stat"):
            env_mod.load_key(tmp_path / "absent.key")

    def test_key_id_is_not_the_key_and_is_stable(self):
        assert env_mod.key_id_for(b"a" * 32) == env_mod.key_id_for(b"a" * 32)
        assert env_mod.key_id_for(b"a" * 32) != env_mod.key_id_for(b"b" * 32)
        assert len(env_mod.key_id_for(b"a" * 32)) == 16

    def test_keys_dir_skips_files_that_fail_custody(self, tmp_path):
        _key(tmp_path, "h1.key")
        _key(tmp_path, "h2.key", mode=0o644)
        (tmp_path / "notes.txt").write_text("x")
        keys = env_mod.load_keys_dir(tmp_path)
        assert set(keys) == {"h1"}
        assert env_mod.load_keys_dir(tmp_path / "missing") == {}

    def test_default_key_path_honours_env(self, tmp_path):
        assert (
            env_mod.default_key_path({"HIVE_ENGINE_KEY_FILE": str(tmp_path / "k")})
            == tmp_path / "k"
        )
        assert env_mod.default_key_path({}) == Path(
            os.path.expanduser(env_mod.DEFAULT_KEY_FILE)
        )


class TestEnvelope:
    def test_sign_validate_roundtrip(self):
        key = b"s" * 32
        env = _signed(key)
        env_mod.validate(env, key)
        env_mod.validate(json.loads(json.dumps(env)), key)  # survives a JSON round trip

    def test_canonical_payload_blanks_the_hmac_and_sorts(self):
        key = b"s" * 32
        env = _signed(key)
        payload = json.loads(env_mod.canonical_payload(env))
        assert payload["review_result"]["hmac"] == ""
        assert env_mod.canonical_payload(env) == env_mod.canonical_payload(
            dict(reversed(list(env.items())))
        )

    def test_tamper_is_detected(self):
        key = b"s" * 32
        env = _signed(key)
        env["sections"]["verdict"]["verdict"] = "request_changes"
        with pytest.raises(env_mod.EnvelopeError, match="HMAC"):
            env_mod.validate(env, key)

    def test_wrong_key_and_key_id(self):
        env = _signed(b"s" * 32)
        with pytest.raises(env_mod.EnvelopeError, match="key_id"):
            env_mod.validate(env, b"t" * 32)

    def test_head_binding(self):
        key = b"s" * 32
        env = _signed(key)
        env_mod.validate(env, key, expect_head="a" * 40)
        env_mod.validate(env, key, expect_head="a" * 12)
        with pytest.raises(env_mod.EnvelopeError, match="head_sha"):
            env_mod.validate(env, key, expect_head="b" * 40)

    def test_shape_errors(self):
        key = b"s" * 32
        with pytest.raises(env_mod.EnvelopeError, match="must be a dict"):
            env_mod.check_shape("nope")
        env = _signed(key)
        del env["sections"]
        with pytest.raises(env_mod.EnvelopeError, match="missing required"):
            env_mod.check_shape(env)
        env = _signed(key)
        env["schema_version"] = "hive-review/v0"
        with pytest.raises(env_mod.EnvelopeError, match="schema_version"):
            env_mod.check_shape(env)
        env = _signed(key)
        env["outcome"] = {"code": "made_up"}
        with pytest.raises(env_mod.EnvelopeError, match="outcome"):
            env_mod.check_shape(env)

    def test_set_outcome_refuses_unknown_codes(self):
        env = env_mod.new_envelope(
            job_id="j", repo="r", host="h", command="c", key_id=""
        )
        with pytest.raises(env_mod.EnvelopeError):
            env_mod.set_outcome(env, "nope")
        for code in OUTCOMES:
            env_mod.set_outcome(env, code)

    def test_fail_section_then_set_section_clears_the_failure(self):
        env = env_mod.new_envelope(
            job_id="j", repo="r", host="h", command="c", key_id=""
        )
        env_mod.fail_section(env, "diff", "boom")
        assert env["failed_sections"] == ["diff"]
        env_mod.set_section(env, "diff", {"ok": 1})
        assert env["failed_sections"] == []
        assert env["section_meta"]["diff"]["status"] == "ok"


class TestVerifyWithKeys:
    def test_answers(self):
        key = b"s" * 32
        env = _signed(key)
        ok = env_mod.verify_with_keys(env, {"h1": key})
        assert (
            ok["signed"]
            and ok["valid"]
            and ok["reason"] == "ok"
            and ok["outcome"] == "done"
        )
        unknown = env_mod.verify_with_keys(env, {"other": key})
        assert (
            unknown["signed"]
            and not unknown["valid"]
            and unknown["reason"] == "key_unknown"
        )
        bad = env_mod.verify_with_keys(env, {"h1": b"t" * 32})
        assert bad["signed"] and not bad["valid"]
        none = env_mod.verify_with_keys(None, {"h1": key})
        assert not none["signed"] and none["reason"] == "no_envelope"
        unsigned = _signed(key)
        unsigned["review_result"]["hmac"] = ""
        shape = env_mod.verify_with_keys(unsigned, {"h1": key})
        assert not shape["signed"] and shape["reason"].startswith("bad_shape")


class TestKeyCreationHardening:
    """Muse review 2026-11-11: a symlink at the key path is never followed, a race converges."""

    def test_a_dangling_symlink_at_the_key_path_is_refused(self, tmp_path):
        link = tmp_path / "host.key"
        link.symlink_to(tmp_path / "elsewhere.key")
        with pytest.raises(env_mod.KeyError_, match="symlink"):
            env_mod.ensure_host_key(link)
        assert not (tmp_path / "elsewhere.key").exists()

    def test_a_concurrent_first_boot_converges_on_one_key(self, tmp_path, monkeypatch):
        path = tmp_path / "host.key"
        real_open = os.open

        def racing_open(p, flags, mode=0o777):
            # someone else created the key between exists() and open()
            path.write_bytes(b"r" * 32)
            path.chmod(0o600)
            return real_open(p, flags, mode)

        monkeypatch.setattr(os, "open", racing_open)
        got, key_id = env_mod.ensure_host_key(path)
        assert got == path and key_id == env_mod.key_id_for(b"r" * 32)

    def test_a_pre_existing_parent_directory_keeps_its_mode(self, tmp_path):
        parent = tmp_path / "shared"
        parent.mkdir()
        parent.chmod(0o755)
        env_mod.ensure_host_key(parent / "host.key")
        assert (parent.stat().st_mode & 0o777) == 0o755
        fresh = tmp_path / "new" / "dir"
        env_mod.ensure_host_key(fresh / "host.key")
        assert (fresh.stat().st_mode & 0o777) == 0o700


class TestHeadBinding:
    def test_short_prefixes_never_bind(self):
        key = b"s" * 32
        env = _signed(key)
        env_mod.validate(env, key, expect_head="a" * 7)
        with pytest.raises(env_mod.EnvelopeError, match="head_sha"):
            env_mod.validate(env, key, expect_head="a")
        with pytest.raises(env_mod.EnvelopeError, match="head_sha"):
            env_mod.validate(env, key, expect_head="aaaaaa")
        assert env_mod.same_head("a" * 40, "a" * 12) and env_mod.same_head(
            "a" * 12, "a" * 40
        )
        assert not env_mod.same_head("a" * 40, "a" * 6) and not env_mod.same_head(
            "", "a" * 40
        )
        assert not env_mod.same_head("a" * 40, "b" * 40)

    def test_a_race_loser_waits_for_the_winner_to_finish_writing(
        self, tmp_path, monkeypatch
    ):
        path = tmp_path / "host.key"
        real_open = os.open
        reads = {"n": 0}
        real_load = env_mod.load_key

        def racing_open(p, flags, mode=0o777):
            path.write_bytes(
                b""
            )  # the winner has created the file but not written it yet
            path.chmod(0o600)
            return real_open(p, flags, mode)

        def slow_load(p):
            reads["n"] += 1
            if reads["n"] == 2:
                path.write_bytes(b"w" * 32)  # the winner finishes
            return real_load(p)

        monkeypatch.setattr(os, "open", racing_open)
        monkeypatch.setattr(env_mod, "load_key", slow_load)
        _, key_id = env_mod.ensure_host_key(path)
        assert key_id == env_mod.key_id_for(b"w" * 32) and reads["n"] >= 2
