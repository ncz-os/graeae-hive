"""Real fleet-ops sidecars must activate the doctor chain offline."""

import json
from pathlib import Path

from hive.core import fleet_zoder as fz
from hive.workers.doctor_models import chain_from_env

FIXTURE = Path(__file__).parent / "tests/fixtures/fleet_ops_20261101"


def test_real_fleet_activates_chain():
    chain = chain_from_env(env={fz.FLEET_CONFIG_ENV: str(FIXTURE / "config.fleet.toml")})
    assert chain is not None
    assert [r.id for r in chain.rungs] == [
        "cerberus-reviewer",
        "tydeus-reviewer",
        "tydeus-coder",
        "nvidia-eih",
        "nvidia-eih-glm",
        "minimax-m3",
        "deepseek-direct",
        "meta-muse",
    ]
    assert [r.mode for r in chain.rungs] == ["local"] * 3 + ["free"] * 3 + ["paid"] * 2
    assert chain.rung("meta-muse").api_key_env == "META_MUSE_API_KEY"
    assert chain.rung("nvidia-eih-glm").api_key_env == "NVIDIA_API_KEY"
    assert chain.rung("minimax-m3").api_key_env == "MINIMAX_API_KEY"
    assert chain.rung("deepseek-direct").api_key_env == "DEEPSEEK_API_KEY"
    assert chain.rung("cerberus-reviewer").base_url == "http://192.0.2.96:8080/v1"
    assert chain.rung("minimax-m3").quota_guard == "minimax"
    assert chain.rung("deepseek-direct").quota_guard == "deepseek_peak"


def test_real_roster_keeps_worker_and_contributor_gates():
    rows = fz.fleet_roster({fz.FLEET_CONFIG_ENV: str(FIXTURE / "config.fleet.toml")})
    assert rows
    rows = {r["id"]: r for r in rows}
    assert rows["codex-worker"]["kind"] == "codex"
    assert rows["codex-worker"]["flags"]["codex"]["gate"] == "review_queue.codex_gate"
    assert rows["meta-muse-contrib"]["flags"]["contributor_tier"]["repos"] == [
        "graeae-hive",
        "fleet-ops",
        "tokenomics",
        "ncz-screensavers",
        "zoder",
    ]
    assert "xiaomi-mimo" not in rows


def test_bad_sidecar_row_fails_closed_once(tmp_path, caplog):
    roles = json.loads((FIXTURE / "provider-role-map.json").read_text())
    roles["providers"][0]["model_id"] = ""
    bad = tmp_path / "roles.json"
    bad.write_text(json.dumps(roles))
    env = {fz.FLEET_CONFIG_ENV: str(FIXTURE / "config.fleet.toml"), "HIVE_ZODER_ROLE_MAP": str(bad)}
    fz.reset_warned()
    for _ in range(2):
        assert chain_from_env(env=env) is None
    assert len([r for r in caplog.records if r.levelname == "WARNING"]) == 1


def test_single_slot_local_is_never_taken():
    from hive.workers.doctor_models import ChainRung, ModelChain

    rung = ChainRung("local", "gpt-oss-20b", "http://192.0.2.1/v1", max_concurrent=1)
    chain = ModelChain([rung], reserve=1)
    chain._probe_rung = lambda _: (0, "0/1 busy")
    assert chain.capacity_skip(rung) is not None


def test_real_local_capacity_comes_from_validated_slots():
    from io import BytesIO

    def slots(request, **kwargs):
        return BytesIO(json.dumps([{"is_processing": False}] * 4).encode())

    chain = chain_from_env(env={fz.FLEET_CONFIG_ENV: str(FIXTURE / "config.fleet.toml")}, urlopen=slots)
    assert chain is not None
    rung = chain.rung("cerberus-reviewer")
    assert chain.capacity_skip(rung) is None
    assert rung.max_concurrent == 4
    for body in (b"[{}]", b"[]"):
        chain.invalidate()
        chain.probe.urlopen = lambda *args, body=body, **kwargs: BytesIO(body)
        assert chain.capacity_skip(rung).startswith("capacity unreadable")


def test_sidecar_paths_are_overridable(tmp_path):
    roles = tmp_path / "custom.json"
    roles.write_text((FIXTURE / "provider-role-map.json").read_text())
    routes = tmp_path / "custom.routes"
    routes.write_text("tydeus-coder=qwen38,cerberus-reviewer=cerberus-reviewer\n")
    chain = chain_from_env(
        env={
            fz.FLEET_CONFIG_ENV: str(FIXTURE / "config.fleet.toml"),
            "HIVE_ZODER_ROLE_MAP": str(roles),
            "HIVE_ZODER_REVIEWER_ROUTES": str(routes),
        }
    )
    assert chain is not None
    assert [r.id for r in chain.rungs] == ["tydeus-coder", "cerberus-reviewer", "meta-muse"]


def test_sidecar_bad_rows_are_not_silently_dropped(tmp_path, caplog):
    for index, field, value in [
        (0, "concurrency", True),
        (0, "concurrency", "broken"),
        (0, "family", []),
        (14, "family", "unknown"),
        (0, "roles", "review"),
        (0, "reserve", -1),
    ]:
        roles = json.loads((FIXTURE / "provider-role-map.json").read_text())
        roles["providers"][index][field] = value
        path = tmp_path / "roles.json"
        path.write_text(json.dumps(roles))
        fz.reset_warned()
        caplog.clear()
        env = {fz.FLEET_CONFIG_ENV: str(FIXTURE / "config.fleet.toml"), "HIVE_ZODER_ROLE_MAP": str(path)}
        assert chain_from_env(env=env) is None
        assert chain_from_env(env=env) is None
        assert len(caplog.records) == 1


def test_deployed_literal_keys_never_enter_rungs_or_logs(tmp_path, caplog):
    text = (FIXTURE / "config.fleet.toml").read_text()
    text = text.replace("__META_MUSE_API_KEY__", "test-only-fake-key-value")
    path = tmp_path / "config.fleet.toml"
    path.write_text(text)
    chain = chain_from_env(
        env={
            fz.FLEET_CONFIG_ENV: str(path),
            "HIVE_ZODER_ROLE_MAP": str(FIXTURE / "provider-role-map.json"),
            "HIVE_ZODER_REVIEWER_ROUTES": str(FIXTURE / "hive-worker-reviewer-routes"),
        }
    )
    assert chain is not None
    assert chain.rung("meta-muse").api_key_env == "META_MUSE_API_KEY"
    assert "test-only-fake-key-value" not in repr(chain.rungs) + caplog.text


def test_sidecar_cannot_disguise_family_or_paid_route(tmp_path):
    for index, field, value in [(0, "family", "openai"), (5, "cost_class", "free")]:
        roles = json.loads((FIXTURE / "provider-role-map.json").read_text())
        roles["providers"][index][field] = value
        path = tmp_path / "roles.json"
        path.write_text(json.dumps(roles))
        assert (
            chain_from_env(
                env={fz.FLEET_CONFIG_ENV: str(FIXTURE / "config.fleet.toml"), "HIVE_ZODER_ROLE_MAP": str(path)}
            )
            is None
        )
