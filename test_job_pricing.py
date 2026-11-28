import json
import sqlite3

import pytest

from hive.core.job_pricing import JobCost, estimate_job_cost
from scripts.recompute_job_costs import CUTOFF, main


@pytest.mark.parametrize(
    ("provider", "model", "expected"),
    [
        ("custom.coder", "qwen38", JobCost(0, "local_marginal_zero")),
        ("custom.reviewer", "cerberus-reviewer", JobCost(0, "local_marginal_zero")),
        ("custom.reviewer", "cerberus-narrator", JobCost(0, "local_marginal_zero")),
        ("custom.reviewer", "gpt-oss-20b", JobCost(0, "local_marginal_zero")),
        ("custom.tydeus_reviewer", "tydeus-reviewer", JobCost(0, "local_marginal_zero")),
        ("zoder.coder", "arete-27b", JobCost(0, "local_marginal_zero")),
        ("zoder.reviewer.backup", "nemotron35", JobCost(0, "registry")),
        ("local", "qwen38", JobCost(0, "local_marginal_zero")),
        ("zoder", "local/qwen38", JobCost(0, "local_marginal_zero")),
        ("zoder", "qwen38", JobCost(0, "local_marginal_zero")),
        ("custom.minimax", "MiniMax-M3", JobCost(0, "plan_marginal_zero")),
        ("custom.alibaba_plan_qwen3_8_flash", "qwen3.8-flash", JobCost(0, "plan_marginal_zero")),
        ("custom.mimo_pro", "mimo-v2.6-pro", JobCost(0, "plan_marginal_zero")),
        ("custom.reviewer", "missing-model", JobCost(None, "unknown_model_rate")),
        ("custom.deepseek", "missing-model", JobCost(None, "unknown_model_rate")),
        ("third-party", "qwen38", JobCost(None, "unknown_provider")),
        ("custom.unconfigured", "qwen38", JobCost(None, "unknown_provider")),
    ],
)
def test_claimed_provider_routes(provider, model, expected):
    assert estimate_job_cost(provider, model, 10_000, 100) == expected


def test_cumulative_local_usage_keeps_zero_marginal_cost():
    assert estimate_job_cost("custom.coder", "qwen38", 916_823_938, 3_587_134) == JobCost(
        0, "local_marginal_zero", suspect_tokens=True
    )


@pytest.mark.parametrize(
    ("provider", "model", "cache_field", "expected"),
    [
        ("custom.muse_contrib", "muse-spark-1.3-contributor", "cache_hit", 0.251),
        ("custom.deepseek", "deepseek-flash", "prompt_cache_hit_tokens", 0.3515),
        ("custom.deepseek", "deepseek-v4-flash", "tokens_cached", 0.3515),
    ],
)
def test_registry_cached_input(provider, model, cache_field, expected):
    assert estimate_job_cost(provider, model, 1_000_000, 1_000_000, {cache_field: 500_000}) == JobCost(
        expected, "registry"
    )


@pytest.mark.parametrize(
    ("result", "usd"),
    [
        ({"total_cost": 0, "cost_usd": 2}, 0),
        ({"total_cost": -1, "cost_usd": "0.042"}, 0.042),
        ({"total_cost": "NaN", "cost_usd": 1}, 1),
    ],
)
def test_reported_cost_wins_even_with_suspect_tokens(result, usd):
    assert estimate_job_cost("custom.deepseek", "deepseek-flash", 80_000_000, 0, result) == JobCost(
        usd, "reported_cost", suspect_tokens=True
    )


def test_unknown_custom_route_uses_reported_cost_without_registry_pricing():
    cost = estimate_job_cost("custom.arcee", "missing-model", None, None, {"total_cost": 0.3})
    assert cost == JobCost(0.3, "reported_cost", registry_priced=False)
    assert cost.evidence() == {
        "source": "reported_cost",
        "suspect_tokens": False,
        "registry_priced": False,
    }


def test_unknown_local_custom_route_keeps_zero_despite_reported_cost():
    assert estimate_job_cost("custom.coder", "qwen38", None, None, {"total_cost": 1.5}) == JobCost(
        0, "local_marginal_zero"
    )


@pytest.mark.parametrize(
    ("provider", "model", "result", "source"),
    [
        ("custom.coder", "qwen38", {"total_cost": 1.5}, "local_marginal_zero"),
        ("custom.minimax", "MiniMax-M3", {"cost_usd": 3.2}, "plan_marginal_zero"),
    ],
)
def test_reported_cost_does_not_override_zero_marginal_routes(provider, model, result, source):
    assert estimate_job_cost(provider, model, 1000, 100, result) == JobCost(0, source)


@pytest.mark.parametrize(
    ("tokens_in", "tokens_out", "result"),
    [(50_000_001, 0, {}), (0, 50_000_001, {}), (50, 10, {"tokens_cached": 51}), (-1, 0, {})],
)
def test_suspect_usage_has_no_estimate(tokens_in, tokens_out, result):
    assert estimate_job_cost("custom.deepseek", "deepseek-flash", tokens_in, tokens_out, result) == JobCost(
        None, "suspect_tokens", suspect_tokens=True
    )


def test_backfill_preview_apply_and_rerun(tmp_path, capsys):
    db_path = tmp_path / "jobs.sqlite"
    db = sqlite3.connect(db_path)
    db.execute(
        "CREATE TABLE jobs (id TEXT PRIMARY KEY, started_at REAL, claimed_provider TEXT, claimed_model TEXT,"
        " tokens_in INTEGER, tokens_out INTEGER, result TEXT, estimated_cost_usd REAL)"
    )
    db.executemany(
        "INSERT INTO jobs VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        [
            ("old", CUTOFF - 1, "custom.coder", "qwen38", 500, 100, None, 10.0),
            ("local", CUTOFF, "custom.coder", "qwen38", 916_823_938, 3_587_134, '{"summary":"keep"}', 934.76),
            ("metered", CUTOFF + 1, "custom.deepseek", "deepseek-flash", None, None, '{"total_cost":0.25}', None),
            ("unknown", CUTOFF + 1, "custom.reviewer", "unknown", 1, 1, None, 1.0),
            ("direct", CUTOFF + 1, "deepseek-direct", "deepseek-flash", 1000, 100, '{"summary":"keep"}', 4.0),
            ("idle", CUTOFF + 1, None, None, None, None, None, None),
        ],
    )
    db.commit()

    def rows():
        return {r[0]: r[1:] for r in db.execute("SELECT id, estimated_cost_usd, result FROM jobs")}

    original = rows()
    args = ["--sqlite", str(db_path)]
    main(args)
    preview = capsys.readouterr().out
    assert "Dry run | jobs touched 3 | total before $935.760000 | total after $0.250000" in preview
    assert "local: cost 934.76 -> 0.0" in preview
    assert "direct: cost" not in preview
    assert rows() == original
    main([*args, "--apply"])
    assert "Applied | jobs touched 3 | total before $935.760000 | total after $0.250000" in capsys.readouterr().out
    updated = rows()
    assert updated["old"] == original["old"]
    assert updated["direct"] == original["direct"]
    assert updated["idle"] == original["idle"]
    assert updated["local"][0] == 0
    assert json.loads(updated["local"][1]) == {
        "summary": "keep",
        "cost_estimate": {"source": "local_marginal_zero", "suspect_tokens": True},
    }
    assert updated["metered"][0] == 0.25
    assert updated["unknown"][0] is None
    assert json.loads(updated["unknown"][1])["cost_estimate"]["source"] == "unknown_model_rate"
    main([*args, "--apply"])
    assert "jobs touched 0" in capsys.readouterr().out
    db.close()
