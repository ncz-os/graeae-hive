"""Fleet data contract; no provider calls or host-specific files required."""
import json
from pathlib import Path
import tomllib

import pytest

ROOT = Path(__file__).resolve().parents[1]
BANDS = json.loads((ROOT / 'hive/core/model-bands.json').read_text())
LIMITS = json.loads((ROOT / 'hive/core/provider-limits.json').read_text())
REGISTRY = tomllib.loads((ROOT / 'hive/core/model-registry.toml').read_text())
MODELS = {m['id']: m for m in BANDS['models']}
PROVIDERS = {p['id']: p for p in LIMITS['providers']}


def test_schema_sorting_and_unique_records():
    assert BANDS['schema_version'] == LIMITS['schema_version'] == 1
    for rows in (BANDS['models'], LIMITS['providers']):
        ids = [r['id'] for r in rows]
        assert ids == sorted(set(ids))


def test_every_registry_model_and_provider_is_accounted_for():
    covered = {key for m in MODELS.values() for key in m['registry_keys']}
    excluded = BANDS['registry_exclusions']
    assert not covered.intersection(excluded)
    assert covered | set(excluded) == {r['key'] for r in REGISTRY['model']}
    assert all(excluded.values())
    assert {r['name'] for r in REGISTRY['provider']} <= PROVIDERS.keys()
    assert {r['key'].split('/')[0] for r in REGISTRY['model']} <= PROVIDERS.keys()


@pytest.mark.parametrize('model', BANDS['models'], ids=lambda m: m['id'])
def test_strength_edges_family_roles_and_evidence(model):
    assert model['family'] and not model['family'].startswith('unknown:')
    score = model['score']
    if score is None:
        assert model['band'] is None
        assert model['unclassified_reason']
        assert not model['roles_allowed']
    else:
        assert 0 <= score <= 1
        expected = 'S1' if score >= .8 else 'S2' if score >= .7 else 'S3' if score >= .6 else 'S4'
        assert model['band'] == expected
    assert model['evidence']
    assert all(e['source'] and e['date'] for e in model['evidence'])
    assert set(model['providers']) <= PROVIDERS.keys()
    if 'reviewer-strong' in model['roles_allowed']:
        assert model['band'] == 'S1'
    if model['family'] == 'xiaomi':
        assert 'never-reviewer' in model['flags']
        assert not any(r.startswith('reviewer') for r in model['roles_allowed'])


def test_alias_uniqueness_and_harness_distinction():
    owners = {}
    for model in MODELS.values():
        for alias in [model['id'], *model['aliases']]:
            assert alias not in owners, (alias, owners.get(alias), model['id'])
            owners[alias] = model['id']
    assert MODELS['DeepSeek-V4.1-Flash']['score'] == .864
    assert MODELS['deepseek-v4.1-flash']['score'] == .71
    assert owners['cerberus-reviewer'] == 'muse-glimmer-30b'
    assert owners['arete-27b'] == 'qwen38'


def test_plan_caps_and_registry_cap_agreement():
    for provider in PROVIDERS.values():
        if provider['kind'] == 'plan':
            cap = provider['concurrency_cap']
            assert isinstance(cap, int) and not isinstance(cap, bool) and cap > 0
            assert provider['single_host']
        group = provider.get('inherits_limits_from')
        if group:
            assert group in PROVIDERS
        assert provider['stop_rule']['retries'] == 0
        assert {'401', '403', 'ban', '429_spent_quota'} <= set(provider['stop_rule']['signals'])
    for row in REGISTRY['provider']:
        if 'concurrency_cap' in row:
            assert PROVIDERS[row['name']]['concurrency_cap'] == row['concurrency_cap']


@pytest.mark.parametrize(('model', 'score'), [
    ('qwen38', .763), ('muse-spark-1.3-contributor', .744),
    ('deepseek-flash', .864), ('gemini-4-argon', .861),
    ('MiniMax-M3', .648), ('mimo-v2.6-pro', .666),
    ('zai-org/glm-5.3', .669), ('nvidia/nemotron-3-ultra-550b-a55b', .69),
    ('gemini-3.6-flash', .777), ('muse-wonder-1.0', .86),
    ('claude-sonnet-5-5', .86), ('gemma4-31b', .449),
])
def test_operator_strength_snapshot(model, score):
    assert MODELS[model]['score'] == score


def test_roster_coverage_and_family_agreement():
    roster = json.loads((ROOT / 'hive/core/reviewer-roster.json').read_text())
    index = {alias: m for m in MODELS.values() for alias in [m['id'], *m['aliases']]}
    for route in roster['routes']:
        assert index[route['model_id']]['family'] == route['family']
        # Seat daemons have their own provider identity and spend cap, outside
        # metered provider-limits; the roster declares that seat contract.
        if route.get('location') == 'seat':
            assert route['flags']['seat']['capability']
        assert route['provider_id'] in PROVIDERS or (
            route.get('location') == 'seat' and route['flags']['seat'].get('capability')
        )


def test_shares_and_worked_example_conserve_total():
    policy = LIMITS['spread_policy']
    for shares in policy['target_share_percent'].values():
        assert set(shares) == set(PROVIDERS)
        assert sum(shares.values()) == 100
        assert all(0 <= s <= 100 for s in shares.values())
        assert shares['minimax'] == shares['freebuff'] == shares['codex'] == 0
    assert sum(policy['review_strong_share_percent'].values()) == 100
    example = LIMITS['worked_example']
    assert sum(example['observed_calls'].values()) == example['total_calls']
    assert sum(example['desired_calls'].values()) == example['total_calls']
    assert sum(example['desired_share_percent'].values()) == pytest.approx(100)
    for provider, count in example['desired_calls'].items():
        assert abs(count - example['total_calls'] * example['desired_share_percent'][provider] / 100) < 1


def test_authorization_and_plan_reset_are_explicit():
    assert 'operator-authorization-only' in MODELS['gpt-6-astra']['flags']
    assert PROVIDERS['minimax']['availability']['until'] == '2026-11-20T00:03:00Z'
    assert PROVIDERS['mimo']['daily_credit_budget']['value'] is None
    assert PROVIDERS['deepseek-direct']['budgets']['monthly_usd'] == 100
    assert LIMITS['spread_policy']['budget']['weekly_usd_exclusive_ceiling'] == 200
