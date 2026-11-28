"""Live API usage (operator 2026-11-09): ledger shipper ingest is idempotent and the summary adds up."""

from __future__ import annotations

import asyncio
import sqlite3
from pathlib import Path
from types import SimpleNamespace

import pytest

from hive.cp import api_usage

NOW = 1_794_300_000.0
MINUTE = int(NOW // 60)


class _Tx:
    """The async execute/commit contract over one sqlite3 connection."""

    def __init__(self, path: str):
        self.conn = sqlite3.connect(path)

    async def execute(self, sql, params=()):
        return self.conn.execute(sql, params)

    async def commit(self):
        self.conn.commit()


def _run(coro):
    return asyncio.run(coro)


def _bucket(minute=MINUTE, provider="deepseek-direct", model="deepseek-flash", **kw):
    row = {
        "minute": minute,
        "provider": provider,
        "model": model,
        "location": "api",
        "calls": 2,
        "tokens_in": 1000,
        "tokens_out": 200,
        "cache_tokens": 900,
        "cost_usd": 0.01,
        "cost_unknown_calls": 0,
    }
    row.update(kw)
    return row


def _batch(start, end, buckets, host="hydra", ledger_id="ino-1"):
    return {"host": host, "ledger_id": ledger_id, "offset_from": start, "offset_to": end, "buckets": buckets}


def test_a_retried_batch_is_counted_once(tmp_path):
    tx = _Tx(str(tmp_path / "cp.db"))
    first = _run(api_usage.ingest(tx, _batch(0, 500, [_bucket()]), now=NOW))
    again = _run(api_usage.ingest(tx, _batch(0, 500, [_bucket()]), now=NOW))
    assert first == {"applied": 1, "offset": 500, "duplicate": False}
    assert again == {"applied": 0, "offset": 500, "duplicate": True}
    out = _run(api_usage.summary(tx, now=NOW, price_for=lambda m: None))
    assert out["providers"][0]["windows"]["1h"]["calls"] == 2


def test_the_next_batch_adds_to_the_same_minute(tmp_path):
    tx = _Tx(str(tmp_path / "cp.db"))
    _run(api_usage.ingest(tx, _batch(0, 500, [_bucket()]), now=NOW))
    _run(api_usage.ingest(tx, _batch(500, 900, [_bucket(calls=1, tokens_in=10, tokens_out=5)]), now=NOW))
    w = _run(api_usage.summary(tx, now=NOW, price_for=lambda m: None))["providers"][0]["windows"]["5m"]
    assert (w["calls"], w["tokens_in"], w["tokens_out"]) == (3, 1010, 205)


def test_a_replaced_ledger_restarts_at_zero_and_a_mid_file_new_id_is_refused(tmp_path):
    tx = _Tx(str(tmp_path / "cp.db"))
    _run(api_usage.ingest(tx, _batch(0, 500, [_bucket()]), now=NOW))
    assert _run(api_usage.ingest(tx, _batch(0, 100, [_bucket()], ledger_id="ino-2"), now=NOW))["applied"] == 1
    with pytest.raises(api_usage.UsageError):
        _run(api_usage.ingest(tx, _batch(50, 100, [_bucket()], ledger_id="ino-3"), now=NOW))


def test_windows_split_by_age_and_the_series_lands_in_the_last_slot(tmp_path):
    tx = _Tx(str(tmp_path / "cp.db"))
    _run(
        api_usage.ingest(
            tx,
            _batch(0, 10, [_bucket(), _bucket(minute=MINUTE - 30), _bucket(minute=MINUTE - 600)]),
            now=NOW,
        )
    )
    p = _run(api_usage.summary(tx, now=NOW, price_for=lambda m: None))["providers"][0]
    assert p["windows"]["5m"]["calls"] == 2
    assert p["windows"]["1h"]["calls"] == 4
    assert p["windows"]["24h"]["calls"] == 6
    assert p["series_60m"][-1] == 1200 and p["series_60m"][29] == 1200
    assert p["hosts_1h"]["hydra"]["calls"] == 4


def test_unpriced_calls_get_a_registry_estimate_never_a_stand_in(tmp_path):
    tx = _Tx(str(tmp_path / "cp.db"))
    _run(api_usage.ingest(tx, _batch(0, 10, [_bucket(cost_usd=0, cost_unknown_calls=2)]), now=NOW))
    priced = _run(api_usage.summary(tx, now=NOW, price_for=lambda m: (1.0, 2.0)))["providers"][0]["windows"]["1h"]
    assert priced["estimated_usd"] == pytest.approx((1000 * 1.0 + 200 * 2.0) / 1e6, abs=1e-4)
    assert priced["cost_unknown_calls"] == 0
    unpriced = _run(api_usage.summary(tx, now=NOW, price_for=lambda m: None))["providers"][0]["windows"]["1h"]
    assert unpriced["estimated_usd"] == 0 and unpriced["cost_unknown_calls"] == 2


@pytest.mark.parametrize(
    "bad",
    [
        {"provider": "a b"},
        {"calls": -1},
        {"calls": api_usage.MAX_CALLS_PER_BUCKET + 1},
        {"location": "moon"},
        {"cost_usd": -5},
    ],
)
def test_malformed_buckets_are_refused(tmp_path, bad):
    tx = _Tx(str(tmp_path / "cp.db"))
    with pytest.raises(api_usage.UsageError):
        _run(api_usage.ingest(tx, _batch(0, 10, [_bucket(**bad)]), now=NOW))


def test_an_empty_store_answers_empty(tmp_path):
    tx = _Tx(str(tmp_path / "cp.db"))
    out = _run(api_usage.summary(tx, now=NOW))
    assert out["providers"] == [] and out["shippers"] == {}


def test_old_rows_are_dropped_on_ingest(tmp_path):
    tx = _Tx(str(tmp_path / "cp.db"))
    old = MINUTE - api_usage.RETENTION_SEC // 60 - 5
    _run(api_usage.ingest(tx, _batch(0, 10, [_bucket(minute=old), _bucket()]), now=NOW))
    n = tx.conn.execute("SELECT COUNT(*) FROM api_usage_minute").fetchone()[0]
    assert n == 1


def test_summary_marks_flat_credit_plan_and_exposes_its_registry_cap(tmp_path):
    tx = _Tx(str(tmp_path / "cp.db"))
    _run(api_usage.ingest(tx, _batch(0, 10, [
        _bucket(provider="alibaba-plan", model="qwen4-max"),
        _bucket(provider="deepseek-direct", model="deepseek-flash"),
    ]), now=NOW))
    providers = {p["provider"]: p for p in _run(api_usage.summary(tx, now=NOW, price_for=lambda _m: None))["providers"]}
    assert providers["alibaba-plan"]["plan"] is True
    assert providers["alibaba-plan"]["concurrency_cap"] == 3
    assert providers["deepseek-direct"]["plan"] is False


def test_summary_uses_explicit_plan_and_keeps_cap_independent(tmp_path, monkeypatch):
    from hive.core import model_registry

    monkeypatch.setattr(
        model_registry,
        "load_registry",
        lambda: SimpleNamespace(
            models=[SimpleNamespace(provider="metered-cap", emit_rate=False)],
            plans=set(),
            concurrency_caps={"metered-cap": 4},
        ),
    )
    tx = _Tx(str(tmp_path / "cp.db"))
    _run(api_usage.ingest(tx, _batch(0, 10, [_bucket(provider="metered-cap", model="m")]), now=NOW))
    provider = _run(api_usage.summary(tx, now=NOW, price_for=lambda _m: None))["providers"][0]
    assert provider["plan"] is False
    assert provider["concurrency_cap"] == 4


def test_the_dashboard_carries_the_panel():
    root = Path(__file__).resolve().parents[2]
    assert 'id="apiu-list"' in (root / "dashboard.html").read_text()
    js = (root / "static" / "dashboard.js").read_text()
    assert "function refreshApiUsage" in js and "/v1/stats/api-usage" in js


# --- llama.cpp engines on the panel (operator 2026-11-10: "update api usage panel to reflect glimmer") ---


def test_llama_engines_parse_label_url_pairs_and_skip_junk():
    from hive.bus.routers import api_usage as router

    env = {router.LLAMA_ENGINES_ENV: "muse-glimmer-30b (CERBERUS)=http://10.0.0.96:8080/, bad, =http://x, y=ftp://z"}
    assert router.llama_engines(env) == [("muse-glimmer-30b (CERBERUS)", "http://10.0.0.96:8080")]
    assert router.llama_engines({}) == []


def test_llama_slot_load_counts_busy_slots_and_degrades_to_none():
    import io

    from hive.bus.routers import api_usage as router

    def opener(url, timeout):
        assert url == "http://e:8080/slots"
        return io.BytesIO(b'[{"id":0,"is_processing":true},{"id":1,"is_processing":false},{"id":2}]')

    assert router.llama_slot_load("http://e:8080", opener=opener) == (1, 3)

    def broken(url, timeout):
        raise OSError("connection refused")

    assert router.llama_slot_load("http://e:8080", opener=broken) is None
    assert router.llama_slot_load("http://e:8080", opener=lambda u, timeout: io.BytesIO(b'{"error":1}')) is None


def test_models_are_listed_by_tokens_with_per_model_counts(tmp_path):
    """2026-11-11: an EIH catalog probe left zero-token rows; the panel must name the models that carried traffic."""
    tx = _Tx(str(tmp_path / "cp.db"))
    buckets = [
        _bucket(provider="nvidia-eih", model="01-ai/yi-large", tokens_in=0, tokens_out=0, cache_tokens=0),
        _bucket(provider="nvidia-eih", model="nvidia/nemotron-3-ultra-550b-a55b", tokens_in=900, tokens_out=10),
        _bucket(provider="nvidia-eih", model="z-ai/glm-5.3", tokens_in=50, tokens_out=0),
    ]
    _run(api_usage.ingest(tx, _batch(0, 30, buckets), now=NOW))
    entry = _run(api_usage.summary(tx, now=NOW, price_for=lambda m: None))["providers"][0]
    assert entry["models"] == ["nvidia/nemotron-3-ultra-550b-a55b", "z-ai/glm-5.3", "01-ai/yi-large"]
    assert entry["model_tokens"] == {
        "nvidia/nemotron-3-ultra-550b-a55b": 910,
        "z-ai/glm-5.3": 50,
        "01-ai/yi-large": 0,
    }


def test_the_retention_delete_hands_freed_pages_back_on_an_incremental_store(tmp_path):
    """A DELETE alone never shrinks the file (live 2026-11-11: 20 GB, 91 % free pages)."""
    path = str(tmp_path / "cp.db")
    tx = _Tx(path)
    tx.conn.execute("PRAGMA auto_vacuum = INCREMENTAL")
    old_minute = MINUTE - api_usage.RETENTION_SEC // 60 - 5
    old = [_bucket(minute=old_minute - i, model=f"m{i}") for i in range(3000)]
    _run(api_usage.ingest(tx, _batch(0, 10, old), now=NOW - api_usage.RETENTION_SEC - 600))
    pages_before = tx.conn.execute("PRAGMA page_count").fetchone()[0]
    _run(api_usage.ingest(tx, _batch(10, 20, [_bucket()]), now=NOW))
    assert tx.conn.execute("SELECT COUNT(*) FROM api_usage_minute").fetchone()[0] == 1
    assert tx.conn.execute("PRAGMA freelist_count").fetchone()[0] == 0, "the freed pages were vacuumed"
    assert tx.conn.execute("PRAGMA page_count").fetchone()[0] < pages_before, "the file shrank"


def test_the_retention_delete_is_a_plain_delete_on_a_store_without_incremental_vacuum(tmp_path):
    path = str(tmp_path / "cp.db")
    tx = _Tx(path)
    old_minute = MINUTE - api_usage.RETENTION_SEC // 60 - 5
    old = [_bucket(minute=old_minute - i, model=f"m{i}") for i in range(300)]
    _run(api_usage.ingest(tx, _batch(0, 10, old), now=NOW - api_usage.RETENTION_SEC - 600))
    _run(api_usage.ingest(tx, _batch(10, 20, [_bucket()]), now=NOW))
    assert tx.conn.execute("SELECT COUNT(*) FROM api_usage_minute").fetchone()[0] == 1
    assert tx.conn.execute("PRAGMA auto_vacuum").fetchone()[0] == 0
    assert tx.conn.execute("PRAGMA freelist_count").fetchone()[0] > 0, "nothing to hand back without INCREMENTAL"


def test_a_summary_without_the_table_is_empty_but_a_store_fault_is_raised(tmp_path):
    """Before 2026-11-11 every exception read as "nothing shipped yet": an I/O error showed an empty panel for good."""

    class NoTable(_Tx):
        async def execute(self, sql, params=()):
            raise sqlite3.OperationalError("no such table: api_usage_minute")

    class Broken(_Tx):
        async def execute(self, sql, params=()):
            raise sqlite3.OperationalError("disk I/O error")

    out = _run(api_usage.summary(NoTable(str(tmp_path / "a.db")), now=NOW))
    assert out["providers"] == [] and out["shippers"] == {}
    with pytest.raises(sqlite3.OperationalError):
        _run(api_usage.summary(Broken(str(tmp_path / "b.db")), now=NOW))


def test_a_bucket_from_the_far_future_is_refused_but_clock_skew_is_not(tmp_path):
    """Retention deletes ``minute < cutoff``: a row years ahead would never go."""
    tx = _Tx(str(tmp_path / "cp.db"))
    with pytest.raises(api_usage.UsageError):
        _run(api_usage.ingest(tx, _batch(0, 10, [_bucket(minute=MINUTE + 2 * 86400 // 60)]), now=NOW))
    assert _run(api_usage.ingest(tx, _batch(0, 10, [_bucket(minute=MINUTE + 60)]), now=NOW))["applied"] == 1
