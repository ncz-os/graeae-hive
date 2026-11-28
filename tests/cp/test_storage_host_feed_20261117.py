import sqlite3
import time

from test_dsh11_hosts_pools_census_20261109 import _call, _clean_db, _register
from test_dsh11_hosts_pools_census_20261109 import bus as bus


def test_host_feed_plugins_bounded_and_storage_capability(bus):
    app, db = bus
    _clean_db(db)
    entry = {"ok": True, "collected_at": time.time(), "data": {"pools": [{"name": "tank"}]}}
    _register(
        app, kind="system", host="argonas", metadata={"plugins": {"storage": entry, "oversized": {"data": "x" * 70000}}}
    )
    body = _call(app, "GET", "/v1/hosts").json()
    host = body["hosts"][0]
    assert host["metadata"]["plugins"]["storage"] == entry
    assert "oversized" not in host["metadata"]["plugins"]
    assert "storage" in host["capabilities"]


def test_host_feed_tolerates_null_or_missing_load_and_specs(bus):
    app, db = bus
    _clean_db(db)
    _register(app, kind="system", host="null-meta", metadata={"load": None, "specs": None})
    _register(app, kind="system", host="missing-meta", metadata={})

    response = _call(app, "GET", "/v1/hosts?include_stale=true")

    assert response.status_code == 200, response.text
    hosts = {host["host"]: host for host in response.json()["hosts"]}
    assert {"null-meta", "missing-meta"} <= hosts.keys()
    assert hosts["null-meta"]["network"] == {}
    assert hosts["missing-meta"]["network"] == {}


def test_host_feed_network_falls_back_to_specs_when_load_empty(bus):
    app, db = bus
    _clean_db(db)
    specs_net = {"primary_ip": "10.0.1.5", "addresses": ["10.0.1.5", "10.0.1.6"]}
    # Empty heartbeat network: registration specs should win.
    _register(
        app, kind="system", host="empty-load-net",
        metadata={"specs": {"network": specs_net}, "load": {"network": {}}},
    )
    # Populated heartbeat network: it should win over specs.
    load_net = {"primary_ip": "10.0.2.9", "addresses": ["10.0.2.9"]}
    _register(
        app, kind="system", host="full-load-net",
        metadata={"specs": {"network": specs_net}, "load": {"network": load_net}},
    )
    # Heartbeat addresses are sufficient for load network to win.
    _register(
        app, kind="system", host="no-ip-load-net",
        metadata={"specs": {"network": specs_net}, "load": {"network": {"addresses": ["10.0.3.1"]}}},
    )

    response = _call(app, "GET", "/v1/hosts?include_stale=true")
    assert response.status_code == 200, response.text
    hosts = {host["host"]: host for host in response.json()["hosts"]}

    empty = hosts["empty-load-net"]
    assert empty["ip"] == "10.0.1.5"
    assert empty["addresses"] == ["10.0.1.5", "10.0.1.6"]
    assert empty["network"] == specs_net

    full = hosts["full-load-net"]
    assert full["ip"] == "10.0.2.9"
    assert full["addresses"] == ["10.0.2.9"]
    assert full["network"] == load_net

    no_ip = hosts["no-ip-load-net"]
    assert no_ip["ip"] is None
    assert no_ip["addresses"] == ["10.0.3.1"]
    assert no_ip["network"] == {"addresses": ["10.0.3.1"]}


def test_offline_summary_window_and_feed(bus, monkeypatch):
    app, db = bus
    _clean_db(db)
    now = time.time()
    for host, age in [("recent", 120), ("expired", 4000)]:
        urn = _register(app, host=host)
        with sqlite3.connect(db) as conn:
            conn.execute("UPDATE agents SET status='offline',last_heartbeat=? WHERE urn=?", (now - age, urn))
    monkeypatch.setenv("HIVE_DASH_HIDE_OFFLINE_AFTER_S", "3600")
    body = _call(app, "GET", "/v1/hosts?include_stale=true").json()
    assert body["hide_offline_after_s"] == 3600
    assert {a["host"] for a in body["offline_agents"]} == {"recent", "expired"}
    stats = _call(app, "GET", "/v1/agents/stats").json()
    assert stats["offline"] == 1 and stats["total"] == 1
