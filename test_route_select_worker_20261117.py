from test_worker_provider_cooldown_20261115 import _setup


def test_off_uses_exact_static_ladder(monkeypatch, tmp_path):
    w = _setup(monkeypatch, tmp_path)
    monkeypatch.setenv("HIVE_ROUTE_SELECT", "off")
    monkeypatch.setattr(w, "_http", lambda *a, **k: (_ for _ in ()).throw(AssertionError("bus called")))
    assert [w._escalation_agent({"retry_count": i}) for i in range(3)] == w.ZODER_LADDER


def test_bus_failure_falls_back(monkeypatch, tmp_path):
    w = _setup(monkeypatch, tmp_path)
    monkeypatch.setenv("HIVE_ROUTE_SELECT", "on")
    monkeypatch.setattr(w, "launch_model", lambda alias: "qwen38")
    calls = []

    def unavailable(method, path, **kwargs):
        calls.append((method, path))
        return 503, None

    monkeypatch.setattr(w, "_http", unavailable)
    assert w._escalation_agent({"id": "job", "retry_count": 1}) == "muse_contrib"
    assert len(calls) == 1 and calls[0][0] == "GET" and calls[0][1].startswith("/v1/route/select?")


def test_worker_uses_ranked_peer_without_retry_index(monkeypatch, tmp_path):
    w = _setup(monkeypatch, tmp_path)
    monkeypatch.setenv("HIVE_ROUTE_SELECT", "on")
    monkeypatch.setattr(
        w,
        "_http",
        lambda *a, **k: (
            200,
            {
                "candidates": [
                    {
                        "id": "peer",
                        "launch": "muse_contrib",
                        "model": "muse-spark-1.3-contributor",
                        "provider": "meta",
                        "band": "S2",
                        "load_ratio": 0.1,
                    }
                ],
                "skipped": [],
            },
        ),
    )
    monkeypatch.setattr(w, "launch_model", lambda alias: "qwen38")
    monkeypatch.setattr(w, "launch_record", lambda alias: {"model": "muse-spark-1.3-contributor", "provider": "meta"})
    assert w._escalation_agent({"id": "job", "retry_count": 8}) == "muse_contrib"
    assert w._current_provenance["route_selection"]["band"] == "S2"


def test_empty_bus_response_falls_back(monkeypatch, tmp_path):
    w = _setup(monkeypatch, tmp_path)
    monkeypatch.setenv("HIVE_ROUTE_SELECT", "on")
    monkeypatch.setattr(w, "launch_model", lambda alias: "qwen38")
    monkeypatch.setattr(w, "_http", lambda *a, **k: (200, {"candidates": [], "skipped": []}))
    assert w._escalation_agent({"id": "job", "retry_count": 1}) == "muse_contrib"


def test_retry_excludes_previous_provider(monkeypatch, tmp_path):
    from urllib.parse import parse_qs, urlparse

    w = _setup(monkeypatch, tmp_path)
    monkeypatch.setenv("HIVE_ROUTE_SELECT", "on")
    monkeypatch.setattr(w, "launch_model", lambda alias: "qwen38")
    calls = []

    def get(method, path, **kwargs):
        calls.append(parse_qs(urlparse(path).query))
        return 200, {"candidates": []}

    monkeypatch.setattr(w, "_http", get)
    w._escalation_agent(
        {
            "id": "retry",
            "retry_count": 2,
            "result": {"route_selection": {"provider": "meta", "need_band": "S2", "tried_providers": ["local"]}},
        }
    )
    assert calls[0]["exclude"] == ["local,meta"]
    assert calls[0]["band"] == ["S2"]


def test_explicit_review_pin_never_calls_selector(monkeypatch, tmp_path):
    w = _setup(monkeypatch, tmp_path)
    monkeypatch.setenv("HIVE_ROUTE_SELECT", "on")
    monkeypatch.setattr(w, "_http", lambda *a, **k: (_ for _ in ()).throw(AssertionError("bus called")))
    assert w._escalation_agent({"required_capabilities": ["route:muse_contrib"]}) == "muse_contrib"


def test_a_heavy_job_asks_for_the_hard_lane(monkeypatch, tmp_path):
    """A submitter-declared heavy job routes on the "hard" lane (2026-11-27).

    Without the declaration every authoring job asked for the default coding
    lane, so complex work started on the free local rung.
    """
    from urllib.parse import parse_qs, urlparse

    w = _setup(monkeypatch, tmp_path)
    monkeypatch.setenv("HIVE_ROUTE_SELECT", "on")
    monkeypatch.setattr(w, "launch_model", lambda alias: "qwen38")
    calls = []

    def get(method, path, **kwargs):
        calls.append(parse_qs(urlparse(path).query))
        return 200, {"candidates": []}

    monkeypatch.setattr(w, "_http", get)
    w._escalation_agent({"id": "heavy-job", "complexity_tier": "heavy"})
    assert calls[0]["lane"] == ["hard"]


def test_a_critical_job_asks_for_the_hard_lane(monkeypatch, tmp_path):
    from urllib.parse import parse_qs, urlparse

    w = _setup(monkeypatch, tmp_path)
    monkeypatch.setenv("HIVE_ROUTE_SELECT", "on")
    monkeypatch.setattr(w, "launch_model", lambda alias: "qwen38")
    calls = []

    def get(method, path, **kwargs):
        calls.append(parse_qs(urlparse(path).query))
        return 200, {"candidates": []}

    monkeypatch.setattr(w, "_http", get)
    w._escalation_agent({"id": "critical-job", "complexity_tier": "critical"})
    assert calls[0]["lane"] == ["hard"]


def test_a_light_job_keeps_the_default_coding_lane(monkeypatch, tmp_path):
    from urllib.parse import parse_qs, urlparse

    w = _setup(monkeypatch, tmp_path)
    monkeypatch.setenv("HIVE_ROUTE_SELECT", "on")
    monkeypatch.setattr(w, "launch_model", lambda alias: "qwen38")
    calls = []

    def get(method, path, **kwargs):
        calls.append(parse_qs(urlparse(path).query))
        return 200, {"candidates": []}

    monkeypatch.setattr(w, "_http", get)
    w._escalation_agent({"id": "light-job", "complexity_tier": "light"})
    assert calls[0]["lane"] == ["coding"]


def test_an_explicit_lane_wins_over_the_tier(monkeypatch, tmp_path):
    from urllib.parse import parse_qs, urlparse

    w = _setup(monkeypatch, tmp_path)
    monkeypatch.setenv("HIVE_ROUTE_SELECT", "on")
    monkeypatch.setattr(w, "launch_model", lambda alias: "qwen38")
    calls = []

    def get(method, path, **kwargs):
        calls.append(parse_qs(urlparse(path).query))
        return 200, {"candidates": []}

    monkeypatch.setattr(w, "_http", get)
    w._escalation_agent({"id": "pinned", "complexity_tier": "heavy", "lane": "bulk"})
    assert calls[0]["lane"] == ["bulk"]


def test_the_tier_is_never_downgraded_by_the_diff(monkeypatch, tmp_path):
    """A declared heavy tier survives a small delivered diff (complexity.py rule)."""
    from urllib.parse import parse_qs, urlparse

    w = _setup(monkeypatch, tmp_path)
    monkeypatch.setenv("HIVE_ROUTE_SELECT", "on")
    monkeypatch.setattr(w, "launch_model", lambda alias: "qwen38")
    calls = []

    def get(method, path, **kwargs):
        calls.append(parse_qs(urlparse(path).query))
        return 200, {"candidates": []}

    monkeypatch.setattr(w, "_http", get)
    w._escalation_agent(
        {
            "id": "downgrade",
            "complexity_tier": "heavy",
            "result": {"files_changed": ["docs/readme.md"], "diff_lines": 2},
        }
    )
    assert calls[0]["lane"] == ["hard"]
