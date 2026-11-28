"""The studio OpenAI API seat reviewer (operator 2026-11-25, credit grant): a known route, never reviews OpenAI work."""

import json
import pathlib

from hive import review_queue
from hive.bus.routers import admin

ROOT = pathlib.Path(__file__).resolve().parents[1]


def _route():
    routes = json.loads((ROOT / "hive/core/reviewer-roster.json").read_text())["routes"]
    (route,) = [r for r in routes if r["id"] == "studio-openai-reviewer"]
    return route


def test_route_is_an_opt_in_openai_seat_on_studio():
    route = _route()
    assert route["family"] == "openai"
    assert route["model_id"] == "gpt-6.1-terra"
    assert route["location"] == "seat" and route["host"] == "studio"
    assert route["flags"]["opt_in"] is True
    assert route["flags"]["seat"]["capability"] == "review-seat:openai"


def test_bus_resolves_the_route_by_id_and_launch_name(monkeypatch):
    monkeypatch.setattr(review_queue, "load_roster", lambda: [_route()])
    assert admin._roster_route("studio-openai-reviewer")["model_id"] == "gpt-6.1-terra"


def test_never_reviews_openai_or_codex_authored_work():
    route = _route()
    for author in ("gpt-6-luna", "gpt-6.1-terra", "gpt-6.2-sol"):
        assert review_queue.family_of(author) == "openai", author
        assert admin._reviewer_family_ok(route, author) is False, author


def test_reviews_other_families():
    route = _route()
    for author in ("deepseek-flash", "MiniMax-M3.1-Flash", "qwen4-max"):
        assert admin._reviewer_family_ok(route, author) is True, author
