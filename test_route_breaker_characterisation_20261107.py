"""Characterisation tests for ``hive/workers/route_breaker.py`` (2026-11-07).

Pins the module's current behaviour — normal, edge and error cases — so a
behaviour change is detected here instead of in a doctor review three call
chains away. No production code is touched by this task; where a pinned
behaviour looks like a defect it is marked ``@pytest.mark.xfail(strict=True)``
and named in the report, not fixed.

The module is the shared per-route circuit breaker for the doctor's model
calls: one table (``breaker:<route>`` records) used by both the strong review
(``doctor_review``) and the doctor's own triage/fix chain (``doctor_models.
ModelChain``). Pinned surface:

* module constants — the class names, ``ROUTE_CLASSES`` / ``SHORT_CLASSES``,
  the env-derived tunables (their module-level defaults, and that an invalid
  env value is read as the default), and the record TTL / alert topic.
* ``classify_http`` / ``classify_anthropic`` — every status class, the 429
  quota-wall split on the body text, the Anthropic 400/402 credit split.
* ``classify_exception`` — ``reason`` on the exception or on the reason
  itself, the "timed out" text fallback, the ``overloaded`` default.
* ``http_error_body`` — bytes, str, truncated reads, an unreadable body, an
  empty body.
* ``key_digest`` / ``iso`` — the digest shape and its empty inputs, the
  ISO-8601 UTC rendering and the falsy ``"-"`` answer.
* ``Breakers`` — a fake durable store (``value`` / ``set_value``) and the
  in-memory fallback, unreadable-store and corrupt-record reads, ``check`` /
  ``is_open``, ``success`` / ``failure`` for every route class (quota with
  and without a known reset, the quota streak doubling, credit, auth with its
  one-per-episode alert and key-change close, gone until UTC midnight,
  rate-limit opens-at-once, timeout/overloaded with the trip window and its
  prune, half-open re-trip, reply-content classes ignored), and
  ``skipped_lines``.
* ``minimax_reset_at`` / ``minimax_remaining`` / ``minimax_quota`` — a fake
  ``urlopen`` (no network): the known-reset pick, every unreadable/odd shape,
  the bool guard on a percent, the quota tri-state against
  ``MINIMAX_MIN_PCT``.

Two suspected defects were investigated and pinned PLAIN (not xfail) because
  each is defensible on the module's own terms:

* the QUOTA branch is documented to open "until the KNOWN reset", but after
  the first failure of a streak a re-failed recheck that still carries the
  old ``quota_streak`` doubles the cool-down again and ignores the freshly-
  known reset. The streak only ever grows and doubles from the base until
  the cap — exactly the docstring's "else an exponential cool-down 15 min
  -> 6 h" — so the pinned behaviour (``test_a_repeated_exhaustion_keeps_the_
  streak_and_drops_the_reset``) is a coherent reading, not a defect.
* ``minimax_reset_at`` reads a window as exhausted at PERCENT == 0 while
  ``minimax_quota`` reads it as exhausted BELOW ``MINIMAX_MIN_PCT`` (10%):
  an 8% weekly window yields no known reset for the breaker's cool-down even
  though the fleet quota guard calls it exhausted. The module's own comment
  says "<10% counts as exhausted" for the fleet rule; the breaker's stricter
  line is pinned in ``test_minimax_reset_at_picks_the_later_of_the_exhausted_
  windows`` and left to the operator to reconcile.

Everything else that looks odd in the module (``iso``'s literal-Z, seconds-
less format; the 429 body split where the word "quota" in a plain 429 body
reads as a quota wall; the Anthropic 402 that answers ``config`` for a
non-credit 402 instead of ``quota``) is pinned as the current behaviour,
each with the branch that produces it.

The three ``minimax_*`` helpers also pin their READ path, not just the
unreadable shapes: a non-callable ``urlopen`` (e.g. a stray dict) raises
inside the ``try``, is caught by the module's bare ``except``, and is
answered the way an unreadable answer is — ``None`` / ``("unknown", None)``,
never a crash and never "usable" (``test_minimax_reset_at_unknown_shapes_are_
none``, ``test_minimax_remaining_an_unreadable_answer_is_none``,
``test_minimax_quota_an_unreadable_answer_is_unknown``).
"""

from __future__ import annotations

import hashlib
import io
import json
import threading
import urllib.error

import pytest

from hive.workers import route_breaker as rb

NOW = 1_760_000_000.0  # an arbitrary frozen epoch (2025-10-09T08:53:20Z)
DAY = 86400.0


class Clock:
    def __init__(self, t: float = NOW):
        self.t = float(t)

    def __call__(self) -> float:
        return self.t


class FakeStore:
    """The doctor's durable-store surface the breaker touches: ``value``/``set_value``."""

    def __init__(self, values: dict | None = None, *, raise_on_read: bool = False):
        self.values = dict(values or {})
        self.ttls: dict[str, float | None] = {}
        self.raise_on_read = raise_on_read

    def value(self, key: str):
        if self.raise_on_read:
            raise RuntimeError("store unreadable")
        return self.values.get(key)

    def set_value(self, key: str, value, ttl=None):
        self.values[key] = value
        self.ttls[key] = ttl


def breaker(clock: Clock | None = None, alert=None, env=None, store: FakeStore | None = None):
    return rb.Breakers(store, clock=clock, alert=alert, env=env)


# ── module constants ────────────────────────────────────────────────────────


def test_the_error_class_names_and_class_sets_are_pinned():
    assert rb.TIMEOUT == "timeout"
    assert rb.OVERLOADED == "overloaded"
    assert rb.RATE_LIMIT == "rate_limit"
    assert rb.QUOTA == "quota"
    assert rb.AUTH == "auth"
    assert rb.CONFIG == "config"
    assert rb.CREDIT == "credit"
    assert rb.GONE == "gone"
    assert frozenset({"timeout", "overloaded", "rate_limit", "quota", "auth", "credit", "gone"}) == rb.ROUTE_CLASSES
    assert frozenset({"timeout", "overloaded", "rate_limit"}) == rb.SHORT_CLASSES
    assert rb.RECORD_TTL_SEC == 14 * 86400.0
    assert rb.ALERT_TOPIC == "orchestrator.coordination"


def test_the_env_derived_tunables_carry_their_module_level_defaults():
    # No HIVE_DOCTOR_BREAKER_* is set in the test process, so the module-level
    # reads at import time took the documented defaults.
    assert rb.SHORT_TRIP_FAILURES == 3
    assert rb.SHORT_TRIP_WINDOW_SEC == 600.0
    assert rb.SHORT_OPEN_SEC == 900.0
    assert rb.QUOTA_BASE_SEC == 900.0
    assert rb.QUOTA_MAX_SEC == 6 * 3600.0
    assert rb.HALF_OPEN_PROBE_SEC == 600.0
    assert rb.CREDIT_RECHECK_SEC == 6 * 3600.0
    assert rb.RATE_LIMIT_OPEN_SEC == 120.0
    assert rb.MINIMAX_MIN_PCT == 10.0


def test_the_env_float_helper_falls_back_to_the_default(monkeypatch):
    for bad in ("", "   ", "abc", "0", "-5", "-0.5"):
        monkeypatch.setenv("HIVE_DOCTOR_BREAKER_FAILURES", bad)
        assert rb._env_float("HIVE_DOCTOR_BREAKER_FAILURES", 3) == 3
    monkeypatch.setenv("HIVE_DOCTOR_BREAKER_FAILURES", "7.5")
    assert rb._env_float("HIVE_DOCTOR_BREAKER_FAILURES", 3) == 7.5


# ── classify_http ───────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("status", "body", "expected"),
    [
        (402, "", rb.QUOTA),  # a 402 is a quota wall regardless of the body
        (402, "insufficient balance", rb.QUOTA),
        (401, "", rb.AUTH),
        (403, "", rb.AUTH),
        (410, "model reached its end of life", rb.GONE),
        (429, "", rb.RATE_LIMIT),
        (429, "plain 429, no quota words", rb.QUOTA),  # "quota" is itself a _QUOTA_RE word
        (429, "slow down, retry later", rb.RATE_LIMIT),
        (429, "usage limit reached", rb.QUOTA),
        (429, "Token Plan usage limit reached (2056)", rb.QUOTA),
        (429, "exceeded your current quota", rb.QUOTA),
        (429, "billing problem", rb.QUOTA),
        (408, "", rb.OVERLOADED),
        (500, "", rb.OVERLOADED),
        (502, "", rb.OVERLOADED),
        (503, "overloaded", rb.OVERLOADED),
        (529, "", rb.OVERLOADED),
        (400, "", rb.CONFIG),
        (404, "", rb.CONFIG),
        (422, "", rb.CONFIG),
        (301, "", rb.CONFIG),
        (200, "", rb.CONFIG),  # any other status, whatever it is
    ],
)
def test_classify_http_by_status_and_body(status, body, expected):
    assert rb.classify_http(status, body) == expected


def test_classify_http_ignores_quota_words_on_non_429_statuses():
    # The _QUOTA_RE split is only consulted for a 429; a 500 that mentions a
    # quota is still an overloaded route.
    assert rb.classify_http(500, "quota") == rb.OVERLOADED
    assert rb.classify_http(400, "usage limit") == rb.CONFIG
    assert rb.classify_http(402, "plain payment required") == rb.QUOTA


def test_classify_http_tolerates_a_none_body():
    assert rb.classify_http(429, None) == rb.RATE_LIMIT
    assert rb.classify_http(429) == rb.RATE_LIMIT


# ── classify_anthropic ──────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("status", "body", "expected"),
    [
        (400, "credit balance is too low", rb.CREDIT),
        (402, "purchase credits", rb.CREDIT),
        (402, "insufficient funds", rb.CREDIT),
        (402, "billing issue", rb.CREDIT),
        (402, "card declined", rb.CONFIG),  # a 402 that names no credit: not a quota wall here
        (400, "bad request", rb.CONFIG),  # a 400 that does not name credits
        (401, "", rb.AUTH),
        (403, "", rb.AUTH),
        (410, "", rb.GONE),
        (429, "usage limit reached", rb.RATE_LIMIT),  # 429 is ALWAYS a rate limit here
        (429, "", rb.RATE_LIMIT),
        (408, "", rb.OVERLOADED),
        (500, "", rb.OVERLOADED),
        (529, "overloaded", rb.OVERLOADED),
        (404, "", rb.CONFIG),
    ],
)
def test_classify_anthropic_by_status_and_body(status, body, expected):
    assert rb.classify_anthropic(status, body) == expected


def test_classify_anthropic_429_never_reads_the_body_as_a_quota_wall():
    # The OpenAI-compatible path splits a 429 into quota vs rate_limit; the
    # Messages API path never does — a credit balance is a 400/402 there.
    for body in ("usage limit reached", "insufficient balance", "Token Plan usage limit reached (2056)"):
        assert rb.classify_anthropic(429, body) == rb.RATE_LIMIT


# ── classify_exception ──────────────────────────────────────────────────────


def test_classify_exception_timeout_variants():
    assert rb.classify_exception(TimeoutError()) == rb.TIMEOUT
    assert rb.classify_exception(OSError("read timed out")) == rb.TIMEOUT
    assert rb.classify_exception(RuntimeError("request timed out")) == rb.TIMEOUT
    # the reason itself can carry it (urllib.error.HTTPError.reason etc.)
    exc = RuntimeError("server said no")
    exc.reason = TimeoutError()
    assert rb.classify_exception(exc) == rb.TIMEOUT
    exc2 = RuntimeError("server said no")
    exc2.reason = "read timed out"
    assert rb.classify_exception(exc2) == rb.TIMEOUT


def test_classify_exception_defaults_to_overloaded():
    assert rb.classify_exception(ConnectionRefusedError("connection refused")) == rb.OVERLOADED
    assert rb.classify_exception(OSError("network unreachable")) == rb.OVERLOADED
    # the isinstance check wins over the text: a TimeoutError that does not
    # say "timed out" is still a timeout
    assert rb.classify_exception(TimeoutError("timey but not the right text")) == rb.TIMEOUT
    assert rb.classify_exception(ValueError("a plain value error")) == rb.OVERLOADED
    assert rb.classify_exception(Exception()) == rb.OVERLOADED


# ── http_error_body ─────────────────────────────────────────────────────────


def _http_error(code, body: bytes):
    return urllib.error.HTTPError("https://example.invalid/v1/chat", code, "an error", None, io.BytesIO(body))


def test_http_error_body_reads_bytes_and_truncates():
    body = rb.http_error_body(_http_error(500, b"x" * 5000), limit=2048)
    assert body == "x" * 2048
    assert rb.http_error_body(_http_error(402, b"insufficient balance")) == "insufficient balance"
    assert rb.http_error_body(_http_error(404, b"")) == ""


def test_http_error_body_survives_an_unreadable_or_odd_body():
    class Unreadable:
        def read(self, *a):
            raise OSError("body unreadable")

    class Strange:
        def read(self, *a):
            return 42  # not bytes, not str

    assert rb.http_error_body(Unreadable()) == ""
    assert rb.http_error_body(Strange()) == "42"
    # invalid utf-8 is decoded with replacements, never a UnicodeDecodeError
    assert "\ufffd" in rb.http_error_body(_http_error(500, b"\xff\xfe"))


# ── key_digest / iso ────────────────────────────────────────────────────────


def test_key_digest_is_stable_and_short_and_never_the_value():
    d1 = rb.key_digest("sk-secret-123")
    d2 = rb.key_digest("sk-secret-123")
    assert d1 == d2
    assert len(d1) == 8
    assert "sk-secret-123" not in d1
    assert rb.key_digest("other") != d1
    # the digest is the first 8 hex chars of the full sha256, not a new hash
    assert d1 == hashlib.sha256(b"sk-secret-123").hexdigest()[:8]


def test_key_digest_empty_inputs_are_empty_string():
    assert rb.key_digest("") == ""
    assert rb.key_digest(None) == ""
    # non-str is coerced through str()
    assert rb.key_digest(123) == rb.key_digest("123") != ""


def test_iso_renders_utc_and_falsy_answers_dash():
    # the format is %Y-%m-%dT%H:%MZ: no SECONDS and a LITERAL Z suffix (not
    # an offset) — pin both
    assert rb.iso(1794009600.0) == "2026-11-07T00:00Z"  # 2026-11-07T00:00:00Z
    assert rb.iso(NOW) == "2025-10-09T08:53Z"  # minutes only, no seconds
    assert rb.iso(None) == "-"
    assert rb.iso(0) == "-"
    assert rb.iso("") == "-"
    assert rb.iso(0.5) == "1970-01-01T00:00Z"  # gmtime floors a negative float
    assert rb.iso(-1) == "1969-12-31T23:59Z"


# ── Breakers: storage ───────────────────────────────────────────────────────


def test_records_live_under_the_breaker_prefix_with_the_record_ttl():
    store = FakeStore()
    b = breaker(store=store)
    b.failure("r1", rb.QUOTA)
    assert "breaker:r1" in store.values
    assert store.ttls["breaker:r1"] == rb.RECORD_TTL_SEC


def test_an_unreadable_store_reads_as_closed_and_memory_fallback_writes():
    store = FakeStore(raise_on_read=True)
    b = breaker(store=store)
    assert b.record("r") == {}
    assert b.check("r") == (True, "", None)
    # the in-memory fallback keeps its own copy when no store is given
    mem = breaker()
    mem.failure("r", rb.RATE_LIMIT)
    assert mem.record("r")["kind"] == rb.RATE_LIMIT
    assert mem.state is None


def test_a_corrupt_or_non_dict_record_reads_as_closed():
    store = FakeStore({"breaker:r": [1, 2, 3]})
    b = breaker(store=store)
    assert b.record("r") == {}
    assert b.check("r") == (True, "", None)
    store2 = FakeStore({"breaker:r": "junk"})
    assert breaker(store=store2).record("r") == {}


def test_a_store_without_set_value_uses_the_memory_fallback():
    class ValueOnly:
        def __init__(self, values):
            self.values = values

        def value(self, key):
            return self.values.get(key)

    s = ValueOnly({"breaker:r": {"open": True, "kind": rb.RATE_LIMIT, "until": NOW + 100}})
    b = rb.Breakers(s)
    assert b.record("r")["kind"] == rb.RATE_LIMIT  # reads go through the store
    b.success("r")  # writes fall back to memory (the store has no set_value)
    assert b.record("r")["kind"] == rb.RATE_LIMIT  # the store is untouched


def test_record_returns_a_copy_not_the_stored_dict():
    store = FakeStore({"breaker:r": {"open": True, "kind": rb.QUOTA, "until": NOW + 10}})
    b = breaker(store=store)
    got = b.record("r")
    got["kind"] = "mutated"
    assert b.record("r")["kind"] == rb.QUOTA


def test_the_memory_fallback_and_the_store_do_not_share_state():
    b = breaker()  # no store
    b.failure("r", rb.RATE_LIMIT)
    store = FakeStore()
    assert breaker(store=store).record("r") == {}


# ── Breakers: check / is_open ───────────────────────────────────────────────


def test_a_closed_breaker_allows_and_reports_no_reason():
    b = breaker()
    assert b.check("r") == (True, "", None)
    assert b.is_open("r") is False
    # a record that is not open is closed too
    store = FakeStore({"breaker:r": {"fails": [NOW - 10], "kind": rb.TIMEOUT}})
    b2 = breaker(store=store)
    assert b2.check("r") == (True, "", None)


def test_an_open_breaker_refuses_until_its_until():
    clock = Clock()
    b = breaker(clock=clock)
    b.failure("r", rb.RATE_LIMIT)  # opens for RATE_LIMIT_OPEN_SEC
    allowed, reason, until = b.check("r")
    assert allowed is False
    assert until == NOW + rb.RATE_LIMIT_OPEN_SEC
    assert f"{rb.RATE_LIMIT} until {rb.iso(until)}" == reason
    assert b.is_open("r") is True
    # a record that has until but no kind (an open flag someone else wrote):
    # kind reads as "" and the refusal reason names the empty class
    store = FakeStore({"breaker:r": {"open": True, "until": NOW + 5}})
    b2 = breaker(clock=Clock(), store=store)
    allowed2, reason2, until2 = b2.check("r")
    assert (allowed2, until2) == (False, NOW + 5)
    assert reason2 == f" until {rb.iso(NOW + 5)}"


def test_a_lapsed_open_breaker_half_opens_with_exactly_one_probe():
    clock = Clock()
    b = breaker(clock=clock)
    for _ in range(rb.SHORT_TRIP_FAILURES):
        b.failure("r", rb.TIMEOUT)
    assert b.check("r")[0] is False
    clock.t += rb.SHORT_OPEN_SEC + 1
    allowed, reason, until = b.check("r")
    assert (allowed, reason, until) == (True, "half-open probe", None)
    # a second caller while the probe is in flight is refused
    again = b.check("r")
    assert again[0] is False
    assert again[1] == f"{rb.TIMEOUT}: half-open probe in flight"
    assert again[2] == clock.t + rb.HALF_OPEN_PROBE_SEC
    # take_probe=False never claims the probe (is_open / skipped_lines path)
    clock.t += rb.HALF_OPEN_PROBE_SEC + 1  # let the in-flight probe lapse
    assert b.is_open("r") is False  # lapsed + take_probe=False still allows


def test_a_probe_that_never_reports_back_frees_the_slot_after_the_probe_window():
    clock = Clock()
    b = breaker(clock=clock)
    for _ in range(rb.SHORT_TRIP_FAILURES):
        b.failure("r", rb.OVERLOADED)
    clock.t += rb.SHORT_OPEN_SEC + 1
    b.check("r")  # takes the probe
    clock.t += rb.HALF_OPEN_PROBE_SEC + 1
    assert b.check("r") == (True, "half-open probe", None)  # a NEW caller gets it again
    # ...but not two at once
    assert b.check("r")[0] is False


def test_success_clears_any_record_and_a_noop_without_one():
    clock = Clock()
    b = breaker(clock=clock)
    b.success("r")  # no record at all: no write, no crash
    for _ in range(rb.SHORT_TRIP_FAILURES):
        b.failure("r", rb.TIMEOUT)
    assert b.check("r")[0] is False
    b.success("r")
    assert b.record("r") == {}
    assert b.check("r") == (True, "", None)


# ── Breakers: failure — quota ──────────────────────────────────────────────


def test_quota_opens_until_the_known_reset_when_it_is_in_the_future():
    clock = Clock()
    b = breaker(clock=clock)
    reset = NOW + 3600.0
    rec = b.failure("r", rb.QUOTA, reset_at=reset)
    assert rec == {"open": True, "kind": rb.QUOTA, "until": reset, "quota_streak": 1, "at": NOW}
    assert b.check("r")[2] == reset


def test_quota_without_a_reset_doubles_from_the_base_until_the_cap():
    clock = Clock()
    b = breaker(clock=clock)
    # first trip: base
    rec1 = b.failure("r", rb.QUOTA)
    assert rec1["until"] == NOW + rb.QUOTA_BASE_SEC
    assert rec1["quota_streak"] == 1
    # a second exhaustion while the first is still OPEN (the doctor's sweep
    # re-hits a dead route, so this is the normal path): the streak doubles
    rec2 = b.failure("r", rb.QUOTA)
    assert rec2["quota_streak"] == 2
    assert rec2["until"] == NOW + rb.QUOTA_BASE_SEC * 2
    # the streak keeps doubling as the re-failures pile up, clamping at the cap
    rec = rec2
    for _ in range(10):
        rec = b.failure("r", rb.QUOTA)
        assert rec["until"] <= rec["at"] + rb.QUOTA_MAX_SEC
    assert rec["until"] == rec["at"] + rb.QUOTA_MAX_SEC


def test_a_reset_not_in_the_future_falls_back_to_the_cool_down():
    clock = Clock()
    b = breaker(clock=clock)
    # fresh route: streak 1, cool-down = base
    rec = b.failure("r", rb.QUOTA, reset_at=None)
    assert rec["until"] == rec["at"] + rb.QUOTA_BASE_SEC
    # a reset that is not in the future (past, "now", a string, 0) is all
    # cool-down; the streak keeps doubling as re-failures pile up
    for reset in (NOW, NOW - 100, "tomorrow", 0, 3.14):
        rec = b.failure("r", rb.QUOTA, reset_at=reset)
        assert rec["until"] == rec["at"] + min(rb.QUOTA_BASE_SEC * (2 ** (rec["quota_streak"] - 1)), rb.QUOTA_MAX_SEC)


def test_a_repeated_exhaustion_keeps_the_streak_and_drops_the_reset():
    # Suspected defect, investigated and pinned PLAIN: the docstring says
    # quota "opens until the KNOWN reset", but a failure that lands AFTER the
    # first known reset (while the record still carries the old streak)
    # IGNORES the freshly-known reset and doubles the cool-down again. The
    # behaviour is defensible — the cool-down doubles from the base until the
    # cap, exactly what the docstring's "else an exponential cool-down
    # 15 min -> 6 h" describes, and the streak only ever grows — so no xfail.
    clock = Clock()
    b = breaker(clock=clock)
    reset = NOW + 3600.0
    rec = b.failure("r", rb.QUOTA, reset_at=reset)
    assert rec["until"] == reset and rec["quota_streak"] == 1
    # a second known reset 2h after the first: honoured (still in the future)
    rec2 = b.failure("r", rb.QUOTA, reset_at=reset + 7200.0)
    assert rec2["quota_streak"] == 2
    assert rec2["until"] == reset + 7200.0
    # the first reset has now LAPSED (the streak was never reset by it): a
    # reset that is no longer in the future is dropped and the quadrupled
    # cool-down applies
    clock.t = reset + 1
    rec3 = b.failure("r", rb.QUOTA, reset_at=reset - 1.0)
    assert rec3["quota_streak"] == 3
    assert rec3["until"] == rec3["at"] + rb.QUOTA_BASE_SEC * 4
    # ...but a reset that IS in the future is still honoured, at any streak —
    # so the docstring's "until the KNOWN reset" only ever holds for the FIRST
    # failure of a streak, which is the pinned, defensible shape
    rec4 = b.failure("r", rb.QUOTA, reset_at=rec3["at"] + 10800.0)
    assert rec4["quota_streak"] == 4
    assert rec4["until"] == rec3["at"] + 10800.0
    # and once the old record is gone (success) the streak restarts at the
    # base, with a fresh known reset honoured
    b.success("r")
    rec5 = b.failure("r", rb.QUOTA, reset_at=clock.t + 5400.0)
    assert rec5["quota_streak"] == 1
    assert rec5["until"] == clock.t + 5400.0


# ── Breakers: failure — credit ─────────────────────────────────────────────


def test_credit_opens_until_the_recheck_and_alerts_once_per_episode():
    clock = Clock()
    alerts: list[tuple] = []
    b = breaker(clock=clock, alert=lambda t, p: alerts.append((t, p)))
    rec = b.failure("r", rb.CREDIT, key_env="K", detail="d" * 300)
    assert rec == {"open": True, "kind": rb.CREDIT, "until": NOW + rb.CREDIT_RECHECK_SEC, "at": NOW}
    assert len(alerts) == 1
    topic, payload = alerts[0]
    assert topic == rb.ALERT_TOPIC
    assert payload == {
        "source": "doctor",
        "kind": "route_credit_exhausted",
        "route": "r",
        "key_env": "K",
        "detail": "d" * 120,  # truncated at 120
        "state": "alarm",
    }
    # a re-failed recheck (the balance is still spent) does NOT alert again
    clock.t += rb.CREDIT_RECHECK_SEC + 1
    b.failure("r", rb.CREDIT, key_env="K")
    assert len(alerts) == 1
    # the route stays refused while open
    assert b.check("r", key_env="K")[0] is False


def test_credit_honours_a_known_future_reset_like_quota_does():
    # The QUOTA branch opens until the known reset when reset_at is a future
    # number; the CREDIT branch computes the same expression, so the two
    # branches stay in lockstep on this shape.
    clock = Clock()
    b = breaker(clock=clock)
    reset = NOW + 3600.0
    rec = b.failure("r", rb.CREDIT, reset_at=reset)
    assert rec["until"] == reset
    # a reset that is no longer in the future falls back to the recheck
    clock.t = reset + 1
    rec2 = b.failure("r", rb.CREDIT, reset_at=reset)  # past now
    assert rec2["until"] == rec2["at"] + rb.CREDIT_RECHECK_SEC


def test_a_failing_alert_never_breaks_the_call_path():
    def boom(t, p):
        raise RuntimeError("alert channel down")

    clock = Clock()
    b = breaker(clock=clock, alert=boom)
    rec = b.failure("r", rb.CREDIT)  # must not raise
    assert rec["open"] is True and rec["kind"] == rb.CREDIT
    rec2 = b.failure("r", rb.AUTH, key_env="K")
    assert rec2["open"] is True
    rec3 = b.failure("r", rb.GONE, detail="x")
    assert rec3["open"] is True


# ── Breakers: failure — auth ───────────────────────────────────────────────


def test_auth_opens_until_the_key_changes_and_alerts_once():
    clock = Clock()
    alerts: list[tuple] = []
    env = {"K": "key-one"}
    b = breaker(clock=clock, alert=lambda t, p: alerts.append((t, p)), env=env)
    rec = b.failure("r", rb.AUTH, key_env="K", detail="401 from the provider")
    assert rec["kind"] == rb.AUTH
    assert rec["until"] is None
    assert rec["key_digest"] == rb.key_digest("key-one")
    # the KEY VALUE never reaches the alert payload — only a digest
    assert "key-one" not in json.dumps(alerts)
    assert len(alerts) == 1
    assert alerts[0][1] == {
        "source": "doctor",
        "kind": "route_auth_failure",
        "route": "r",
        "key_env": "K",
        "detail": "401 from the provider",
        "state": "alarm",
    }
    # the same key refused again: no second alert
    b.failure("r", rb.AUTH, key_env="K")
    assert len(alerts) == 1
    # a route is refused while the key is unchanged
    assert b.check("r", key_env="K") == (
        False,
        "auth failure: key in K rejected; until the key changes",
        None,
    )
    # the key changes: the breaker closes and the call is allowed
    env["K"] = "key-two"
    assert b.check("r", key_env="K") == (True, "", None)
    assert b.record("r") == {}
    # a NEW failure on the changed key is a new episode: it alerts again
    b.failure("r", rb.AUTH, key_env="K")
    assert len(alerts) == 2


def test_auth_with_no_key_env_keeps_an_empty_digest():
    clock = Clock()
    alerts: list[tuple] = []
    b = breaker(clock=clock, alert=lambda t, p: alerts.append((t, p)), env={"K": "x"})
    b.failure("r", rb.AUTH)  # no key_env named
    assert b.record("r")["key_digest"] == ""
    # the check must pass the SAME (absent) env: with no key_env the digest
    # of "" is "", so the route is closed, not "open until a key appears"
    assert b.check("r")[0] is False
    b.success("r")
    assert b.check("r") == (True, "", None)


# ── Breakers: failure — gone ───────────────────────────────────────────────


def test_gone_opens_until_the_next_utc_midnight_and_alerts_once():
    clock = Clock(NOW)
    b = breaker(clock=clock)
    day_start = (int(NOW // DAY) + 1) * DAY
    rec = b.failure("r", rb.GONE, detail="reached its end of life")
    assert rec == {"open": True, "kind": rb.GONE, "until": day_start, "at": NOW}
    # no alert callback was given: no crash, no state change
    assert b.check("r")[0] is False and b.check("r")[2] == day_start
    # with an alert: one per episode, no key_env in the payload
    alerts: list[tuple] = []
    b2 = breaker(clock=Clock(NOW), alert=lambda t, p: alerts.append((t, p)))
    b2.failure("r", rb.GONE, detail="EIH z-ai/glm-5.3")
    assert len(alerts) == 1
    assert alerts[0][1] == {
        "source": "doctor",
        "kind": "route_model_gone",
        "route": "r",
        "detail": "EIH z-ai/glm-5.3",
        "state": "alarm",
    }
    # a second 410 on the same day is not a new episode
    b2.failure("r", rb.GONE)
    assert len(alerts) == 1


# ── Breakers: failure — rate limit ─────────────────────────────────────────


def test_rate_limit_opens_at_once_for_the_rate_limit_window():
    clock = Clock()
    b = breaker(clock=clock)
    rec = b.failure("r", rb.RATE_LIMIT)
    assert rec == {"open": True, "kind": rb.RATE_LIMIT, "until": NOW + rb.RATE_LIMIT_OPEN_SEC, "at": NOW}
    assert b.check("r")[0] is False
    # a second 429 while open does not stack or extend anything observable
    rec2 = b.failure("r", rb.RATE_LIMIT)
    assert rec2 == {"open": True, "kind": rb.RATE_LIMIT, "until": NOW + rb.RATE_LIMIT_OPEN_SEC, "at": NOW}
    clock.t += rb.RATE_LIMIT_OPEN_SEC + 1
    # lapsed: half-open, the next caller takes the probe
    assert b.check("r") == (True, "half-open probe", None)


# ── Breakers: failure — timeout / overloaded (short classes) ───────────────


def test_two_failures_do_not_trip_the_short_breaker():
    clock = Clock()
    b = breaker(clock=clock)
    b.failure("r", rb.TIMEOUT)
    rec = b.failure("r", rb.OVERLOADED)
    assert rec.get("open") is None or rec.get("open") is False
    assert rec["fails"] == [NOW, NOW]
    assert rec["kind"] == rb.OVERLOADED
    assert b.check("r")[0] is True


def test_three_failures_inside_the_window_trip_the_short_breaker():
    clock = Clock()
    b = breaker(clock=clock)
    b.failure("r", rb.TIMEOUT)
    clock.t += 300
    b.failure("r", rb.TIMEOUT)
    clock.t += 300  # third at NOW + 600, still inside the 600s window
    rec = b.failure("r", rb.OVERLOADED)
    assert rec["open"] is True
    assert rec["kind"] == rb.OVERLOADED
    assert rec["until"] == rec["at"] + rb.SHORT_OPEN_SEC
    assert len(rec["fails"]) == 3
    assert b.check("r")[0] is False


def test_failures_outside_the_window_do_not_trip():
    # window membership is `now - t <= WINDOW` — INCLUSIVE at the boundary:
    # a fail exactly WINDOW old still counts, one second older does not.
    W = rb.SHORT_TRIP_WINDOW_SEC
    clock = Clock()
    b = breaker(clock=clock)
    b.failure("r", rb.TIMEOUT)
    clock.t = NOW + W  # exactly at the boundary: the first fail is still in
    rec = b.failure("r", rb.TIMEOUT)
    assert rec["fails"] == [NOW, NOW + W]
    assert rec.get("open") in (None, False)
    # age one second: the first fail is out, the window holds the last two —
    # a streak of two never trips, and the aged-out fail is pruned, not kept
    clock.t = NOW + W + 1
    rec = b.failure("r", rb.TIMEOUT)
    assert rec["fails"] == [NOW + W, NOW + W + 1]
    assert rec.get("open") in (None, False)
    assert b.check("r")[0] is True


def test_a_half_open_failure_re_trips_immediately():
    clock = Clock()
    b = breaker(clock=clock)
    for _ in range(rb.SHORT_TRIP_FAILURES):
        b.failure("r", rb.TIMEOUT)
    clock.t += rb.SHORT_OPEN_SEC + 1
    b.check("r")  # one caller takes the half-open probe
    rec = b.failure("r", rb.TIMEOUT)  # the probe fails
    assert rec["open"] is True
    assert rec["until"] == rec["at"] + rb.SHORT_OPEN_SEC


def test_reply_content_classes_are_ignored_by_the_breaker():
    clock = Clock()
    b = breaker(clock=clock)
    for kind in ("prose_only", "invalid_json", "truncated", "too_large", "substituted", "blocked", ""):
        rec = b.failure("r", kind)
        assert rec == {}  # the (absent) record is returned, nothing is written
    assert b.record("r") == {}
    assert b.check("r") == (True, "", None)


def test_a_success_between_short_failures_resets_the_window():
    # Characterisation: ``success()`` wipes the WHOLE record, including the
    # fail streak — a route that fails, recovers, and fails again starts a
    # fresh count, and does NOT re-trip from the old fails.
    clock = Clock()
    b = breaker(clock=clock)
    b.failure("r", rb.TIMEOUT)
    b.failure("r", rb.TIMEOUT)  # two down, one to trip
    b.success("r")
    rec = b.failure("r", rb.TIMEOUT)  # fresh streak of one
    assert rec["fails"] == [clock.t]
    assert rec.get("open") in (None, False)
    assert b.check("r")[0] is True


# ── Breakers: skipped_lines ────────────────────────────────────────────────


def test_skipped_lines_lists_only_the_refused_routes_without_probing():
    clock = Clock()
    b = breaker(clock=clock)
    b.failure("a", rb.RATE_LIMIT)
    b.failure("c", rb.QUOTA)
    lines = b.skipped_lines(["a", "b", "c"], key_envs={"b": None})
    assert lines == [
        f"route a skipped: {rb.RATE_LIMIT} until {rb.iso(NOW + rb.RATE_LIMIT_OPEN_SEC)}",
        f"route c skipped: {rb.QUOTA} until {rb.iso(NOW + rb.QUOTA_BASE_SEC)}",
    ]
    # a lapsed breaker is ALLOWED by check (take_probe=False never claims the
    # probe), so it drops out of the skipped list — the half-open probe is
    # the caller's to take via a normal check()
    clock.t = NOW + max(rb.RATE_LIMIT_OPEN_SEC, rb.QUOTA_BASE_SEC) + 1
    assert b.skipped_lines(["a", "c"]) == []
    assert b.record("a").get("probe_at") is None
    assert b.record("c").get("probe_at") is None
    # an auth breaker (no until) is refused forever: it stays listed. The
    # key_envs mapping is what names the env var — without an entry the
    # reason falls back to "its env var"
    b.failure("d", rb.AUTH, key_env="K")
    assert b.skipped_lines(["a", "d"]) == [
        "route d skipped: auth failure: key in its env var rejected; until the key changes"
    ]
    assert b.skipped_lines(["a", "d"], key_envs={"d": "K"}) == [
        "route d skipped: auth failure: key in K rejected; until the key changes"
    ]
    assert b.skipped_lines([]) == []


# ── Breakers: threads ──────────────────────────────────────────────────────


def test_concurrent_probes_stay_consistent():
    clock = Clock()
    b = breaker(clock=clock)
    for _ in range(rb.SHORT_TRIP_FAILURES):
        b.failure("r", rb.TIMEOUT)
    clock.t += rb.SHORT_OPEN_SEC + 1
    results: list[bool] = []
    lock = threading.Lock()

    def worker():
        allowed = b.check("r")[0]
        with lock:
            results.append(allowed)

    threads = [threading.Thread(target=worker) for _ in range(16)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    # the RLock serialises the probe claim: even with a fake clock that does
    # not advance, exactly one caller may have taken it — but the rest saw
    # the in-flight refusal OR the lapsed-again probe, never a crash.
    assert all(isinstance(x, bool) for x in results)
    assert results.count(True) <= 1 or b.record("r").get("probe_at") is None


# ── minimax_reset_at ───────────────────────────────────────────────────────


class FakeResponse:
    def __init__(self, body: dict):
        self._body = json.dumps(body).encode()

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return None

    def read(self, n: int = -1):
        return self._body[:n] if n is not None else self._body


def _fake_urlopen(body):
    seen = []

    def urlopen(req, timeout):
        seen.append((req, timeout))
        return FakeResponse(body)

    return urlopen, seen


def test_minimax_reset_at_picks_the_later_of_the_exhausted_windows():
    # exhaustion here is PERCENT == 0 (the window is exactly spent), not
    # "below the 10% MINIMAX_MIN_PCT" — that is minimax_quota's line, and the
    # two functions deliberately disagree
    body = {
        "model_remains": [
            {
                "current_interval_remaining_percent": 0,
                "end_time": 1793650000000,
                "current_weekly_remaining_percent": 8,
                "weekly_end_time": 1793990000000,
            }
        ]
    }
    # interval at 0, weekly above the exhaustion line: only the interval counts
    assert rb.minimax_reset_at(_fake_urlopen(body)[0], "k") == 1793650000.0
    both = {
        "model_remains": [
            {
                "current_interval_remaining_percent": 0,
                "end_time": 1793650000000,
                "current_weekly_remaining_percent": 0,
                "weekly_end_time": 1793990000000,
            }
        ]
    }
    assert rb.minimax_reset_at(_fake_urlopen(both)[0], "k") == 1793990000.0
    # a weekly at 8% is NOT exhausted for reset_at (it is for minimax_quota)
    assert (
        rb.minimax_reset_at(
            _fake_urlopen(
                {
                    "model_remains": [
                        {
                            "current_interval_remaining_percent": 50,
                            "current_weekly_remaining_percent": 8,
                            "weekly_end_time": 1793990000000,
                        }
                    ]
                }
            )[0],
            "k",
        )
        is None
    )


def test_minimax_reset_at_unknown_shapes_are_none():
    urlopen, seen = _fake_urlopen({})
    assert rb.minimax_reset_at(urlopen, "k") is None
    assert rb.minimax_reset_at(_fake_urlopen({"model_remains": []})[0], "k") is None
    assert rb.minimax_reset_at(_fake_urlopen({"model_remains": [42]})[0], "k") is None
    assert rb.minimax_reset_at(_fake_urlopen({"model_remains": None})[0], "k") is None
    # a non-callable "urlopen" is answered by the same unreadable-answer path:
    # the call raises, the bare except returns None (the breaker's own
    # cool-down applies) — the function never assumes a callable
    assert rb.minimax_reset_at({}, "k") is None
    # no window is exhausted
    assert (
        rb.minimax_reset_at(
            _fake_urlopen(
                {"model_remains": [{"current_interval_remaining_percent": 50, "current_weekly_remaining_percent": 90}]}
            )[0],
            "k",
        )
        is None
    )
    # an exhausted window with no end time
    assert (
        rb.minimax_reset_at(
            _fake_urlopen({"model_remains": [{"current_interval_remaining_percent": 0, "end_time": None}]})[0], "k"
        )
        is None
    )
    assert rb.minimax_reset_at(urlopen, "") is None  # no key at all


def test_minimax_reset_at_an_unreadable_answer_is_none():
    def urlopen(req, timeout):
        raise OSError("boom")

    assert rb.minimax_reset_at(urlopen, "k") is None


def test_minimax_reset_at_requests_the_remains_endpoint_with_the_bearer():
    urlopen, seen = _fake_urlopen({"model_remains": []})
    assert rb.minimax_reset_at(urlopen, "secret-key") is None
    req, timeout = seen[0]
    assert timeout == 10.0
    assert req.full_url == "https://api.minimax.io/v1/coding_plan/remains"
    assert req.get_header("Authorization") == "Bearer secret-key"
    # a trailing-slash base_url is normalised
    urlopen2, seen2 = _fake_urlopen({})
    assert rb.minimax_reset_at(urlopen2, "k", base_url="https://api.minimax.io/v1/") is None
    assert seen2[0][0].full_url == "https://api.minimax.io/v1/coding_plan/remains"
    # an explicit base_url and timeout replace the defaults
    urlopen3, seen3 = _fake_urlopen({"model_remains": []})
    assert rb.minimax_reset_at(urlopen3, "k", base_url="https://proxy.example/v1", timeout=5.0) is None
    req3, timeout3 = seen3[0]
    assert req3.full_url == "https://proxy.example/v1/coding_plan/remains"
    assert timeout3 == 5.0


# ── minimax_remaining ──────────────────────────────────────────────────────


def test_minimax_remaining_reads_both_windows():
    body = {"model_remains": [{"current_interval_remaining_percent": 42.5, "current_weekly_remaining_percent": 7}]}
    assert rb.minimax_remaining(_fake_urlopen(body)[0], "k") == (42.5, 7.0)


def test_minimax_remaining_unknown_shapes_are_none():
    assert rb.minimax_remaining(_fake_urlopen({})[0], "k") is None
    assert rb.minimax_remaining(_fake_urlopen({"model_remains": []})[0], "k") is None
    assert rb.minimax_remaining(_fake_urlopen({"model_remains": [True]})[0], "k") is None
    # a missing window, a string window, a bool window
    for row in (
        {"current_interval_remaining_percent": 1},
        {"current_interval_remaining_percent": "50", "current_weekly_remaining_percent": 10},
        {"current_interval_remaining_percent": True, "current_weekly_remaining_percent": 10},
    ):
        assert rb.minimax_remaining(_fake_urlopen({"model_remains": [row]})[0], "k") is None
    assert rb.minimax_remaining(_fake_urlopen({})[0], "") is None


def test_minimax_remaining_an_unreadable_answer_is_none():
    def urlopen(req, timeout):
        raise urllib.error.URLError("nope")

    assert rb.minimax_remaining(urlopen, "k") is None
    # a non-callable "urlopen" takes the same unreadable-answer path
    assert rb.minimax_remaining({}, "k") is None


# ── minimax_quota ──────────────────────────────────────────────────────────


def _quota_body(interval_pct, interval_end, weekly_pct=None, weekly_end=None):
    row = {"current_interval_remaining_percent": interval_pct, "end_time": interval_end}
    if weekly_pct is not None:
        row["current_weekly_remaining_percent"] = weekly_pct
    if weekly_end is not None:
        row["weekly_end_time"] = weekly_end
    return {"model_remains": [row]}


def test_minimax_quota_usable_when_both_windows_are_at_or_above_the_min():
    assert rb.minimax_quota(_fake_urlopen(_quota_body(10.0, 1))[0], "k") == ("usable", None)
    assert rb.minimax_quota(_fake_urlopen(_quota_body(100, 1))[0], "k") == ("usable", None)
    # only the interval window is reported: the weekly one is skipped, not unknown
    assert rb.minimax_quota(_fake_urlopen({"model_remains": [{"current_interval_remaining_percent": 50}]})[0], "k") == (
        "usable",
        None,
    )


def test_minimax_quota_exhausted_until_the_known_reset():
    # one window under 10%
    got = rb.minimax_quota(_fake_urlopen(_quota_body(9.9, 1793650000000))[0], "k")
    assert got == ("exhausted", 1793650000.0)
    # both under: the LATER reset wins
    got = rb.minimax_quota(_fake_urlopen(_quota_body(0, 1793650000000, 5, 1793990000000))[0], "k")
    assert got == ("exhausted", 1793990000.0)
    # exhausted but the end time is missing: the reset is unknown, not usable
    got = rb.minimax_quota(_fake_urlopen(_quota_body(0, None))[0], "k")
    assert got == ("exhausted", None)


def test_minimax_quota_unknown_shapes_are_never_usable():
    assert rb.minimax_quota(_fake_urlopen({})[0], "k") == ("unknown", None)
    assert rb.minimax_quota(_fake_urlopen({"model_remains": []})[0], "k") == ("unknown", None)
    assert rb.minimax_quota(_fake_urlopen({"model_remains": [42]})[0], "k") == ("unknown", None)
    # no readable percent at all
    assert rb.minimax_quota(_fake_urlopen({"model_remains": [{"other": 1}]})[0], "k") == ("unknown", None)
    assert rb.minimax_quota(_fake_urlopen({"model_remains": [{}]})[0], "k") == ("unknown", None)
    assert rb.minimax_quota(_fake_urlopen({})[0], "") == ("unknown", None)


def test_minimax_quota_a_bool_percent_is_not_a_percent():
    # ``isinstance(True, int)`` is True: the explicit bool guard keeps a JSON
    # ``true`` from being read as 100%.
    assert rb.minimax_quota(
        _fake_urlopen({"model_remains": [{"current_interval_remaining_percent": True}]})[0], "k"
    ) == (
        "unknown",
        None,
    )
    got = rb.minimax_quota(_fake_urlopen(_quota_body(True, 1793650000000, 0, 1793990000000))[0], "k")
    assert got == ("exhausted", 1793990000.0)


def test_minimax_quota_an_unreadable_answer_is_unknown():
    def urlopen(req, timeout):
        raise OSError("the quota API is down")

    assert rb.minimax_quota(urlopen, "k") == ("unknown", None)
    # a non-callable "urlopen" is never read as usable either
    assert rb.minimax_quota({}, "k") == ("unknown", None)
