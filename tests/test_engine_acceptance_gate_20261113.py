"""Acceptance suite for the bus gate (``hive.engine.bus_gate``), dry_run and enforce (lane B, 2026-11-13).

Pins what the gate does TODAY so lane A's flip of HIVE_ENGINE_GATE from dry_run to enforce has a
regression suite. Facts the flip depends on (each is a test below):

* dry_run never blocks: the verdict is always returned, the check is recorded.
* enforce blocks (returns None) on EVERY non-valid envelope, including ``no_envelope``. A host with
  no signing key or no engine sends no (or an unsigned) envelope, so enforce blocks every keyless
  host: 253 of the 861 dry-run reviews. This is the main rollout risk.
* enforce blocks a head mismatch with the plain ``same_head`` rule unless the caller passes
  ``head_matches=`` (an approve verdict only), the seam for accepting a verdict-only descendant of the
  reviewed head; the doctor_head_match rule is not wired into the bus call site yet.
* job_id / repo / engine_version are checked only when the caller passes ``expect_job_id=``,
  ``expect_repo=``, ``min_engine_version=`` (or HIVE_ENGINE_MIN_VERSION); unset keeps the old behaviour.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import engine_acceptance_fixtures as fx  # noqa: E402

from hive.engine import bus_gate  # noqa: E402
from hive.engine import envelope as env_mod  # noqa: E402

MODES = ("dry_run", "enforce")


def decide(mode, child, tmp_path, **kw):
    out, check, _ = fx.gate(mode, child, tmp_path, **kw)
    return ("pass" if out is not None else "block"), check


def expect(mode, blocked_in_enforce):
    """dry_run always passes; enforce passes only when the row is not in the blocked set."""
    return "block" if (mode == "enforce" and blocked_in_enforce) else "pass"


# (1) valid ------------------------------------------------------------------------------------


@pytest.mark.parametrize("mode", MODES)
def test_valid_signed_envelope_for_the_right_head_passes(mode, tmp_path):
    decision, check = decide(mode, fx.child_result(fx.mint_review_envelope()), tmp_path)
    assert decision == "pass"
    assert (
        check["valid"] is True and check["signed"] is True and check["reason"] == "ok"
    )
    assert check["mode"] == mode and check["host"] == fx.HOST


@pytest.mark.parametrize("mode", MODES)
def test_abbreviated_head_of_seven_or_more_matches_shorter_does_not(mode, tmp_path):
    child = fx.child_result(fx.mint_review_envelope(head=fx.HEAD[:12]))
    assert decide(mode, child, tmp_path)[0] == "pass"
    child = fx.child_result(fx.mint_review_envelope(head=fx.HEAD[:6]))
    decision, check = decide(mode, child, tmp_path)
    assert decision == expect(mode, True) and check["valid"] is False


# (2) no_envelope ------------------------------------------------------------------------------

NO_ENVELOPE_CHILDREN = {
    "no field": lambda: {"reviewer": {"verdict": "approve", "model": "m"}},
    "none": lambda: {"reviewer": {}, "review_envelope": None},
    "string": lambda: {"review_envelope": "signed-by-hydra"},
    "empty result": lambda: {},
}


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("name", sorted(NO_ENVELOPE_CHILDREN))
def test_no_envelope_dry_run_records_enforce_BLOCKS(mode, name, tmp_path):
    """MAIN ROLLOUT RISK. A host without a key/engine sends no envelope; enforce returns None for it.

    dry_run: verdict kept, reason ``no_envelope`` recorded. enforce (current code): the verdict is
    refused, the row never completes. 253 of the 861 dry-run reviews were this class.
    """
    decision, check = decide(mode, NO_ENVELOPE_CHILDREN[name](), tmp_path)
    assert decision == expect(mode, True)
    assert (
        check["reason"] == "no_envelope"
        and check["signed"] is False
        and check["valid"] is False
    )


@pytest.mark.parametrize("mode", MODES)
def test_keyless_host_envelope_is_key_unknown_and_enforce_blocks(mode, tmp_path):
    """A host whose key the bus does not hold (signed with its own key) is key_unknown."""
    env = fx.mint_review_envelope(host=fx.KEYLESS_HOST, key=fx.OTHER_KEY)
    decision, check = decide(mode, fx.child_result(env), tmp_path)
    assert decision == expect(mode, True)
    assert check["reason"] == "key_unknown" and check["signed"] is True


@pytest.mark.parametrize("mode", MODES)
def test_empty_key_directory_makes_every_host_key_unknown(mode, tmp_path):
    """No keys installed on the bus: even a correctly signed envelope is refused by enforce."""
    child = fx.child_result(fx.mint_review_envelope())
    decision, check = decide(mode, child, tmp_path, keys={})
    assert decision == expect(mode, True) and check["reason"] == "key_unknown"


# (3) invalid signature ------------------------------------------------------------------------

TAMPERS = {
    "verdict flipped": lambda e: e["sections"]["verdict"].update(verdict="approve_all"),
    "model swapped": lambda e: e["sections"]["verdict"].update(model="deepseek-flash"),
    "head_sha changed": lambda e: e.update(head_sha="d" * 40),
    "repo changed": lambda e: e.update(repo="other"),
    "outcome changed": lambda e: env_mod.set_outcome(e, "reviewer_unavailable"),
    "hmac garbage": lambda e: e[env_mod.RESULT_FIELD].update(hmac="0" * 64),
}


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("name", sorted(TAMPERS))
def test_tampered_field_is_rejected(mode, name, tmp_path):
    child = fx.child_result(fx.tampered(fx.mint_review_envelope(), TAMPERS[name]))
    # delivered_head=None so a head change can only fail on the signature
    decision, check = decide(mode, child, tmp_path, delivered_head=None)
    assert decision == expect(mode, True)
    assert check["signed"] is True and check["valid"] is False
    assert check["reason"] == "envelope HMAC validation failed"


@pytest.mark.parametrize("mode", MODES)
def test_wrong_key_is_rejected_as_key_id_mismatch(mode, tmp_path):
    """Signed with another key but claiming the host that has TEST_KEY: its key_id is not the host key's."""
    child = fx.child_result(fx.mint_review_envelope(key=fx.OTHER_KEY))
    decision, check = decide(mode, child, tmp_path)
    assert decision == expect(mode, True)
    assert check["reason"] == "envelope key_id does not match the verification key"


@pytest.mark.parametrize("mode", MODES)
def test_forged_key_id_with_a_wrong_key_signature_is_a_hmac_failure(mode, tmp_path):
    """Right key_id (public, derivable), signature made with another key."""
    env = fx.mint_review_envelope()
    env["key_id"] = env_mod.key_id_for(fx.TEST_KEY)
    env[env_mod.RESULT_FIELD]["hmac"] = env_mod.sign(env, fx.OTHER_KEY)
    decision, check = decide(mode, fx.child_result(env), tmp_path)
    assert decision == expect(mode, True)
    assert check["reason"] == "envelope HMAC validation failed"


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("key_id", ["", "0000000000000000", "not-a-key-id"])
def test_wrong_or_unknown_key_id_is_rejected(mode, key_id, tmp_path):
    env = fx.mint_review_envelope()
    env["key_id"] = key_id
    env[env_mod.RESULT_FIELD]["hmac"] = env_mod.sign(
        env, fx.TEST_KEY
    )  # signature itself is by the right key
    decision, check = decide(mode, fx.child_result(env), tmp_path)
    assert decision == expect(mode, True)
    assert check["reason"] == "envelope key_id does not match the verification key"


# (4) unsigned ---------------------------------------------------------------------------------


@pytest.mark.parametrize("mode", MODES)
def test_unsigned_envelope_a_keyless_worker_attaches(mode, tmp_path):
    """A worker with no key still attaches a well-formed envelope with an empty hmac: signed False, bad_shape."""
    env = fx.mint_review_envelope(key=None)
    assert env[env_mod.RESULT_FIELD]["hmac"] == ""
    decision, check = decide(mode, fx.child_result(env), tmp_path)
    assert decision == expect(mode, True)
    assert check["signed"] is False and check["reason"].startswith("bad_shape")


@pytest.mark.parametrize("mode", MODES)
def test_unsigned_envelope_is_counted_unsigned_not_invalid(mode, tmp_path):
    _, _, stats = fx.gate(
        mode, fx.child_result(fx.mint_review_envelope(key=None)), tmp_path
    )
    counts = json.loads(stats.read_text())
    assert counts["unsigned"] == 1 and counts["invalid"] == 0 and counts["valid"] == 0


# (5) head_sha ---------------------------------------------------------------------------------


@pytest.mark.parametrize("mode", MODES)
def test_envelope_head_differs_from_delivered_head(mode, tmp_path):
    child = fx.child_result(fx.mint_review_envelope(head="d" * 40))
    decision, check = decide(mode, child, tmp_path)
    assert decision == expect(mode, True)
    assert check["signed"] is True and check["valid"] is False
    assert check["reason"] == "envelope head_sha does not match the delivered head"


@pytest.mark.parametrize("mode", MODES)
def test_without_a_delivered_head_the_envelope_is_not_head_bound(mode, tmp_path):
    """PIN: delivered_head None/'' skips the head check (a caller that cannot name the head is not blocked)."""
    child = fx.child_result(fx.mint_review_envelope(head="d" * 40))
    for head in (None, ""):
        assert decide(mode, child, tmp_path, delivered_head=head)[0] == "pass"


@pytest.mark.parametrize("mode", MODES)
def test_verdict_only_descendant_head_is_blocked_by_the_gate_today(mode, tmp_path):
    """PIN (lane A must know): the gate uses same_head only. An envelope for R is checked against delivered T,
    where R is T plus the review's own verdict commit: enforce BLOCKS it. doctor_head_match would count it approved."""
    graph = fx.make_head_graph(tmp_path)
    child = fx.child_result(fx.mint_review_envelope(head=graph["verdict_child"]))
    decision, check = decide(mode, child, tmp_path, delivered_head=graph["tip"])
    assert decision == expect(mode, True)
    assert check["reason"] == "envelope head_sha does not match the delivered head"


def test_enforce_should_accept_a_verdict_only_descendant(tmp_path):
    graph = fx.make_head_graph(tmp_path)
    child = fx.child_result(fx.mint_review_envelope(head=graph["verdict_child"]))
    decision, _ = decide(
        "enforce",
        child,
        tmp_path,
        delivered_head=graph["tip"],
        head_matches=lambda envelope_head, delivered: (
            envelope_head == graph["verdict_child"]
        ),
    )
    assert decision == "pass"


def screen_verdict(mode, child, verdict, tmp_path, **kw):
    """``bus_gate.screen`` with an explicit caller verdict (the unsigned one the reconcile reads)."""
    out = bus_gate.screen(
        verdict,
        child,
        delivered_head=kw.pop("delivered_head", fx.HEAD),
        keys=fx.KEYS,
        env={"HIVE_ENGINE_GATE": mode},
        stats_path=Path(tmp_path) / "gate-stats.json",
        **kw,
    )
    return ("pass" if out is not None else "block"), child.get(bus_gate.CHECK_FIELD)


def test_head_matches_is_not_used_for_a_non_approve_verdict(tmp_path):
    graph = fx.make_head_graph(tmp_path)
    child = fx.child_result(
        fx.mint_review_envelope(head=graph["verdict_child"], verdict="request_changes")
    )
    child["reviewer"]["verdict"] = "request_changes"
    hook = _Recorder(True)
    decision, _ = screen_verdict(
        "enforce",
        child,
        {"verdict": "request_changes", "head": graph["verdict_child"]},
        tmp_path,
        delivered_head=graph["tip"],
        head_matches=hook,
    )
    assert hook.calls == []
    # the bus line binds the head for an approve only, so a request_changes of another head passes
    assert decision == "pass"


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize(
    "signed_word,claimed",
    [
        ("request_changes", "approve"),
        ("approved", "approve"),
        ("lgtm", "approve"),
        ("approve", "request_changes"),
        ("comment", "approve"),
        ("request_changes", 7),
        ("approve", None),
    ],
)
@pytest.mark.parametrize("head", [fx.HEAD, "d" * 40], ids=["head-ok", "head-mismatch"])
def test_a_verdict_word_that_differs_from_the_signed_one_is_refused(
    mode, signed_word, claimed, head, tmp_path
):
    """The caller's verdict is unsigned: it must name the word the signed envelope names, whatever the head
    (an envelope request_changes for another head with a child that says approve must BLOCK, not pass unbound)."""
    env = fx.mint_review_envelope(head=head, verdict=signed_word)
    child = fx.child_result(env)
    decision, check = screen_verdict(
        mode, child, {"verdict": claimed, "head": fx.HEAD}, tmp_path
    )
    assert decision == expect(mode, True)
    if head != fx.HEAD:
        assert check["valid"] is False
        return
    assert (
        check["valid"] is False
        and "differs from the reported verdict" in check["reason"]
    )
    assert repr(signed_word) in check["reason"]


def test_matching_verdict_words_ignore_case_and_padding(tmp_path):
    child = fx.child_result(fx.mint_review_envelope(verdict="approve"))
    decision, check = screen_verdict(
        "enforce", child, {"verdict": " APPROVE ", "head": fx.HEAD}, tmp_path
    )
    assert decision == "pass" and check["valid"] is True
    child = fx.child_result(fx.mint_review_envelope(verdict="request_changes"))
    decision, _ = screen_verdict(
        "enforce", child, {"verdict": "Request-Changes", "head": fx.HEAD}, tmp_path
    )
    assert decision == "pass"


@pytest.mark.parametrize("matcher", ["no", "raises"])
def test_head_matches_false_or_raising_blocks(matcher, tmp_path):
    graph = fx.make_head_graph(tmp_path)
    child = fx.child_result(fx.mint_review_envelope(head=graph["code_child"]))

    def boom(envelope_head, delivered):
        raise RuntimeError("git gone")

    decision, check = decide(
        "enforce",
        child,
        tmp_path,
        delivered_head=graph["tip"],
        head_matches=(lambda a, b: False) if matcher == "no" else boom,
    )
    assert decision == "block"
    assert check["reason"] == "envelope head_sha does not match the delivered head"


def test_head_matches_does_not_rescue_a_bad_signature(tmp_path):
    graph = fx.make_head_graph(tmp_path)
    env = fx.mint_review_envelope(head=graph["verdict_child"])
    env["head_sha"] = graph["tip"]  # edited after signing
    hook = _Recorder(True)
    decision, check = decide(
        "enforce",
        fx.child_result(env),
        tmp_path,
        delivered_head=graph["tip"],
        head_matches=hook,
    )
    assert decision == "block" and check["reason"] == "envelope HMAC validation failed"
    assert hook.calls == []


class _Recorder:
    """A head_matches hook that records calls and returns ``result``."""

    def __init__(self, result=True):
        self.result = result
        self.calls = []

    def __call__(self, envelope_head, delivered):
        self.calls.append((envelope_head, delivered))
        return self.result


@pytest.mark.parametrize(
    "bad",
    [1, "True", "False", "yes", [1], object(), None, 0, 1.0],
    ids=lambda v: type(v).__name__ + repr(v)[:12],
)
def test_head_matches_must_return_exactly_true(bad, tmp_path):
    graph = fx.make_head_graph(tmp_path)
    child = fx.child_result(fx.mint_review_envelope(head=graph["verdict_child"]))
    decision, check = decide(
        "enforce",
        child,
        tmp_path,
        delivered_head=graph["tip"],
        head_matches=_Recorder(bad),
    )
    assert decision == "block" and check["valid"] is False
    assert type(bad).__name__ in check["reason"]


def test_head_matches_awaitable_is_closed_and_refused(tmp_path):
    closed = []

    class Awaitable:
        def __await__(self):
            yield

        def close(self):
            closed.append(True)

    async def coro(envelope_head, delivered):
        return True

    graph = fx.make_head_graph(tmp_path)
    child = fx.child_result(fx.mint_review_envelope(head=graph["verdict_child"]))
    decision, check = decide(
        "enforce",
        child,
        tmp_path,
        delivered_head=graph["tip"],
        head_matches=lambda a, b: Awaitable(),
    )
    assert decision == "block" and closed == [True]
    assert "Awaitable" in check["reason"]
    child = fx.child_result(fx.mint_review_envelope(head=graph["verdict_child"]))
    decision, check = decide(
        "enforce", child, tmp_path, delivered_head=graph["tip"], head_matches=coro
    )
    assert decision == "block" and "coroutine" in check["reason"]


@pytest.mark.parametrize("head", ["", "abc123", "x" * 6])
def test_head_matches_is_not_called_for_an_empty_or_short_envelope_head(head, tmp_path):
    hook = _Recorder(True)
    env = fx.mint_review_envelope(head=head)
    decision, check = decide(
        "enforce", fx.child_result(env), tmp_path, head_matches=hook
    )
    assert decision == "block" and hook.calls == []
    assert "head_sha" in check["reason"]


def test_head_matches_is_not_called_without_an_envelope_head_field(tmp_path):
    hook = _Recorder(True)
    env = fx.mint_review_envelope()
    env.pop("head_sha", None)
    env = fx.resign(env)
    decision, _ = decide("enforce", fx.child_result(env), tmp_path, head_matches=hook)
    assert decision == "block" and hook.calls == []


def _tampered():
    env = fx.mint_review_envelope()
    env["diff_sha256"] = "f" * 64  # edited after signing
    return env


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize(
    "make",
    [
        _tampered,
        lambda: fx.mint_review_envelope(host=fx.KEYLESS_HOST, key=None),
        lambda: fx.mint_review_envelope(key=None),
        lambda: fx.mint_review_envelope(host=fx.KEYLESS_HOST),
    ],
    ids=["tampered", "keyless-unsigned", "unsigned", "key-unknown"],
)
def test_head_matches_is_never_called_before_the_signature_verifies(
    mode, make, tmp_path
):
    hook = _Recorder(True)
    child = fx.child_result(make())
    decision, check = decide(mode, child, tmp_path, head_matches=hook)
    assert hook.calls == [] and check["valid"] is False
    assert decision == expect(mode, True)


@pytest.mark.parametrize("head", [None, ""])
def test_an_approve_with_no_delivered_head_is_refused_once_head_matches_is_given(
    head, tmp_path
):
    """The caller opted into the head seam: an approve is never silently left unbound, and the hook is not asked."""
    hook = _Recorder(True)
    child = fx.child_result(fx.mint_review_envelope(head="d" * 40))
    decision, check = decide(
        "enforce", child, tmp_path, delivered_head=head, head_matches=hook
    )
    assert decision == "block" and hook.calls == []
    assert "without a delivered head" in check["reason"]
    # without the seam the old behaviour stands (see test_without_a_delivered_head_the_envelope_is_not_head_bound)
    child = fx.child_result(fx.mint_review_envelope(head="d" * 40))
    assert decide("enforce", child, tmp_path, delivered_head=head)[0] == "pass"


@pytest.mark.parametrize("word", ["APPROVE", " Approve ", "approve"])
def test_verdict_word_is_case_insensitive_for_head_matches(word, tmp_path):
    graph = fx.make_head_graph(tmp_path)
    hook = _Recorder(True)
    child = fx.child_result(
        fx.mint_review_envelope(head=graph["verdict_child"], verdict=word)
    )
    decision, _ = decide(
        "enforce", child, tmp_path, delivered_head=graph["tip"], head_matches=hook
    )
    assert decision == "pass" and len(hook.calls) == 1


# (6) family -----------------------------------------------------------------------------------

PAIRS = [(a, r) for a in sorted(fx.FAMILY_MODELS) for r in sorted(fx.FAMILY_MODELS)]


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("author,reviewer", PAIRS)
def test_family_matrix(mode, author, reviewer, tmp_path):
    child = fx.child_result(fx.mint_review_envelope(model=fx.FAMILY_MODELS[reviewer]))
    decision, check = decide(mode, child, tmp_path, author_family=author)
    same = author == reviewer
    assert decision == expect(mode, same)
    assert check["valid"] is (not same) and check["family_ok"] is (not same)
    if same:
        assert check["reason"].startswith("reviewer family")


@pytest.mark.parametrize("mode", MODES)
def test_meta_reviewer_on_meta_author_is_refused_by_enforce(mode, tmp_path):
    """The 2 production same-family rows: muse-spark author + a meta reviewer."""
    child = fx.child_result(fx.mint_review_envelope(model="muse-spark-1.3-contributor"))
    decision, check = decide(
        mode, child, tmp_path, author_family=fx.review_queue.family_of("muse-spark-1.3")
    )
    assert decision == expect(mode, True) and check["family_ok"] is False


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("model", ["mystery-model-9", "(failed)", "auto", "unknown"])
def test_unknown_or_placeholder_reviewer_is_not_a_family(mode, model, tmp_path):
    """An unnamed/unknown reviewer has no family, so with a known author family enforce refuses it."""
    child = fx.child_result(fx.mint_review_envelope(model=model))
    decision, check = decide(mode, child, tmp_path, author_family="deepseek")
    assert decision == expect(mode, True) and check["family_ok"] is False


@pytest.mark.parametrize("mode", MODES)
def test_verdict_naming_no_model_is_invalid(mode, tmp_path):
    child = fx.child_result(fx.mint_review_envelope(model=""))
    decision, check = decide(mode, child, tmp_path, author_family="deepseek")
    assert (
        decision == expect(mode, True) and check["reason"] == "verdict names no model"
    )


@pytest.mark.parametrize("mode", MODES)
def test_unknown_author_family_skips_the_family_check(mode, tmp_path):
    """PIN: no author_family (author model unknown to the bus) means no family comparison, enforce passes."""
    child = fx.child_result(fx.mint_review_envelope(model=fx.FAMILY_MODELS["deepseek"]))
    decision, check = decide(mode, child, tmp_path, author_family=None)
    assert decision == "pass" and check["family_ok"] is None


# (7) replay / job / repo ----------------------------------------------------------------------


@pytest.mark.parametrize("mode", MODES)
def test_envelope_for_another_job_or_repo_is_accepted_today(mode, tmp_path):
    """PIN (gap): the gate never compares envelope job_id/repo to the row, so a valid envelope minted for
    another job at the same head replays. Mitigated only by the head binding."""
    for kw in ({"job_id": "someone-elses-job"}, {"repo": "another-repo"}):
        child = fx.child_result(fx.mint_review_envelope(**kw))
        assert decide(mode, child, tmp_path)[0] == "pass"


@pytest.mark.parametrize(
    "kw", [{"expect_job_id": "the-real-job"}, {"expect_repo": "the-real-repo"}]
)
def test_enforce_should_refuse_a_replayed_envelope(kw, tmp_path):
    child = fx.child_result(fx.mint_review_envelope())
    decision, check = decide("enforce", child, tmp_path, **kw)
    assert decision == "block"
    assert check["valid"] is False and check["signed"] is True
    assert next(iter(kw)).removeprefix("expect_") in check["reason"]


def test_matching_job_id_and_repo_pass(tmp_path):
    child = fx.child_result(fx.mint_review_envelope())
    kw = {"expect_job_id": fx.JOB_ID, "expect_repo": fx.REPO}
    assert decide("enforce", child, tmp_path, **kw)[0] == "pass"


def test_replay_check_comes_after_the_signature(tmp_path):
    """A forged envelope for the wrong job reports the signature failure, not the replay."""
    env = fx.mint_review_envelope()
    env["job_id"] = "someone-else"
    _, check = decide(
        "enforce", fx.child_result(env), tmp_path, expect_job_id=fx.JOB_ID
    )
    assert check["reason"] == "envelope HMAC validation failed"


@pytest.mark.parametrize("kw", [{"expect_job_id": ""}, {"expect_repo": ""}])
def test_an_empty_expectation_is_refused_not_matched(kw, tmp_path):
    child = fx.child_result(fx.mint_review_envelope())
    decision, check = decide("enforce", child, tmp_path, **kw)
    assert decision == "block" and "empty" in check["reason"]


@pytest.mark.parametrize("field", ["job_id", "repo"])
@pytest.mark.parametrize("value", ["", None])
def test_an_envelope_without_job_or_repo_fails_an_expectation(field, value, tmp_path):
    env = fx.mint_review_envelope()
    env[field] = value
    env = fx.resign(env)
    kw = {f"expect_{field}": "the-real-one"}
    decision, check = decide("enforce", fx.child_result(env), tmp_path, **kw)
    assert decision == "block" and field in check["reason"]


# (8) schema / engine version ------------------------------------------------------------------


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize(
    "schema", ["hive-review/v0", "hive-review/v2", "", "hive-delivery/v2"]
)
def test_unknown_schema_version_is_bad_shape_even_when_correctly_signed(
    mode, schema, tmp_path
):
    env = fx.mint_review_envelope(
        schema_version=schema
    )  # signed AFTER the schema was set
    decision, check = decide(mode, fx.child_result(env), tmp_path)
    assert decision == expect(mode, True)
    assert (
        check["reason"].startswith("bad_shape: envelope unsupported")
        or "schema_version" in check["reason"]
    )


@pytest.mark.parametrize("mode", MODES)
def test_delivery_schema_is_accepted_in_the_review_slot(mode, tmp_path):
    """PIN: KNOWN_SCHEMAS holds both; the gate does not require schema == hive-review/v1."""
    env = fx.mint_review_envelope(schema_version=env_mod.DELIVERY_SCHEMA_VERSION)
    assert decide(mode, fx.child_result(env), tmp_path)[0] == "pass"


@pytest.mark.parametrize("mode", MODES)
def test_missing_engine_version_is_bad_shape(mode, tmp_path):
    env = fx.mint_review_envelope()
    env[env_mod.RESULT_FIELD]["engine_version"] = ""
    resign(env)
    decision, check = decide(mode, fx.child_result(env), tmp_path)
    assert (
        decision == expect(mode, True) and "missing engine_version" in check["reason"]
    )


@pytest.mark.parametrize("mode", MODES)
def test_any_nonempty_engine_version_is_accepted_today(mode, tmp_path):
    """PIN: engine_version is signed but never compared; an ancient or future engine verifies."""
    for version in ("0.0.1", "99.0.0", "garbage"):
        child = fx.child_result(fx.mint_review_envelope(engine_version=version))
        assert decide(mode, child, tmp_path)[0] == "pass"


def test_enforce_should_refuse_an_engine_version_below_the_floor(tmp_path):
    child = fx.child_result(fx.mint_review_envelope(engine_version="0.0.1"))
    decision, check = decide("enforce", child, tmp_path, min_engine_version="1.0.0")
    assert decision == "block"
    assert check["valid"] is False and "below the floor" in check["reason"]


@pytest.mark.parametrize(
    "version,floor,ok",
    [
        ("hive-engine/0.1.0", "0.1.0", True),
        ("hive-engine/0.1.0", "hive-engine/0.1.0", True),
        ("hive-engine/0.10.0", "0.9.9", True),  # numeric, not lexical
        ("hive-engine/0.9.9", "0.10.0", False),
        ("hive-engine/1.0", "1.0.0", True),
        ("hive-engine/0.1.0", "0.1.1", False),
        ("hive-engine/0.1.0", "", True),
        ("garbage", "0.1.0", False),
        ("hive-engine/1.x.0", "0.1.0", False),
        ("hive-engine/", "0.1.0", False),
        ("x/y/2.0.0", "0.1.0", False),  # only the literal hive-engine/ prefix is read
        ("other/2.0.0", "0.1.0", False),
        ("hive-engine/hive-engine/2.0.0", "0.1.0", False),
    ],
)
def test_min_engine_version_comparison(version, floor, ok, tmp_path):
    child = fx.child_result(fx.mint_review_envelope(engine_version=version))
    decision, check = decide("enforce", child, tmp_path, min_engine_version=floor)
    assert decision == ("pass" if ok else "block")
    if not ok:
        assert "engine_version" in check["reason"]


def test_unparseable_floor_fails_closed_and_names_the_floor(tmp_path):
    child = fx.child_result(fx.mint_review_envelope())
    decision, check = decide("enforce", child, tmp_path, min_engine_version="new")
    assert decision == "block" and "floor" in check["reason"]


def test_min_engine_version_is_read_from_the_environment(tmp_path):
    child = fx.child_result(fx.mint_review_envelope(engine_version="hive-engine/0.0.9"))
    env = {"HIVE_ENGINE_GATE": "enforce", "HIVE_ENGINE_MIN_VERSION": "0.1.0"}
    stats = tmp_path / "s.json"
    out = bus_gate.screen(
        dict(fx.VERDICT),
        child,
        delivered_head=fx.HEAD,
        keys=fx.KEYS,
        env=env,
        stats_path=stats,
    )
    assert out is None and "below the floor" in child[bus_gate.CHECK_FIELD]["reason"]
    # an explicit argument wins over the environment
    child = fx.child_result(fx.mint_review_envelope(engine_version="hive-engine/0.0.9"))
    out = bus_gate.screen(
        dict(fx.VERDICT),
        child,
        delivered_head=fx.HEAD,
        keys=fx.KEYS,
        env=env,
        stats_path=stats,
        min_engine_version="0.0.1",
    )
    assert out is not None


@pytest.mark.parametrize("big", ["9" * 5000, "1." + "9" * 5000, "9" * 10])
def test_a_huge_version_part_never_raises_and_fails_closed(big, tmp_path):
    child = fx.child_result(fx.mint_review_envelope(engine_version=big))
    decision, check = decide("enforce", child, tmp_path, min_engine_version="0.1.0")
    assert decision == "block" and "unparseable" in check["reason"]
    child = fx.child_result(fx.mint_review_envelope())
    decision, check = decide("enforce", child, tmp_path, min_engine_version=big)
    assert decision == "block" and "floor" in check["reason"]
    assert len(check["reason"]) < 200


def test_an_empty_min_engine_version_does_not_skip_the_env_floor(tmp_path):
    child = fx.child_result(fx.mint_review_envelope(engine_version="hive-engine/0.0.9"))
    env = {"HIVE_ENGINE_GATE": "enforce", "HIVE_ENGINE_MIN_VERSION": "0.1.0"}
    out = bus_gate.screen(
        dict(fx.VERDICT),
        child,
        delivered_head=fx.HEAD,
        keys=fx.KEYS,
        env=env,
        stats_path=tmp_path / "s.json",
        min_engine_version="",
    )
    assert out is None and "below the floor" in child[bus_gate.CHECK_FIELD]["reason"]


def test_dry_run_records_a_floor_violation_but_passes(tmp_path):
    child = fx.child_result(fx.mint_review_envelope(engine_version="0.0.1"))
    decision, check = decide("dry_run", child, tmp_path, min_engine_version="1.0.0")
    assert decision == "pass" and check["valid"] is False


def resign(env):
    return fx.resign(env)


# gate modes -----------------------------------------------------------------------------------


def test_off_and_unknown_modes_do_nothing(tmp_path):
    for value in (None, "off", "bogus", "ENFORCE ", "Dry_Run"):
        env = {} if value is None else {"HIVE_ENGINE_GATE": value}
        expected = {"enforce": "enforce", "dry_run": "dry_run"}.get(
            (value or "").strip().lower(), "off"
        )
        assert bus_gate.mode(env) == expected


def test_dry_run_records_the_check_on_the_child_and_never_mutates_the_verdict(tmp_path):
    child = fx.child_result(None)
    out, check, _ = fx.gate("dry_run", child, tmp_path)
    assert out == fx.VERDICT and child[bus_gate.CHECK_FIELD] is check


# (all) table-driven replay of the 861-review dry-run -------------------------------------------

#: (outcome class, builder, dry_run decision, enforce decision, reason prefix)
CLASSES = {
    "valid": (
        lambda: fx.child_result(fx.mint_review_envelope()),
        "pass",
        "pass",
        "ok",
        None,
    ),
    "no_envelope": (
        lambda: fx.child_result(None),
        "pass",
        "block",
        "no_envelope",
        None,
    ),
    "head_mismatch": (
        lambda: fx.child_result(fx.mint_review_envelope(head="d" * 40)),
        "pass",
        "block",
        "envelope head_sha does not match",
        None,
    ),
    "same_family": (
        lambda: fx.child_result(
            fx.mint_review_envelope(model=fx.FAMILY_MODELS["meta"])
        ),
        "pass",
        "block",
        "reviewer family",
        "meta",
    ),
}


@pytest.mark.parametrize("name", sorted(CLASSES))
@pytest.mark.parametrize("mode", MODES)
def test_outcome_class_table(name, mode, tmp_path):
    build, dry, enf, prefix, author_family = CLASSES[name]
    decision, check = decide(mode, build(), tmp_path, author_family=author_family)
    assert decision == (dry if mode == "dry_run" else enf)
    assert check["reason"].startswith(prefix)


PRODUCTION_DISTRIBUTION = {
    "valid": 508,
    "no_envelope": 253,
    "head_mismatch": 98,
    "same_family": 2,
}


def test_replay_of_the_861_review_distribution(tmp_path):
    """Replay the dry-run tally (valid 508, no_envelope 253, head_mismatch 98, same_family 2 = 861).

    dry_run passes all 861 and tallies seen 861 / signed 608 / valid 508 / unsigned 253 / stale 98 / invalid 2.
    enforce would pass only the 508 valid reviews: it blocks 353 of 861 (41%), 253 of them for a missing envelope.
    """
    assert sum(PRODUCTION_DISTRIBUTION.values()) == 861
    results = {}
    for mode in MODES:
        sub = tmp_path / mode
        sub.mkdir()
        stats = sub / "stats.json"
        passed = {name: 0 for name in PRODUCTION_DISTRIBUTION}
        for name, count in PRODUCTION_DISTRIBUTION.items():
            build, _dry, _enf, _prefix, author_family = CLASSES[name]
            for _ in range(count):
                child = build()
                out = bus_gate.screen(
                    dict(fx.VERDICT),
                    child,
                    delivered_head=fx.HEAD,
                    author_family=author_family,
                    family_of=fx.bus_family_of if author_family else None,
                    keys=fx.KEYS,
                    env={"HIVE_ENGINE_GATE": mode},
                    stats_path=stats,
                )
                passed[name] += out is not None
        results[mode] = (passed, json.loads(stats.read_text()))
    assert results["dry_run"][0] == PRODUCTION_DISTRIBUTION
    assert results["enforce"][0] == {
        "valid": 508,
        "no_envelope": 0,
        "head_mismatch": 0,
        "same_family": 0,
    }
    for mode in MODES:
        counts = results[mode][1]
        assert (
            counts["seen"] == 861 and counts["signed"] == 608 and counts["valid"] == 508
        )
        # a correctly signed review of another head is STALE (its own counter), not invalid (2026-11-14)
        assert counts["unsigned"] == 253 and counts["invalid"] == 2 and counts["stale"] == 98
        assert (
            counts["by_reason"]["no_envelope"] == 253
            and counts["by_reason"]["ok"] == 508
        )
    assert (
        sum(PRODUCTION_DISTRIBUTION.values()) - sum(results["enforce"][0].values())
        == 353
    )
