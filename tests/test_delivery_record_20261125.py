"""The typed delivery and review records: shape, declaration parsing, legacy rows."""

from __future__ import annotations

import json

import pytest

from hive import delivery_record as dr

HEAD = "a" * 40
BASE = "b" * 40
OTHER = "c" * 40


def family(model: str) -> str:
    return {"qwen38": "alibaba", "deepseek-flash": "deepseek", "MiniMax-M3": "minimax"}.get(model, f"model:{model}")


def evidence(**over):
    out = {
        "base_sha": BASE,
        "head_sha": HEAD,
        "commits": [HEAD],
        "files_changed": ["hive/x.py", "tests/test_x.py"],
        "branch": "hv/topic-20261125",
        "pushed": True,
        "remote_verified": True,
        "remote_sha": HEAD,
    }
    out.update(over)
    return out


def record(**over):
    kwargs = dict(
        repo="graeae-hive",
        base_branch="hv/topic-start-20261125",
        head_branch="hv/topic-20261125",
        evidence=evidence(),
        author_model="qwen38",
        family_of=family,
        attribution={"status": "clean"},
        tests={"status": "passed", "commands": ["pytest -q"], "summary": "3 passed"},
    )
    kwargs.update(over)
    return dr.build(**kwargs)


def declared(**over):
    out = {
        "schema_version": 1,
        "head_branch": "hv/topic-20261125",
        "delivered_head": HEAD,
        "base_sha": BASE,
        "files_changed": ["tests/test_x.py", "hive/x.py"],
        "tests": {"status": "passed", "commands": ["pytest -q"], "summary": "3 passed"},
    }
    out.update(over)
    return out


def test_a_record_built_from_git_evidence_is_valid():
    rec = record()
    assert dr.validate(rec) == []
    assert rec["delivered_head"] == HEAD and rec["base_sha"] == BASE
    assert (rec["claimed_model"], rec["author_family"]) == ("qwen38", "alibaba")
    assert rec["files"] == {"count": 2, "paths": ["hive/x.py", "tests/test_x.py"], "truncated": False}
    assert rec["source"] == dr.SOURCE_FINALIZER and rec["commits"] == 1


@pytest.mark.parametrize(
    ("over", "error"),
    [
        ({"repo": ""}, "repo"),
        ({"base_branch": ""}, "base_branch"),
        ({"base_branch": "not a branch"}, "base_branch"),
        ({"head_branch": "main"}, "head_branch"),
        ({"head_branch": "deploy/line-20261101"}, "head_branch"),
        ({"base_branch": "hv/topic-20261125"}, "base_is_head"),
        ({"evidence": evidence(head_sha="abc123")}, "delivered_head"),
        ({"evidence": evidence(base_sha="")}, "base_sha"),
        ({"evidence": evidence(head_sha=BASE, remote_sha=BASE)}, "empty_delivery"),
        ({"evidence": evidence(commits=[])}, "commits"),
        ({"evidence": evidence(files_changed=[])}, "files"),
        ({"evidence": evidence(remote_verified=False, pushed=False)}, "not_pushed"),
        ({"evidence": evidence(remote_sha=OTHER)}, "not_pushed"),
        ({"author_model": "auto"}, "claimed_model"),
        ({"author_model": "qwen38", "family_of": None}, "author_family"),
        ({"attribution": {"status": "violation"}}, "attribution_violation"),
        ({"attribution": None}, "attribution_unchecked"),
        ({"tests": {"status": "failed"}}, "tests_failed"),
        ({"tests": {"status": "maybe"}}, "tests"),
    ],
)
def test_every_required_field_is_enforced(over, error):
    assert error in dr.validate(record(**over))


def test_usage_is_recorded_when_known_and_null_when_not():
    known = record(usage={"tokens_in": 1200, "tokens_out": 340, "cost_usd": 0.0123})
    assert (known["tokens_in"], known["tokens_out"], known["cost_usd"], known["cost_estimated"]) == (
        1200,
        340,
        0.0123,
        False,
    )
    assert dr.validate(known) == []
    estimated = record(usage={"cost_usd": 0.5, "cost_estimated": True})
    assert (estimated["cost_usd"], estimated["cost_estimated"]) == (0.5, True)
    # A bare zero is not a cost: the ledger writes 0.0 with cost_unknown for a route it has no price for.
    for usage in (
        None,
        {},
        {"cost_usd": 0.0},
        {"cost_usd": 0.0, "cost_unknown": True},
        {"cost_usd": 0.4, "cost_unknown": 1},
    ):
        rec = record(usage=usage)
        assert (rec["tokens_in"], rec["tokens_out"], rec["cost_usd"], rec["cost_estimated"]) == (None, None, None, None)
        assert dr.validate(rec) == []
    assert "cost_estimated" in dr.validate({**record(), "cost_usd": 0.2})
    assert "tokens_in" in dr.validate({**record(), "tokens_in": 0})
    assert "cost_usd" in dr.validate({**record(), "cost_usd": -0.1, "cost_estimated": False})


def test_a_zero_the_source_declares_known_is_a_real_zero():
    free = record(usage={"cost_usd": 0.0, "cost_unknown": False})
    assert (free["cost_usd"], free["cost_estimated"]) == (0.0, False)
    assert dr.validate(free) == []
    assert dr.usage_fields(free)["cost_usd"] == 0.0  # the record keeps saying so when read back
    assert dr.with_usage(free, {"cost_usd": 3.0})["cost_usd"] == 0.0
    assert dr.usage_fields({"cost_usd": 0, "cost_unknown": None})["cost_usd"] is None
    assert dr.usage_fields({"cost_usd": 0, "cost_unknown": True, "cost_estimated": False})["cost_usd"] is None


@pytest.mark.parametrize(
    "cost",
    [
        10**400,
        -(10**400),
        float("nan"),
        float("inf"),
        float("-inf"),
        "0.2",
        "1e999",
        True,
        False,
        None,
        [],
        {},
        -1,
        2e6,
    ],
)
def test_usage_parsing_is_total(cost):
    for flags in ({}, {"cost_unknown": False}, {"cost_estimated": True}):
        got = dr.usage_fields({"cost_usd": cost, "tokens_in": cost, "tokens_out": cost, **flags})
        assert got["cost_usd"] is None and got["cost_estimated"] is None, (cost, flags)
        assert got["tokens_in"] is None and got["tokens_out"] is None
    rec = record(usage={"cost_usd": cost, "tokens_in": cost})
    assert dr.validate(rec) == [] and rec["cost_usd"] is None
    assert dr.with_usage(record(), {"cost_usd": cost})["cost_usd"] is None


def test_usage_parsing_never_raises_on_garbage():
    for source in (None, "x", 7, [], {"tokens_in": 10**30}, {"cost_usd": object()}, {"cost_unknown": [1]}):
        got = dr.usage_fields(source)
        assert set(got) == {"tokens_in", "tokens_out", "cost_usd", "cost_estimated"}
        assert got["tokens_in"] is None


def test_untrusted_strings_are_bounded_and_single_line():
    forged = "repo\n2026-11-25 ERROR forged line\r\x1b[31m" + "x" * 500
    cleaned = dr.safe_text(forged)
    assert "\n" not in cleaned and "\r" not in cleaned and "\x1b" not in cleaned and len(cleaned) <= 200
    assert dr.safe_text(None) == "" and dr.safe_text(7) == "7"
    details = [
        d
        for _, d in dr.submit_problems(
            kind="build:x",
            repo=forged,
            head_branch="hv/a-20261125",
            base_branch="hv/a-start-20261125",
            base_state="missing",
            delivers=True,
            is_review=False,
        )
    ]
    assert details and all("\n" not in d and len(d) < 600 for d in details)
    # A model id is bounded too: an over-long or multi-line one is no model at all.
    assert dr.named_model("m" * (dr.MAX_MODEL_LEN + 1)) == ""
    assert dr.named_model("qwen38\nforged") == "" and dr.named_model(["qwen38"]) == ""
    assert "claimed_model" in dr.validate(record(author_model="m" * (dr.MAX_MODEL_LEN + 1)))
    assert "claimed_model" in dr.validate({**record(), "claimed_model": "m" * (dr.MAX_MODEL_LEN + 1)})


def test_declaration_errors_stay_inside_the_closed_vocabulary():
    cases = [
        None,
        declared(),
        declared(delivered_head="abc", base_sha=1, files_changed="x", tests=None, schema_version=9),
        declared(delivered_head="c" * 40, base_sha="c" * 40, files_changed=["nope"], head_branch="hv/else"),
        declared(files_changed=["a"] * (dr.MAX_LISTED_FILES + 1)),
        declared(files_changed=["x" * (dr.MAX_PATH_LEN + 1)]),
        declared(files_changed=[1, None]),
    ]
    for case in cases:
        check = dr.check_declared(case, evidence(), head_branch="hv/topic-20261125")
        assert set(check["errors"]) <= dr.DECLARATION_ERRORS, check
        assert check["code"] in (None, dr.DECLARATION_MISSING, dr.DECLARATION_INVALID, dr.DECLARATION_MISMATCH)


def test_with_usage_fills_only_what_is_unknown():
    rec = dr.with_usage(
        record(usage={"tokens_in": 10}), {"tokens_in": 99, "tokens_out": 7, "cost_usd": 0.02, "cost_estimated": True}
    )
    assert (rec["tokens_in"], rec["tokens_out"], rec["cost_usd"], rec["cost_estimated"]) == (10, 7, 0.02, True)
    kept = dr.with_usage(record(usage={"cost_usd": 0.3}), {"cost_usd": 9.0, "cost_estimated": True})
    assert (kept["cost_usd"], kept["cost_estimated"]) == (0.3, False)
    assert dr.with_usage(record(), {"cost_usd": 0})["cost_usd"] is None
    assert dr.with_usage(record(), {"cost_usd": 0})["cost_usd"] is None
    assert dr.with_usage(record(), {"cost_usd": 0, "cost_unknown": False})["cost_usd"] == 0.0


def test_lists_from_a_worker_or_a_model_are_bounded():
    many = [f"dir/file_{i:05d}.py" for i in range(dr.MAX_PATHS + 50)]
    summary = dr.files_summary(many)
    assert (summary["count"], len(summary["paths"]), summary["truncated"]) == (dr.MAX_PATHS + 50, dr.MAX_PATHS, True)
    long_path = "x" * (dr.MAX_PATH_LEN + 1)
    cut = dr.files_summary(["a.py", long_path])
    assert cut == {"count": 1, "paths": ["a.py"], "truncated": True}
    huge = dr.files_summary(["f.py"] * 5 + [f"g{i}" for i in range(dr.MAX_LISTED_FILES + 10)])
    assert huge["truncated"] is True and huge["count"] <= dr.MAX_LISTED_FILES
    # A hand-built record cannot smuggle an unbounded or over-long list past validation.
    assert "files" in dr.validate({**record(), "files": {"count": 999, "paths": many, "truncated": False}})
    assert "files" in dr.validate({**record(), "files": {"count": 1, "paths": [long_path], "truncated": False}})
    # A declaration with too many entries or an over-long path is refused under its field name.
    too_many = dr.check_declared(declared(files_changed=["a"] * (dr.MAX_LISTED_FILES + 1)), evidence())
    assert (too_many["code"], too_many["errors"]) == (dr.DECLARATION_INVALID, ["files_changed"])
    too_long = dr.check_declared(declared(files_changed=[long_path]), evidence())
    assert (too_long["code"], too_long["errors"]) == (dr.DECLARATION_INVALID, ["files_changed"])


def test_review_building_tolerates_non_lists_and_counts_only_named_reviewers_as_cut():
    for junk in ("deepseek-flash", 7, {"model": "x"}, None):
        rec = dr.build_review(
            result={"review_evidence": {"verdict_head": HEAD, "reviewers": junk}},
            family_of=family,
            declared={"reviewers": junk, "findings": junk},
        )
        assert rec["reviewers"] == [] and rec["findings"] == 0 and rec["truncated"] is False
    # Junk entries around one named reviewer are not "cut": nothing that counts was left out.
    padded = [None, "x", {"model": "auto"}, {"model": "deepseek-flash", "verdict": "approve"}] + [{}] * 40
    rec = dr.build_review(result={"review_evidence": {"verdict_head": HEAD, "reviewers": padded}}, family_of=family)
    assert [r["model"] for r in rec["reviewers"]] == ["deepseek-flash"] and rec["truncated"] is False
    # One named reviewer past the cap is.
    crowd = [{"model": f"model-{i}", "verdict": "approve"} for i in range(dr.MAX_REVIEWERS + 1)]
    rec = dr.build_review(result={"review_evidence": {"verdict_head": HEAD, "reviewers": crowd}}, family_of=family)
    assert len(rec["reviewers"]) == dr.MAX_REVIEWERS and rec["truncated"] is True


def test_reviewers_and_findings_are_bounded():
    crowd = [{"model": f"model-{i}", "verdict": "approve"} for i in range(dr.MAX_REVIEWERS + 5)]
    rec = dr.build_review(result={"review_evidence": {"verdict_head": HEAD, "reviewers": crowd}}, family_of=family)
    assert len(rec["reviewers"]) == dr.MAX_REVIEWERS and rec["truncated"] is True
    assert dr.validate_review(rec) == []
    assert dr.validate_review({**rec, "reviewers": crowd}) == ["reviewers"]  # over the cap: its field name
    named = [
        {"model": "m" * (dr.MAX_MODEL_LEN + 1), "verdict": "approve"},
        {"model": "deepseek-flash", "verdict": "approve"},
    ]
    rec = dr.build_review(result={"review_evidence": {"verdict_head": HEAD, "reviewers": named}}, family_of=family)
    assert [r["model"] for r in rec["reviewers"]] == ["deepseek-flash"] and rec["truncated"] is True
    flood = {
        "verdict_head": HEAD,
        "review_verdict": "comment",
        "review_model": "deepseek-flash",
        "findings": [{"severity": "low"}] * (dr.MAX_FINDINGS + 3),
    }
    rec = dr.build_review(result={}, family_of=family, declared=flood)
    assert rec["findings"] == dr.MAX_FINDINGS and rec["truncated"] is True


def test_validate_refuses_non_records():
    assert dr.validate(None) == ["not_an_object"]
    assert "schema_version" in dr.validate({**record(), "schema_version": 2})
    assert "source" in dr.validate({**record(), "source": "the-model"})


def test_tests_not_run_is_a_valid_record():
    assert dr.validate(record(tests={"status": "not_run", "summary": "docs only"})) == []
    assert dr.normalize_tests({"status": "PASS", "commands": "pytest"}) == {
        "status": "passed",
        "commands": ["pytest"],
        "summary": "",
    }


# ---- declaration ------------------------------------------------------------


def block(obj) -> str:
    return f"work done.\n{dr.MARKER}\n```json\n{json.dumps(obj, indent=2)}\n```\n"


def test_declaration_is_parsed_from_the_final_message():
    assert dr.parse_declared(block(declared())) == declared()
    assert dr.parse_declared("no block here") is None
    assert dr.parse_declared(None) is None


def test_the_last_declaration_wins_and_the_contract_echo_never_counts():
    contract = dr.author_contract(
        repo="graeae-hive", head_branch="hv/topic-20261125", base_branch="hv/t-start-20261125"
    )
    assert dr.parse_declared(contract) is None  # the example's values are <...> hints
    first, last = declared(delivered_head=OTHER), declared()
    text = contract + block(first) + "more output\n" + block(last) + contract
    assert dr.parse_declared(text) == last


def test_declaration_inside_a_json_loop_record_is_found():
    line = "ZODER_LOOP_RESULT " + json.dumps({"teardown": {}, "author": {"final_message": block(declared())}})
    assert dr.parse_declared("log line\n" + line + "\n") == declared()
    pretty = json.dumps({"final": block(declared())}, indent=2)
    assert dr.parse_declared(pretty) == declared()


def test_a_marker_in_prose_does_not_adopt_an_unrelated_object():
    text = f"I will print the {dr.MARKER} block at the end of this long explanation. " + "x" * 80 + ' {"a": 1}'
    assert dr.parse_declared(text) is None


def test_the_file_is_preferred_over_the_output():
    obj, source = dr.load_declared(json.dumps(declared()), block(declared(delivered_head=OTHER)))
    assert (obj, source) == (declared(), "file")
    assert dr.load_declared("not json", block(declared())) == (declared(), "output")
    assert dr.load_declared("", "nothing") == (None, "none")


def test_a_declaration_that_agrees_with_git_passes():
    check = dr.check_declared(declared(), evidence(), head_branch="hv/topic-20261125", source="output")
    assert check == {"present": True, "source": "output", "code": None, "errors": []}


def test_a_missing_declaration_has_one_code():
    check = dr.check_declared(None, evidence())
    assert check["code"] == dr.DECLARATION_MISSING and check["present"] is False


@pytest.mark.parametrize(
    ("over", "code", "error"),
    [
        ({"delivered_head": OTHER}, dr.DECLARATION_MISMATCH, "delivered_head"),
        ({"files_changed": ["hive/x.py"]}, dr.DECLARATION_MISMATCH, "files_changed"),
        ({"head_branch": "hv/elsewhere"}, dr.DECLARATION_MISMATCH, "head_branch"),
        ({"base_sha": OTHER}, dr.DECLARATION_MISMATCH, "base_sha"),
        ({"delivered_head": "abc"}, dr.DECLARATION_INVALID, "delivered_head"),
        ({"schema_version": 7}, dr.DECLARATION_INVALID, "schema_version"),
        ({"files_changed": "hive/x.py"}, dr.DECLARATION_INVALID, "files_changed"),
        ({"tests": {"status": "sort of"}}, dr.DECLARATION_INVALID, "tests"),
        ({"tests": "passed"}, dr.DECLARATION_INVALID, "tests"),
    ],
)
def test_a_declaration_that_disagrees_with_git_is_refused(over, code, error):
    check = dr.check_declared(declared(**over), evidence(), head_branch="hv/topic-20261125")
    assert check["code"] == code and error in check["errors"]


def test_a_declared_base_that_is_an_ancestor_is_accepted():
    asked = []

    def is_ancestor(older, newer):
        asked.append((older, newer))
        return True

    check = dr.check_declared(declared(base_sha=OTHER), evidence(), is_ancestor=is_ancestor)
    assert check["code"] is None and asked == [(OTHER, HEAD)]

    def broken(older, newer):
        raise OSError("git unavailable")

    assert dr.check_declared(declared(base_sha=OTHER), evidence(), is_ancestor=broken)["code"] == (
        dr.DECLARATION_MISMATCH
    )


# ---- base policy ------------------------------------------------------------


def problems(**over):
    kwargs = dict(
        kind="build:zeroclaw",
        repo="graeae-hive",
        head_branch="hv/topic-20261125",
        base_branch="hv/topic-start-20261125",
        base_state="exists",
        delivers=True,
        is_review=False,
    )
    kwargs.update(over)
    return [code for code, _ in dr.submit_problems(**kwargs)]


def test_a_snapshot_base_that_exists_is_accepted():
    assert problems() == []
    assert dr.base_class("hv/topic-start-20261125") == "snapshot"
    assert dr.base_class("hv/topic-base-20261125") == "snapshot"
    assert dr.base_class("hv/topic-20261125") == "branch"
    assert dr.base_class("rollout/hive-worker-line-20261101") == "protected"
    assert dr.base_class(None) == "none"


@pytest.mark.parametrize(
    ("over", "code"),
    [
        ({"base_branch": None}, dr.BASE_REQUIRED),
        ({"base_branch": "ARGONAS", "base_state": "missing"}, dr.BASE_MISSING),
        ({"base_state": "probe_unavailable"}, dr.BASE_UNVERIFIED),
        ({"base_state": None}, dr.BASE_UNVERIFIED),
        ({"base_branch": "main"}, dr.BASE_PROTECTED),
        ({"base_branch": "master"}, dr.BASE_PROTECTED),
        ({"base_branch": "deploy/integrate-20261017"}, dr.BASE_PROTECTED),
        ({"base_branch": "rollout/hive-worker-line-20261101"}, dr.BASE_PROTECTED),
        ({"base_branch": "hv/topic-20261125"}, dr.BASE_SAME_AS_HEAD),
        ({"head_branch": "main", "base_branch": "hv/x-start-20261125"}, dr.HEAD_PROTECTED),
    ],
)
def test_bad_bases_are_named(over, code):
    assert code in problems(**over)


def test_a_protected_base_needs_an_explicit_allowance_for_the_kind():
    allow = dr.parse_allow("build:merge, release:@cix-installer")
    assert allow == (("build:merge", ""), ("release:", "cix-installer"))
    assert problems(kind="build:merge", base_branch="main", allow=allow) == []
    assert problems(kind="release:image", repo="cix-installer", base_branch="main", allow=allow) == []
    assert problems(kind="release:image", repo="mnemos", base_branch="main", allow=allow) == [dr.BASE_PROTECTED]
    assert problems(kind="build:zeroclaw", base_branch="main", allow=allow) == [dr.BASE_PROTECTED]


def test_read_only_and_repo_less_jobs_are_not_judged():
    assert problems(delivers=False, base_branch=None) == []
    assert problems(repo=None, base_branch=None) == []


def test_a_code_review_names_its_parent():
    assert problems(kind="review:build:zeroclaw", is_review=True, delivers=False) == [dr.REVIEW_PARENT_REQUIRED]
    assert problems(kind="review:build:zeroclaw", is_review=True, delivers=False, parent_job_id="01a2") == []
    # Every review kind, with or without a repo and a branch.
    assert problems(kind="review:brief", is_review=True, delivers=False, repo=None) == [dr.REVIEW_PARENT_REQUIRED]
    assert problems(kind="review:brief", is_review=True, delivers=False, repo=None, head_branch=None) == [
        dr.REVIEW_PARENT_REQUIRED
    ]
    assert problems(kind="review:brief", is_review=True, delivers=False, repo=None, parent_job_id="01a2") == []


# ---- review record ----------------------------------------------------------


def test_verdict_head_has_one_home_whatever_the_legacy_spelling():
    assert dr.verdict_head({"review_record": {"verdict_head": HEAD}}) == HEAD
    assert dr.verdict_head({"verdict_head": HEAD}) == HEAD
    assert dr.verdict_head({"review_record": {"reviewed_head": HEAD}}) == HEAD
    assert dr.verdict_head({"reviewed_head": HEAD.upper()}) == HEAD
    assert dr.verdict_head({"review_evidence": {"reviewed_head": HEAD}}) == HEAD
    assert dr.verdict_head({"review_evidence": {"head_sha": HEAD}}) == HEAD
    assert dr.verdict_head({"review_evidence": {"verdict": {"head": HEAD}}}) == HEAD
    assert dr.verdict_head({"reviewer": {"head": HEAD}}) == HEAD
    assert dr.verdict_head({"review_evidence": {"reviewed_head": "abc1234"}}) == ""  # an abbreviation proves nothing
    assert dr.verdict_head({}) == "" and dr.verdict_head(None) == ""


def test_review_record_is_built_from_the_structured_verdict():
    result = {
        "review_evidence": {
            "reviewed_head": HEAD,
            "reviewers": [{"model": "deepseek-flash", "verdict": "APPROVE"}, {"model": "auto", "verdict": "approve"}],
        }
    }
    rec = dr.build_review(result=result, parent_job_id="01a2", family_of=family)
    assert rec == {
        "schema_version": 1,
        "parent_job_id": "01a2",
        "verdict_head": HEAD,
        "review_verdict": "approve",
        "review_model": "deepseek-flash",
        "reviewers": [{"model": "deepseek-flash", "family": "deepseek", "verdict": "approve"}],
        "findings": 0,
        "truncated": False,
    }
    assert dr.validate_review(rec) == []


def test_review_record_from_the_declared_block():
    block_ = {
        "verdict_head": HEAD,
        "review_verdict": "request-changes",
        "review_model": "MiniMax-M3",
        "findings": [{"severity": "high", "file": "a.py", "summary": "s"}],
    }
    rec = dr.build_review(result={}, family_of=family, declared=block_)
    assert rec["review_verdict"] == "request_changes" and rec["findings"] == 1 and rec["verdict_head"] == HEAD
    assert rec["review_model"] == "MiniMax-M3"
    assert dr.validate_review(rec) == []


def test_a_review_without_head_model_or_verdict_is_invalid():
    rec = dr.build_review(result={"review_evidence": {"reviewers": []}})
    assert set(dr.validate_review(rec)) == {"verdict_head", "review_verdict", "reviewers"}
    assert dr.validate_review("approve") == ["not_an_object"]


# ---- legacy rows ------------------------------------------------------------


def legacy_row(**result_over):
    result = {
        "head_sha": HEAD,
        "base_sha": BASE,
        "commits": [HEAD],
        "files_changed": ["a.py"],
        "remote_verified": True,
        "pushed": True,
        "remote_sha": HEAD,
        "attribution": {"status": "clean"},
        "models": {"author": "qwen38"},
    }
    result.update(result_over)
    return {
        "id": "01a2",
        "repo": "cix-installer",
        "head_branch": "hv/topic-20261120",
        "base_branch": "hv/topic-start-20261120",
        "claimed_model": "cerberus-reviewer",
        "result": result,
    }


def test_a_complete_legacy_row_migrates_without_guessing():
    rec, errors = dr.from_legacy(legacy_row(), family_of=family)
    assert errors == [] and rec["source"] == dr.SOURCE_LEGACY
    assert rec["claimed_model"] == "qwen38"  # result.models.author outranks claimed_model
    assert rec["tests"]["status"] == "not_run"
    assert dr.validate(rec) == []


def test_a_legacy_row_missing_evidence_does_not_migrate():
    rec, errors = dr.from_legacy(legacy_row(base_sha=None), family_of=family)
    assert rec is None and "base_sha" in errors
    rec, errors = dr.from_legacy(legacy_row(remote_verified=False, pushed=False), family_of=family)
    assert rec is None and "not_pushed" in errors
    rec, errors = dr.from_legacy(legacy_row(attribution={"status": "violation"}), family_of=family)
    assert rec is None and "attribution_violation" in errors


def test_a_row_that_already_has_a_valid_record_keeps_it():
    existing = record()
    rec, errors = dr.from_legacy(legacy_row(delivery_record=existing), family_of=family)
    assert rec is existing and errors == []


# ---- contract text ----------------------------------------------------------


def test_the_author_contract_states_the_fixed_rules():
    text = dr.author_contract(repo="graeae-hive", head_branch="hv/topic-20261125", base_branch="hv/t-start-20261125")
    for needle in (
        "DELIVERY CONTRACT",
        dr.MARKER,
        dr.DECLARED_FILE,
        "git push -u origin hv/topic-20261125",
        "never force-push",
        "public forge",
        "No Co-Authored-By",
        "git ls-remote origin refs/heads/hv/topic-20261125",
        '"delivered_head"',
        '"base_sha"',
        '"files_changed"',
        '"tests"',
        "one corrective attempt",
    ):
        assert needle in text, needle


def test_the_sandboxed_driver_gets_a_contract_without_git_steps():
    text = dr.author_contract(
        repo="graeae-hive", head_branch="hv/topic-20261125", base_branch="hv/t-start-20261125", worker_owns_git=True
    )
    assert "Do not run git commit, git push" in text and "git push -u" not in text
    assert '"delivered_head"' not in text and '"base_sha"' not in text
    assert dr.MARKER in text and '"files_changed"' in text and dr.parse_declared(text) is None
    said = {"schema_version": 1, "files_changed": ["hive/x.py", "tests/test_x.py"], "tests": {"status": "not_run"}}
    assert dr.parse_declared(block(said)) == said
    assert dr.check_declared(said, evidence(), worker_owns_git=True, source="output")["code"] is None
    assert dr.check_declared(said, evidence())["code"] == dr.DECLARATION_INVALID  # a git-owning driver names commits
    wrong = {**said, "files_changed": ["hive/x.py"]}
    assert dr.check_declared(wrong, evidence(), worker_owns_git=True)["errors"] == ["files_changed"]


def test_the_reviewer_contract_pins_the_reviewed_commit():
    text = dr.reviewer_contract(head_branch="hv/topic-20261125", verdict_head=HEAD, parent_job_id="01a2")
    assert dr.REVIEW_MARKER in text and HEAD in text and '"parent_job_id": "01a2"' in text
    assert "is not an approval" in text
    assert "<" not in text and ">" not in text  # a review brief names real refs, never a placeholder
    # A pinned head makes the example's verdict_head real; its other values still mark it as the template.
    assert dr.parse_declared(text, marker=dr.REVIEW_MARKER, key="verdict_head") is None
    open_ = dr.reviewer_contract(head_branch="hv/topic-20261125")
    assert dr.parse_declared(open_, marker=dr.REVIEW_MARKER, key="verdict_head") is None  # template, not a verdict


def test_a_real_summary_with_a_pipe_is_not_mistaken_for_the_template():
    real = declared(tests={"status": "passed", "commands": ["pytest -q"], "summary": "3 passed | 1 skipped"})
    assert dr.parse_declared(block(real)) == real


def test_the_corrective_note_names_what_was_refused():
    note = dr.corrective_note({"code": dr.DECLARATION_MISMATCH, "errors": ["files_changed"]})
    assert dr.DECLARATION_MISMATCH in note and "files_changed" in note and "Do not redo the work" in note


def test_review_errors_stay_inside_the_closed_vocabulary():
    crowd = [{"model": f"model-{i}", "verdict": "approve"} for i in range(dr.MAX_REVIEWERS + 5)]
    cases = [
        None,
        "approve",
        {},
        {"schema_version": 2, "verdict_head": "abc", "review_verdict": "maybe", "reviewers": "x"},
        {
            "schema_version": 1,
            "verdict_head": HEAD,
            "review_verdict": "approve",
            "reviewers": crowd,
            "review_model": "model-0",
        },
        {"schema_version": 1, "verdict_head": HEAD, "review_verdict": "approve", "reviewers": [{"model": "auto"}]},
        {
            "schema_version": 1,
            "verdict_head": HEAD,
            "review_verdict": "approve",
            "reviewers": [{"model": "a"}],
            "review_model": "b",
        },
    ]
    for case in cases:
        errors = dr.validate_review(case)
        assert errors and set(errors) <= dr.REVIEW_ERRORS, (case, errors)


def test_no_attribution_report_is_unchecked_never_clean():
    for missing in (None, {}, {"status": None}, {"status": ""}, {"status": 0}, [], ""):
        assert dr.attribution_status(missing) == "unchecked", missing
        assert "attribution_unchecked" in dr.validate(record(attribution=missing))


def test_the_accepted_attribution_words_are_exactly_the_workers():
    assert dr.ATTRIBUTION_WORDS == {
        "clean": "clean",
        "stripped": "stripped",
        "violation": "violation",
        "check_failed": "violation",
        "nothing_delivered": "unchecked",
    }
    for word, folded in dr.ATTRIBUTION_WORDS.items():
        assert dr.attribution_status({"status": word}) == folded
        assert dr.attribution_status(f" {word.upper()} ") == folded  # case and padding only
    assert set(dr.ATTRIBUTION_WORDS.values()) <= set(dr.ATTRIBUTION_STATUSES)


@pytest.mark.parametrize(
    "alias",
    [
        "ok",
        "none",
        "passed",
        "pass",
        "success",
        "true",
        "yes",
        "fixed",
        "rewritten",
        "no_commits",
        "skipped_no_commits",
        "clean!",
        "cleaned",
        "unchecked",
        "n/a",
    ],
)
def test_attribution_aliases_no_worker_emits_are_unchecked(alias):
    assert dr.attribution_status(alias) == "unchecked"
    assert dr.attribution_status({"status": alias}) == "unchecked"
    assert "attribution_unchecked" in dr.validate(record(attribution={"status": alias}))


def test_a_known_zero_cost_validates_however_the_record_was_made():
    source = {"cost_usd": 0, "cost_unknown": False}
    built = record(usage=source)
    filled = dr.with_usage(record(), source)
    refilled = dr.with_usage(json.loads(json.dumps(built)), {"cost_usd": 5.0})  # through JSON, then read again
    explicit_null = record(usage={**source, "cost_estimated": None})
    for rec in (built, filled, refilled, explicit_null):
        assert (rec["cost_usd"], rec["cost_estimated"]) == (0.0, False), rec
        assert dr.validate(rec) == []
        assert dr.usage_fields(rec)["cost_usd"] == 0.0
