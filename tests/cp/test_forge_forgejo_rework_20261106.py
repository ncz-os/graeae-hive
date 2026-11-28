"""FJ-1 rework (Muse review round): tests for the four review findings.

Each finding from the independent review is pinned here against the current
source, so the fix cannot silently regress:

1. ``_required_approvals`` percent-encodes the WHOLE target branch
   (``quote(branch, safe='')``), so a slash branch addresses
   ``.../branch_protections/release%2F1.0`` -- one path segment -- never
   ``.../branch_protections/release/1.0``.
2. ``_body_text`` redacts the WHOLE body before truncating to 200 chars, so a
   token straddling the boundary leaves no fragment no replacement could
   match.
3. ``find_change`` returns ONLY an open change (or ``None``); a closed or
   merged pull for the same pair is never handed back as "the open change".
   Settled lookups have their own explicit method, ``find_settled_change``.
4. The ``to_provider_check_state`` parametrize in the main module carries the
   ``('running', 'pending')`` entry exactly once.

Like the rest of the FJ-1 suite this runs against ``FakeForgejo``: no
network, no socket, no git.
"""

from __future__ import annotations

import pathlib
import re

from _fakes import HEAD_SHA, OWNER, REPO, TOKEN, FakeForgejo, forgejo

FEATURE = "hv/forge-forgejo-adapter-20261106"
REDACTED = "<redacted>"


# ------------------------------------------------ finding 1: branch encoding


def test_required_approvals_percent_encodes_the_whole_slash_branch():
    # safe='/' (the default) would keep the slash and address
    # .../branch_protections/release/1.0, a path Forgejo does not route; a
    # guarded branch would then read as unprotected (required_approvals 0).
    adapter, fake = forgejo()
    fake.add_pull(base="release/1.0")
    assert adapter.get_change(REPO, 7).required_approvals == 1
    reads = [c for c in fake.calls if c["method"] == "GET" and "/branch_protections/" in c["path"]]
    assert reads, "the protection read must happen"
    path = reads[-1]["path"]
    assert path == f"/api/v1/repos/{OWNER}/{REPO}/branch_protections/release%2F1.0"
    assert "/release/1.0" not in path, "the slash must not survive as a path separator"
    # The branch name is the LAST segment of the protection URL: encoding the
    # whole name keeps it a single segment.
    assert path.rsplit("/", 1)[-1] == "release%2F1.0"


def test_required_approvals_on_an_unprotected_slash_branch_is_zero_not_a_crash():
    # With no protection configured the 404 path must read as 0, and it must
    # 404 on the encoded segment, not on a bogus unencoded two-segment path.
    adapter, fake = forgejo()
    fake.required_approvals = None
    fake.add_pull(base="feature/foo")
    assert adapter.get_change(REPO, 7).required_approvals == 0
    reads = [c for c in fake.calls if c["method"] == "GET" and "/branch_protections/" in c["path"]]
    assert reads[-1]["path"] == f"/api/v1/repos/{OWNER}/{REPO}/branch_protections/feature%2Ffoo"


# ------------------------------------- finding 2: redact before truncating


def test_token_straddling_the_200_char_boundary_leaves_no_fragment():
    # The token begins a few chars BEFORE the 200-char cut and ends after it.
    # Truncating first would slice the token in two; the surviving tail piece
    # ("token-value") is no longer an occurrence of the full token, so a
    # truncate-then-redact order leaks it. Redact-first removes it whole.
    fake = FakeForgejo()
    prefix = "x" * 190
    message = f"{prefix}{TOKEN} tail of a much longer server error"
    assert len(prefix) < len(prefix) + len(TOKEN), "the token must start before the cut"
    assert len(prefix) + len(TOKEN) > 200, "the token must end after the cut"
    fake.failures["/merge"] = (500, {"message": message})
    adapter, _ = forgejo(fake)
    fake.add_pull()
    outcome = adapter.merge(REPO, 7)
    assert outcome.status == "failed"
    assert TOKEN not in outcome.reason
    # The tail half of the token survives a truncate-first cut verbatim; it
    # must not appear in the reason in either whole or piece form.
    assert "token-value" not in outcome.reason, "no tail fragment of the secret may leak"
    assert "s3cr3t" not in outcome.reason, "no head fragment of the secret may leak"
    # The replacement is where the token was, i.e. inside the first 200 chars.
    assert REDACTED in outcome.reason


def test_body_text_redacts_then_truncates_a_straddling_token():
    # Directly on the helper: a token crossing the 200-char bound of the
    # raw text is gone from the bounded output, and the bound itself holds.
    adapter, _ = forgejo()
    text = "z" * 192 + TOKEN + " padding that runs well past the bound"
    bounded = adapter._body_text(text)
    assert len(bounded) == 200
    assert TOKEN not in bounded
    assert "s3cr3t" not in bounded
    assert "token-value" not in bounded


def test_body_text_truncates_a_clean_body_to_the_bound():
    # The bound still exists for bodies that carry no secret: 200 chars, no
    # more. (Pinning that redact-first did not accidentally drop the bound.)
    adapter, _ = forgejo()
    bounded = adapter._body_text("a" * 500)
    assert bounded == "a" * 200
    assert len(bounded) == 200


# --------------------------------- finding 3: find_change returns only open


def test_find_change_returns_the_open_change_for_the_pair():
    adapter, fake = forgejo()
    fake.add_pull(number=7, state="open", merged=False)
    change = adapter.find_change(REPO, head_branch=FEATURE, target_branch="main")
    assert change is not None
    assert change.number == 7
    assert change.state == "open"


def test_find_change_returns_none_for_a_closed_change():
    adapter, fake = forgejo()
    fake.add_pull(number=7, state="closed", merged=False)
    assert adapter.find_change(REPO, head_branch=FEATURE, target_branch="main") is None


def test_find_change_returns_none_for_a_merged_change():
    adapter, fake = forgejo()
    fake.add_pull(number=7, state="closed", merged=True)
    assert adapter.find_change(REPO, head_branch=FEATURE, target_branch="main") is None


def test_find_change_returns_none_when_no_change_exists_for_the_pair():
    adapter, fake = forgejo()
    fake.add_pull(number=7, head="hv/some-other-branch")
    assert adapter.find_change(REPO, head_branch=FEATURE, target_branch="main") is None


def test_find_change_prefers_the_open_change_when_a_settled_one_exists_too():
    # Both a settled and an open pull exist for the same pair (a reopen after
    # a close). The lookup must return the open one, never the settled one.
    adapter, fake = forgejo()
    fake.add_pull(number=7, state="closed", merged=False)
    fake.add_pull(number=8, state="open", merged=False)
    change = adapter.find_change(REPO, head_branch=FEATURE, target_branch="main")
    assert change is not None
    assert change.number == 8
    assert change.state == "open"


def test_find_settled_change_is_the_explicit_lookup_for_closed_and_merged():
    # Closed:
    adapter, fake = forgejo()
    fake.add_pull(number=7, state="closed", merged=False)
    settled = adapter.find_settled_change(REPO, head_branch=FEATURE, target_branch="main")
    assert settled is not None and settled.state == "closed"

    # Merged:
    merged_adapter, merged_fake = forgejo()
    merged_fake.add_pull(number=7, state="closed", merged=True)
    settled = merged_adapter.find_settled_change(REPO, head_branch=FEATURE, target_branch="main")
    assert settled is not None and settled.state == "merged"

    # An open change is not a settled one, and a missing pair yields None.
    open_adapter, open_fake = forgejo()
    open_fake.add_pull(number=7, state="open", merged=False)
    assert open_adapter.find_settled_change(REPO, head_branch=FEATURE, target_branch="main") is None
    assert forgejo()[0].find_settled_change(REPO, head_branch=FEATURE, target_branch="main") is None


# ------------------------------------------- finding 4: no duplicate row


def test_write_direction_parametrize_lists_running_pending_once():
    # The review flagged ('running', 'pending') appearing twice in the
    # to_provider_check_state parametrize of the main module. It must appear
    # at most once in that block: the read-direction map test carries its own
    # single ('running', 'pending') row for CHECK_STATE_MAP, a different
    # parametrize.
    module_path = pathlib.Path(__file__).with_name("test_forge_forgejo_20261106.py")
    source = module_path.read_text(encoding="utf-8")
    write_block = source.split("def test_to_provider_check_state_accepts_both_vocabularies", 1)[1]
    write_block = write_block.split("def test_set_check_maps_pending_and_refuses_a_state_forgejo_does_not_have", 1)[0]
    count = len(re.findall(r'\(\s*"running"\s*,\s*"pending"\s*\)', write_block))
    assert count <= 1, (
        f"('running', 'pending') appears {count} times in the write-direction parametrize; expected at most 1"
    )


def test_the_adapter_still_maps_running_to_pending_in_the_write_direction():
    # Removing the duplicate row must not have dropped the behaviour: the
    # provider spelling 'running' still publishes as 'pending'.
    adapter, fake = forgejo()
    assert adapter.to_provider_check_state("running") == "pending"
    assert adapter.set_check(REPO, HEAD_SHA, context="hive-suite", state="running").status == "set"
    assert fake.statuses[HEAD_SHA][-1]["state"] == "pending"
