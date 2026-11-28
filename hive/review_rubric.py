"""The review standard every review brief carries (operator 2026-11-09: no rubber-stamp approvals).

The reviewer model is picked after the brief is written (the reviewer loop and re-routes re-pin it), and the
small local reviewers (gpt-oss-20b, gemma) approve too easily without an explicit bar, so the bar is in the brief.
"""

REVIEW_STANDARD = (
    " REVIEW STANDARD -- an approve is a claim you must prove. "
    "(1) Read the whole diff against the base and the code it touches; do not review from the summary. "
    "(2) Approve ONLY if you verified that the change does what the reviewed job asked, that a test exercises the "
    "changed behaviour, that the callers you checked still hold, and that it adds no secret, no swallowed error, no "
    "unbounded loop or I/O and no weakened check. "
    "(3) An approve MUST carry an 'evidence' list of concrete checks (file:line you read, test names, callers); an "
    "approve without evidence is not a review. "
    "(4) request-changes for each real defect: file:line, what is wrong, why, and the fix. Never invent findings, "
    "never block on style or naming. "
    "(5) If you could not read the diff, the tests or the files, or the branch has no change on top of the base, "
    "return blocked with the reason; never approve what you did not inspect."
)
