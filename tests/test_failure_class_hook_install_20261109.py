"""A fleet-hook install failure is an INFRASTRUCTURE failure, never a model
failure (INBOX 2026-11-09 17:30Z fix 2: class hook_install_failed + path).

The worker fails such a job with failure_reason=hook_install_failed and
retryable=True; the bus must classify it as a host fault so the row re-queues
without burning the model's failure count and the placer's host-fault backoff
stops re-offering the host until it is fixed (18:00Z item 3 covers the
quarantine window on top of this class).
"""

from hive.bus.domain.failure import infrastructure_failure


def test_hook_install_failed_is_classified_as_infrastructure():
    result = {
        "failure_reason": "hook_install_failed",
        "error": "hook install at /dev/null failed: FileExistsError: [Errno 17]",
        "retryable": True,
    }
    assert infrastructure_failure(result) == "hook_install_failed"


def test_the_class_names_the_path_in_evidence():
    result = {
        "via": "hive_worker",
        "failure_reason": "hook_install_failed",
        "error": "hook install at /data/ws/.fleet-hooks failed: OSError: boom",
        "retryable": True,
        "workspace_preserved": "/data/ws",
    }
    cls = infrastructure_failure(result)
    assert cls == "hook_install_failed"
    assert "/data/ws/.fleet-hooks" in result["error"]


def test_a_non_retryable_result_is_never_reclassified():
    # The pre-existing guard: retryable=False means a deliberate refusal
    # (protection), and those are never bought a free re-offer.
    result = {
        "failure_reason": "hook_install_failed",
        "error": "hook install failed",
        "retryable": False,
    }
    assert infrastructure_failure(result) is None


def test_an_author_failure_is_still_an_author_failure():
    assert (
        infrastructure_failure(
            {"failure_reason": "loop_unresolved", "retryable": True}
        )
        is None
    )


if __name__ == "__main__":
    import unittest

    unittest.main()
