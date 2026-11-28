"""Deterministic review/delivery engine (docs/control-plane/REVIEW-ENGINE-20261110.md).

The engine owns every verifiable step of a review or a delivery gate -- checkout
facts, merge base, diff hash, the empty-diff decision, the no-fabrication check,
the verdict artifact write, the push and the remote SHA check -- and signs the
result as a versioned envelope (HMAC-SHA256 over canonical JSON, the ic-engine
contract). A model supplies judgement only, through one tool
(``submit_verdict``), served over MCP-HTTP on localhost.

Stdlib only: the same files ship on the worker line, in the engine container and
on the bus, which verifies the envelope and counts (dry run) or refuses
(enforce) the ones it cannot verify.

Switches (every one defaults OFF; see ``hive/engine/README.md``):

* ``HIVE_REVIEW_ENGINE``   off | shadow | on   -- review jobs
* ``HIVE_DELIVERY_ENGINE`` off | shadow | on   -- authoring delivery gates
* ``HIVE_ENGINE_GATE``     off | dry_run | enforce -- the bus
  (staged enforcement: ``HIVE_ENGINE_GATE_ENFORCE_SOURCES`` / ``_ENFORCE_CLASSES`` / ``_COMMENT_POLICY``,
  see ``docs/control-plane/ENGINE-GATE-ENFORCE-ROLLOUT.md``)
"""

from __future__ import annotations

ENGINE_VERSION = "hive-engine/0.1.0"

__all__ = ["ENGINE_VERSION"]
