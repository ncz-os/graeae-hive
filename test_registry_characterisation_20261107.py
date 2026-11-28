"""Module pointer: the harness registry characterisation lives elsewhere.

This file was created on this branch (commit 65bad3e4) under the mistaken
belief that the task's registry was ``hive/registry.py`` — the repo-registry
discovery module. ``hive/registry.py`` is already fully characterised by
``test_registry_characterisation_20261102.py`` and the 2026-11-07 follow-up
suite for that module now lives on a separate branch; the discovery-module
pins were moved there instead of being deleted.

The ``hive/harness/registry.py`` characterisation requested by this job is in
``test_harness_registry_characterisation_20261107.py`` — see its module
docstring for the pinned surface and the DEFECT-1 xfail.
"""

from __future__ import annotations
