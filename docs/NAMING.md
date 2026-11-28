# Naming: the Hive control plane keeps the name graeae-hive

Decision: 2026-11-15, by the operator. Recorded in MNEMOS as `mem_1794765221853_769eca`.

The operator's words: "ok keep as graae-hive" (a typo for `graeae-hive`), given after a proposal to rename the public repo to `hive` and
after the suggestions "Mnemos Hive" and "Zoder Hive" were advised against.

## What stays exactly as it is

- the product and repository name `graeae-hive` (GitLab `ncz-os/graeae-hive`, ARGONAS `graeae-hive.git`);
- the Python package `hive.*`, the services (`graeae-hive.service`, `hive-cp-runner.service`) and every `HIVE_*` setting name;
- the public repository is NOT renamed to `hive`.

## What is allowed

Site pages and documentation may say "Hive" and may describe it as part of the Mnemos stack. Hive remains a separable platform
service (ratified 2026-06-15, `docs/MNEMOS_CORE_BOUNDARY.md` in the mnemos repository) and is forge-agnostic: it schedules any worker
(zoder, codex, opencode, zeroclaw).

## Related decision of the same day

One repository name, two views: the internal development copy (ARGONAS, with tests) is the source of truth for this repository, and the
public GitLab copy is a curated distribution without tests or working evidence.
