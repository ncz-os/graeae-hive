# Public leak scan — graeae-hive

Report only. No file outside this one was edited. Scanned commit `795fa03`
(`master`) on 2026-11-01; 407 tracked files, of which 407 are text and were read.

**Values are masked in this report on purpose.** The report is itself committed
to a public repository, so naming the address or host that leaked would repeat
the leak. Every row gives `file:line`; open the line to see the value.

## Headline

- **The fleet's own `/24` is in the tree 124 times**, 81 of them in
  `data/repos.json`, which also carries 81 `ssh://<user>@` clone URLs naming a
  real local account — 162 of the 2,347 hits in that one file.
- **Host names are pervasive**: 1,519 mentions across 149 files, including
  434 `ce*****s`, 353 `ar*****s`, 229 `ty****s` and 171 `hy**a`. They appear in
  production code (`deploy/hive_worker.py`, `hive/workers/doctor.py`), in
  `deploy/*.env.example` files, and in the *public example* fleet inventory
  `docs/fleet-inventory.example.json`.
- **Internal working documents are committed**: 15 root-level `PLAN-FB*.md`
  files, `production-readiness-check.txt`, and `docs/verification/*` carry host
  names, addresses and internal reasoning that a public reader should not see.
- **No credential is exposed.** All 61 credential-shaped hits are fixtures,
  placeholders or variable references (see the credential section).

## Method

`git ls-files` at the commit above, text files only (no NUL byte in the first
8 KiB), one regex pass per line for six kinds. Documentation-range addresses
(`192.0.2.0/24`, `198.51.100.0/24`, `203.0.113.0/24`) and loopback are not
counted. Three excluded classes are listed under "Not leaks".

| Kind | Hits | Distinct values | Files |
|---|---:|---:|---:|
| `lan_address` | 127 | 18 | 14 |
| `ssh_user_url` | 120 | 9 | 16 |
| `internal_hostname` | 1,519 | 25 | 149 |
| `home_path` | 16 | 2 | 10 |
| `internal_service` | 504 | 7 | 68 |
| `credential_mention` | 61 | 41 | 26 |
| **Total** | **2,347** | | **185 of 407 files** |

Files with the most hits: `data/repos.json` (285),
`test_doctor_model_chain_20261031.py` (139), `deploy/hive_worker.py` (130),
`test_characterisation_fb75_20261031.py` (112), `test_doctor_failover.py` (110),
`test_model_registry.py` (63), `hive/workers/doctor.py` (59),
`test_doctor_sop_executor.py` (58).

## 1. `lan_address` — 127 hits, 18 values, 14 files

One private `/24` (a fleet subnet, 124 hits) plus two single `10/8` addresses in
tests. The dominant source is `data/repos.json`, the built repo catalog: every
entry carries its clone URL, so the address and the repo list leak together.

- `data/repos.json:22` (81 hits in the file), `docs/deepseek-spend-alert.md:49`,
  `docs/decision-master-agent-20261015.md:68`,
  `docs/investigation-no-repo-mapping-20261016.md:108`,
  `production-readiness-check.txt:107`,
  `tests/fixtures/fleet_inventory.test.json:5` (13 fixture hosts),
  `tests/fixtures/test_fleet_env.json:11`,
  `test_doctor_failover.py:23`, `test_repo_argonas_fallback.py:129`,
  `test_repo_registry.py:25`, `test_eih_probe.py:41`.

**Replacement rule.** Any address in the tree becomes a documentation-range
address with the last octet kept so a diff reads naturally:
`192.168.<fleet>.<n>` → `192.0.2.<n>` (and `198.51.100.<n>` / `203.0.113.<n>`
when two or more networks must stay distinguishable). `data/repos.json` is a
build artifact, so the durable fix is to build it with documentation addresses
and keep the real one only in `data/repos_overlay.json` outside the tree, or to
store the host as a placeholder and resolve it from the environment at load
time (`HIVE_ARGONAS_GIT_ROOT` already exists for the local case).

## 2. `ssh_user_url` — 120 hits, 9 values, 16 files

118 are `ssh://<user>@…` forms; the remainder are `ssh://{ARGONAS_USER}@`
templates and one `mnemos_dev@127.0.0.1` DSN. The account name is a real local
user, and it is joined to a real host and a real repo path in `data/repos.json`.

- `data/repos.json:22` (81), `hive/registry.py:39`,
  `deploy/hive_worker.py:2242`, `deploy/hive-verifier.env.example:8`,
  `hive/workers/merge_train.py:549`, `hive/workers/doctor.py:6598`,
  `hive/persistence/factory.py:24`,
  `test_submitter_controls_20261025.py:407`, `production-readiness-check.txt:107`.

**Replacement rule.** In code and docs write the placeholder form
`ssh://git@<git-host>/<git-root>/<repo>.git`, or better `${HIVE_GIT_BASE}/<repo>.git`
so the string is filled from the environment. In examples use
`ssh://git@git.example.invalid/srv/git/<repo>.git`. The account name never
appears literally; tests that need a user take it from a fixture field.

## 3. `internal_hostname` — 1,519 hits, 25 values, 149 files

The internal machine names, in production comments, env examples, model-routing
tables and tests. `deploy/*.env.example` is the sharpest case: those files are
supposed to carry placeholders only, and they name three hosts.

- `deploy/doctor.container.env.example:26`, `deploy/hive-verifier.env.example:13`,
  `deploy/hive_worker.py:65` (a comment naming two hosts),
  `deploy/hive_worker.py:134`, `deploy/arm-orchestrator/arm-orchestrator-manage.sh:2`,
  `hive/bus/domain/eligibility.py:101` (a host allowlist in code),
  `hive/workers/doctor.py:183` (HYDRA/ACHILLES in the model-routing comment),
  `data/repos.json:19`, `docs/fleet-inventory.example.json:20`,
  `test_doctor_model_chain_20261031.py` (139 hits),
  `test_doctor_failover.py` (106 hits), `test_scheduler.py:11`.

**Replacement rule.** Role names, not machine names: `bus-host`,
`build-host-a`/`build-host-b`, `gpu-host-1`, `db-primary`, `db-replica`,
`local-llm-1`, `local-llm-2`. Where code needs a real host it must come from the
fleet inventory or the environment and be referred to as `host`/`target` in
comments. The one legitimate exception is a host *allowlist*: keep the list, but
declare it in the fleet inventory rather than as literals in
`hive/bus/domain/eligibility.py`.

## 4. `home_path` — 16 hits, 2 values, 10 files

`/home/<user>` 13 times across 8 files (`deploy/hive-verifier.service` carries
3, `deploy/hive-verifier.env.example`, `deploy/systemd/eih-probe.service` and
`tests/fixtures/wss_driver.py` 2 each, and the remaining four one each), and
`/Users/<user>` 3 times across 2 files, two of which are in
`docs/HIVE-QUEUE-AUDIT-20261027.md` (`:102` and `:124`) and one in
`docs/TEST_PORTABILITY_INTEGRATE.md:4`. Together that is the 16 hits in 10 files
above. Both are the maintainer's account name.

- `deploy/arm-orchestrator/arm-orchestrator.service:8`,
  `docs/HIVE-QUEUE-AUDIT-20261027.md:102`.

**Replacement rule.** `/home/<user>` → `%h` in a systemd unit (or `/var/lib/<svc>`
for a dedicated service user), `<home>` in prose, `Path.home()` in Python.
Never a literal account name.

## 5. `internal_service` — 504 hits, 7 values, 68 files

368 `ei*h`, 77 `ci****i`, 46 `ic******e`, 11 `fleet-inventory`, 2 `bus.local`.
The first is an internal endpoint/gateway name that also names a repo path, so
it doubles as an internal topology hint.

- `deploy/hive_worker.py:17`, `PLAN-FB75.md` (the `eih-probe` line at the size
  cap), `data/repos.json:276`, `README.md:58`,
  `deploy/doctor.container.env.example:14`,
  `hive/core/models.py:25`, `scripts/audit_env_usage.py:33`.

**Replacement rule.** Public product names in docs and comments; for an internal
gateway the neutral phrase is "the LLM gateway" / "the internal provider
endpoint", with the concrete base URL read from `*_BASE_URL`. Dotted names in
examples become `<svc>.example.invalid`. Keep bare internal names only where
they are already public (the product's own name).

## 6. `credential_mention` — 61 hits, 41 values, 26 files

Every one is benign on inspection: variable references (`HIVE_BUS_TOKEN`,
`HIVE_BUS_ADMIN_TOKEN`), placeholders (`__MISSING__`, `sha…`, a 19-character
sentinel), and fixtures such as `token = "…"` inside a TOML test fixture whose
value begins `__M`. No private key block, no `ghp_`/`sk-` literal anywhere in
the tree (`git grep -E 'gh[pousr]_|sk-[A-Za-z0-9]{20,}|nsec1|BEGIN .*PRIVATE KEY'`
returns nothing).

Biggest sources: `tests/fixtures/fleet_ops_20261101/config.fleet.toml` (18
placeholder tokens), `test_fleet_config_roster_20261101.py` (7),
`hive/mcp/bridge.py:203` and `hive/workers/doctor.py:781` (both a ternary
choosing between two token *variables*), `hive/bus/deps.py:269`,
`hive/tools/eih_probe.py:275`.

**Replacement rule.** Keep synthetic values but make them self-describing and
impossible to mistake for real ones: `token = "test-token-not-a-secret"` or
`sk-test-0000000000000000`. Never a 19–32 character random-looking string even
in a fixture, because that is exactly what an automated scanner cannot tell
apart from a live key. Add the fixture prefix to `.gitguardian.yaml` so the
scanner stays quiet without being weakened.

## 7. Internal working documents (file level)

Fifteen `PLAN-FB*.md` at the repository root, `production-readiness-check.txt`,
plus `docs/verification/*`. These are working documents rather than a bulk
source: between them the 15 `PLAN-FB*.md` files carry 5 host-name hits. The
problem with them is category, not volume — they are internal reasoning in a
public tree, and they carry addresses the rest of this scan already lists. The
volume sits in tests and production code: `test_doctor_model_chain_20261031.py`
(139), `test_doctor_failover.py` (106), `data/repos.json` (103),
`deploy/hive_worker.py` (100), and for service names
`test_characterisation_fb75_20261031.py` (110).

**Replacement rule.** Planning and review artefacts belong in the internal repo
or a private branch; remove them from the public tree and add the pattern
(`PLAN-FB*.md`, `production-readiness-check.txt`, `*.err`) to `.gitignore`. If a
plan must be public, publish a rewritten summary with placeholders — never the
working file.

## Top 20 most revealing

| # | Kind | Location | Masked value |
|---:|---|---|---|
| 1 | `lan_address` | `data/repos.json:22` | `192.168.***.***` |
| 2 | `lan_address` | `docs/decision-master-agent-20261015.md:68` | `192.168.***.***` |
| 3 | `lan_address` | `docs/deepseek-spend-alert.md:49` | `192.168.***.***` |
| 4 | `lan_address` | `docs/investigation-no-repo-mapping-20261016.md:108` | `192.168.***.***` |
| 5 | `lan_address` | `production-readiness-check.txt:107` | `192.168.***.***` |
| 6 | `lan_address` | `test_doctor_claim_scope.py:19` | `192.168.***.***` |
| 7 | `lan_address` | `test_doctor_failover.py:23` | `192.168.***.***` |
| 8 | `lan_address` | `test_doctor_sop_executor.py:271` | `192.168.***.***` |
| 9 | `lan_address` | `test_eih_probe.py:41` | `10.1.***.***` |
| 10 | `lan_address` | `test_repo_argonas_fallback.py:129` | `192.168.***.***` |
| 11 | `lan_address` | `test_repo_registry.py:25` | `192.168.***.***` |
| 12 | `lan_address` | `tests/fixtures/fleet_inventory.test.json:5` | `192.168.***.***` |
| 13 | `lan_address` | `tests/fixtures/test_fleet_env.json:11` | `192.168.***.***` |
| 14 | `lan_address` | `tests/fixtures/zeroclaw_wss_worker_v2.py:32` | `192.168.***.***` |
| 15 | `ssh_user_url` | `deploy/hive-verifier.env.example:8` | `ssh://<user>@` |
| 16 | `ssh_user_url` | `deploy/hive_worker.py:2242` | `ssh://<user>@` |
| 17 | `ssh_user_url` | `hive/persistence/factory.py:24` | `mnemos_dev@<host>:` |
| 18 | `ssh_user_url` | `hive/registry.py:39` | `ssh://<user>@` |
| 19 | `ssh_user_url` | `hive/workers/doctor.py:6598` | `ssh://<user>@` |
| 20 | `ssh_user_url` | `hive/workers/merge_train.py:549` | `ssh://<user>@` |

Ranked by kind severity (addresses and clone URLs first), then by the order of
the file lists above.

## Not leaks (excluded from the counts)

- Documentation-range and loopback addresses (`192.0.2.*`, `198.51.100.*`,
  `203.0.113.*`, `127.0.0.1`, `0.0.0.0`).
- `Path.home` — a Python attribute, not a host name (one scanner false positive,
  `hive/core/models.py:25`).
- One of the host tokens is also the name of a reviewer model alias the product
  exposes (`…-reviewer`). It is counted here because the same token also names
  the machine; splitting the two would need a per-line judgement that this scan
  does not attempt. Flagged, not resolved.

## First three actions

1. Rebuild `data/repos.json` with documentation addresses and a placeholder git
   host; it carries 162 of the hits in one build artifact and is the single
   largest exposure.
2. Move the 15 `PLAN-FB*.md` files and `production-readiness-check.txt` out of
   the public tree (`git rm --cached`, keep locally) and add them to
   `.gitignore`.
3. Add a tree guard equivalent to the one the zoder tool runs
   (its `scripts/ci/public-repo-guard.py` — not present in this repository —
   checks a salted-digest denylist in CI),
   so the next `192.168.*` or host name cannot land. Until then the pattern
   recurs on every generated file.
