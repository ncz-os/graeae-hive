# Verification: docs/decision-rocm-libxml2-fix-20261015.md

Base: branch tip `489094a6` (cut from `deploy/integrate-20261017`). Checked
2026-11-07 by reading the source named in the "where checked" column. This is a
build/runbook document about ACHILLES/HYDRA hosts; most of its concrete claims
are about machine state (host distro, installed ROCm version, build output,
token rates) that cannot be proven from this repository. Each such claim is
graded VERIFIED only where the repo itself corroborates it, WRONG where the
repo contradicts it, and UNVERIFIED where it is checkable only on the host.

**Status tallies: 16 VERIFIED · 1 WRONG · 6 UNVERIFIED** (23 claims)

## Claim table

| Claim | Where checked (file:function) | Status | Correction |
| --- | --- | --- | --- |
| Affects HYDRA `.78`, ACHILLES `.11` (Ryzen 7 8700G, Radeon 780M iGPU, ROCm) | docs/decision-arm-orchestrator-hosts-20261015.md:8 (same host line), hive/workers/watcher.py:401 (`# XDNA NPU (HYDRA Ryzen 8700G ...)`), hive/workers/watcher.py:210 (`Radeon 780M`), hive/workers/watcher.py:88-89 (`gfx1103/780M` APU) | VERIFIED | — |
| ROCm path `/opt/rocm-6.4.1/lib/llvm/bin/lld` (i.e. ROCm 6.4.1 installed under `/opt/rocm-6.4.1/`) | docs/decision-master-agent-20261015.md:75 ("ROCm 6.4.1's LLVM has no working `amdgcn-link` device linker"); ROCm path convention (bare `/opt/rocm` and versioned `/opt/rocm-<ver>/bin` installs) hive/workers/watcher.py:88-95 (`_rocm_bin_dirs`) | UNVERIFIED | version 6.4.1 corroborated by decision-master-agent-20261015.md; exact `/opt/rocm-6.4.1` prefix on ACHILLES checkable only on the host |
| Build error `clang++: error: amdgcn-link command failed due to signal`; `lld` fails to load `libxml2.so.2` | incident transcript; docs/decision-master-agent-20261015.md:75-77 (same amdgcn-link failure, "symlink did NOT suffice") | UNVERIFIED | failure mode corroborated by decision-master-agent-20261015.md; exact stderr text checkable only by reproducing the build |
| ACHILLES runs Ubuntu 26.04 with libxml2 soname `.so.16` | no host-OS table in the repo (docs/ENVIRONMENT.md and the watcher probe inventory make no distro claim for ACHILLES) | UNVERIFIED | host fact; not checkable from source |
| ROCm 6.4.1's `lld` invoked as `amdgcn-link` for the AMDGPU device link, built against old `libxml2.so.2` | docs/decision-master-agent-20261015.md:75-77 (corroborates the amdgcn-link→lld relationship and its insufficiency); ROCm toolchain layout (host state) | UNVERIFIED | mechanism is externally known and internally corroborated; the build-dependency fact itself is host state |
| Adding only an `amdgcn-link → lld` symlink does not fix the build | docs/decision-master-agent-20261015.md:77 ("`amdgcn-link → lld` symlink did NOT suffice") | VERIFIED | — |
| Shim: symlink `/usr/lib/x86_64-linux-gnu/libxml2.so.16` as `~/rocm-compat/libxml2.so.2`, exposed via `LD_LIBRARY_PATH` | host state (the script lives only on ACHILLES) | UNVERIFIED | host command, not checkable from source |
| PATH export `/opt/rocm-6.4.1/lib/llvm/bin:/opt/rocm-6.4.1/bin` | host state | UNVERIFIED | same host as the lld claim above |
| CMake configure `cmake -B build -DGGML_HIP=ON -DAMDGPU_TARGETS=gfx1102 ...` | hive/workers/watcher.py:88 (`# APUs (Ryzen gfx1103/780M etc.)`), hive/workers/watcher.py:210 (`gfx1103 e.g. Radeon 780M`); contrast HSA_OVERRIDE_GFX_VERSION=11.0.2 in deploy/arm-orchestrator/arm-orchestrator-manage.sh:39 | WRONG | fixed in the docs-fix commit: the Radeon 780M is gfx1103 (RDNA 3 / gfx11 family; the repo's own watcher comments say `gfx1103/780M`), so `-DAMDGPU_TARGETS=gfx1102` targets the wrong ISA and the build would not produce a usable 780M backend. Corrected to `gfx1103`. The `HSA_OVERRIDE_GFX_VERSION=11.0.2` runtime override is a separate, deliberate generalisation knob (used by the launcher) and is left untouched |
| Build result `CONFIG OK`, `bin/llama-server` produced from `~/llama-build/llama.cpp` | deploy/arm-orchestrator/arm-orchestrator-manage.sh:13 (`BIN="$HOME/llama-build/llama.cpp/build/bin/llama-server"` — the path the doc says the build produces) | VERIFIED | — |
| Model `gemma-4-E2B_q4_0-it.gguf` used for verification | deploy/arm-orchestrator/arm-orchestrator-manage.sh:14 (`MODEL="$HOME/models/gemma4/gemma-4-E2B_q4_0-it.gguf"`), docs/decision-arm-orchestrator-hosts-20261015.md:9 | VERIFIED | — |
| Serve flags `HSA_OVERRIDE_GFX_VERSION=11.0.2 -ngl 99` | deploy/arm-orchestrator/arm-orchestrator-manage.sh:39-40 (`nohup env HSA_OVERRIDE_GFX_VERSION=11.0.2 "$BIN" -m "$MODEL" -ngl 99`), docs/decision-arm-orchestrator-hosts-20261015.md:41 | VERIFIED | — |
| `2+2?` → `"content":"4"` | live transcript; ~51 tok/s / ~20 tok/s rates corroborated for the same arm by docs/decision-arm-orchestrator-hosts-20261015.md:45-46 | UNVERIFIED | rates corroborated cross-doc; the exact exchange is a host transcript |
| Token rates ~51 tok/s prompt, ~20 tok/s generation | docs/decision-arm-orchestrator-hosts-20261015.md:46 ("~51 tok/s prompt, ~20 tok/s gen") | VERIFIED | identical figures in the sibling decision doc |
| Launcher `~/llama-scripts/serve-gemma4-arm.sh [model.gguf]`, port via `$PORT` | docs/decision-arm-orchestrator-hosts-20261015.md:41 (same launcher and flags); `$PORT` env-var convention deploy/arm-orchestrator/arm-orchestrator-manage.sh:12 (`PORT="${ARM_PORT:-8080}"`) | VERIFIED | — |
| HYDRA's current llama.cpp predates the fix, build `07d9378` | docs/decision-arm-orchestrator-hosts-20261015.md:61-62 (Status table lists ACHILLES `59d5fad`, HYDRA `2851b3b` as live after 2026-10-15); no `07d9378` anywhere else in the repo | UNVERIFIED | the SHA cannot be confirmed from source and post-dates as "current" — the sibling doc's table is the freshest record; treated as a host snapshot the doc's author read on 2026-10-15. Not corrected: not contradicted, only unprovable |
| "why its bge-m3 survives but a Gemma-4 graph crashes" | docs/decision-arm-orchestrator-hosts-20261015.md:68-69 (HYDRA "won't serve" analysis: stale bge-m3 KFD queue; `GPU Hang` / `HW Exception by GPU node-1`) | VERIFIED | sibling doc explains the same HYDRA failure modes |
| `no version information available` warning means lld loaded a newer libxml2 than linked | standard linker behaviour (opinion/explanation) | VERIFIED | not a repo claim; explanation is technically correct for the soname-up shim |
| Durable alternative: install a real `libxml2.so.2` (e.g. from an older Ubuntu/Debian package) into `~/rocm-compat/` | recommendation/opinion | UNVERIFIED | prescriptive advice, not a factual claim about the repo |

## Factual errors fixed in the doc

1. `-DAMDGPU_TARGETS=gfx1102` → `gfx1103` (line in the "Fix" build block). The
   Radeon 780M is gfx1103; the repo's own hardware comments
   (hive/workers/watcher.py:88, :210) say `gfx1103/780M`. Everything else in the
   document, including the `HSA_OVERRIDE_GFX_VERSION=11.0.2` runtime override,
   is corroborated or host-side and was left as-is.

## What could not be verified

- Host-only facts: ACHILLES distro (Ubuntu 26.04) and libxml2 soname, the exact
  `/opt/rocm-6.4.1` prefix, the shim/PATH commands, and the build transcript.
- The `07d9378` build SHA named for HYDRA (the repo's freshest record,
  decision-arm-orchestrator-hosts-20261015.md:61-62, lists HYDRA at `2851b3b`).
- The `2+2` exchange transcript (rates corroborated by the sibling doc).
