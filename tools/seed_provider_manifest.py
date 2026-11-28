"""Offline bootstrap from the staged zoder corpus and committed equivalence inventory.

Usage: python -m tools.seed_provider_manifest /path/to/zoder
Daily refresh/deployment belongs to fleet-ops; this preserves provenance for the seed.
"""

import json
import sys
import tomllib
from pathlib import Path

from hive.core.model_registry import load_registry, price_for
from hive.core.provider_manifest import score_band


def render(data):
    def value(v):
        if isinstance(v, dict):
            return "{ " + ", ".join(f"{k} = {value(x)}" for k, x in v.items()) + " }"
        return json.dumps(v, ensure_ascii=False)

    lines = ["# Generated offline from zoder corpus + fleet equivalence inventory.", "version = 1"]
    for table in ("provider", "model", "grant", "complexity"):
        for name, fields in data[table].items():
            lines += ["", f"[{table}.{json.dumps(name)}]"]
            lines += [f"{k} = {value(v)}" for k, v in fields.items()]
    return "\n".join(lines) + "\n"


def generate(root, fleet=None):
    core = Path("hive/core")
    seeds = json.loads((core / "model-bands.json").read_text())["models"]
    limits = json.loads((core / "provider-limits.json").read_text())["providers"]
    corpus = json.loads((root / "corpus/model_corpus.json").read_text())
    catalog = json.loads((root / "pricing/catalog.json").read_text())["models"]
    overlay = json.loads((root / "bench/overlay.json").read_text())
    registry = load_registry()
    fleet_rows = tomllib.loads((fleet / "config.fleet.toml").read_text())["providers"] if fleet else []
    role_rows = json.loads((fleet / "provider-role-map.json").read_text())["providers"] if fleet else []
    roster = json.loads((core / "reviewer-roster.json").read_text())["routes"]
    providers = {}
    for p in limits:
        ident = p["id"]
        alias = p.get("inherits_limits_from", ident)
        if alias == "mimo" or ident == "mimo":
            alias = "mimo-plan"
        plan = alias in ("alibaba-plan", "mimo-plan")
        endpoint = next((m.endpoint for m in registry.models if m.provider == ident and m.endpoint), "")
        providers[ident] = dict(
            endpoint=endpoint,
            billing={"plan": "subscription"}.get(p["kind"], p["kind"]),
            concurrency_cap=p["concurrency_cap"] or 0,
            plan=plan,
            plan_lane=plan,
            quota_guard="alibaba"
            if alias == "alibaba-plan"
            else "mimo_budget"
            if alias == "mimo-plan"
            else "minimax"
            if alias == "minimax"
            else "deepseek_peak"
            if alias == "deepseek-direct"
            else "none",
            data_policy="unspecified",
            selector_provider=alias,
            family="unspecified",
            key_ref=ident.replace("-", "_"),
        )
    providers["mimo-plan"] = {**providers["mimo"], "selector_provider": "mimo-plan"}
    for alias in ("xiaomi-mimo", "xiaomi-mimo-pro"):
        providers[alias] = dict(providers["mimo-plan"])
    for p in providers.values():
        target = providers[p["selector_provider"]]
        p["concurrency_cap"] = target["concurrency_cap"]
        p["key_ref"] = target["key_ref"]
    for p in providers.values():
        matches = [
            r
            for r in fleet_rows
            if r["id"] in providers and providers[r["id"]]["selector_provider"] == p["selector_provider"]
        ]
        if matches:
            p["endpoint"] = matches[0].get("base_url", p["endpoint"])
            role = next((r for r in role_rows if r["provider_id"] == matches[0]["id"]), {})
            p["data_policy"] = role.get("data_policy", p["data_policy"])
        families = {
            m["family"]
            for m in seeds
            if any(providers.get(x, {}).get("selector_provider") == p["selector_provider"] for x in m["providers"])
        }
        p["family"] = next(iter(families)) if len(families) == 1 else "mixed" if families else "unspecified"
    # These CLI workers have no provider API endpoint; registry/fleet URLs
    # describe their local fallback engine, not the subscription provider.
    for ident in ("codex", "codex-worker"):
        providers[ident]["endpoint"] = ""
    models = {}
    for seed in seeds:
        name = seed["id"]
        aliases = [name, *seed["aliases"]]
        corpus_aliases = aliases + {
            "deepseek-flash": ["deepseek-v4-flash"],
            "muse-spark-1.3-contributor": ["muse-spark-1.3"],
        }.get(name, [])
        # Match public ids by exact leaf; harness case is intentionally preserved.
        leaves = [r for r in corpus["models"] if r["id"] in corpus_aliases or r["id"].split("/")[-1] in corpus_aliases]
        leaves.sort(key=lambda r: (not r["id"].startswith("aiand/"), r["id"]))
        row = leaves[0] if leaves else {}
        bench = {**overlay.get(row.get("id", "").split("/")[-1], {}), **row}
        score = bench.get("agentic_score", bench.get("w_swe"))
        base = dict(
            family=seed["family"],
            band=score_band(score),
            lanes=["code", "bulk", "hard", "review"],
            review_eligible=True,
            launch=name,
            serves=aliases,
            corpus_leaf=[
                r["id"] for r in leaves if "muse-spark-1.3" not in r["id"] or "muse-spark-1.3-contributor" in r["id"]
            ],
            source="zoder/corpus/model_corpus.json + pricing/catalog.json + bench/overlay.json"
            if leaves
            else "no_corpus_row",
            source_generated_at=corpus["generated"],
        )
        if score is not None:
            base["score"] = score
        econ = {**catalog.get(row.get("id"), {}), **row.get("economics", {})}
        for dest, src in [("price_in", "input_usd_per_mtok"), ("price_out", "output_usd_per_mtok")]:
            if econ.get(src) is not None:
                base[dest] = econ[src]
        if (
            not leaves
            and name in ("muse-wonder-1.0", "claude-sonnet-5-5", "muse-glimmer-30b", "tydeus-reviewer")
            and seed["score"] is not None
        ):
            base.update(
                score=seed["score"],
                band=score_band(seed["score"]),
                override={
                    "value": seed["score"],
                    "reason": "Operator-declared strength, 2026-11-17; no public corpus row",
                },
            )
        if "mimo" in name:
            base.update(lanes=["code", "bulk"] if "flash" in name else [], review_eligible=False)
        if "astra" in name:
            base.update(lanes=[], review_eligible=False)
        if "nemotron" in name:
            base["lanes"] = ["review"]
        candidates = list(dict.fromkeys(providers[p]["selector_provider"] for p in seed["providers"])) or ["unknown"]
        if name == "qwen38":
            candidates = ["tydeus-coder"]
        if name == "muse-glimmer-30b":
            candidates = ["cerberus-reviewer"]
        if name == "tydeus-reviewer":
            candidates = ["tydeus-reviewer"]
        for idx, provider in enumerate(candidates):
            ident = name if idx == 0 else provider + "/" + name

            def belongs(alias, provider=provider):
                owner = next(
                    (p for p in sorted(providers, key=len, reverse=True) if alias == p or alias.startswith(p + "/")),
                    None,
                )
                if owner is None:
                    return True
                # Local legacy spellings stay attached to their dedicated engine.
                return (
                    owner == "local"
                    and providers[provider]["billing"] == "local"
                    or providers[owner]["selector_provider"] == provider
                )

            model = {**base, "provider": provider, "serves": [a for a in base["serves"] if belongs(a)]}
            rr = next(
                (
                    r
                    for r in roster
                    if r["model_id"] in aliases and providers[r["provider_id"]]["selector_provider"] == provider
                ),
                None,
            )
            if rr:
                flags = rr.get("flags", {})
                if flags.get("review_only") or flags.get("seat"):
                    model["lanes"] = ["review"]
                if flags.get("operator_only") or rr.get("location") == "worker":
                    model["lanes"] = []
                model["launch"] = rr["id"]
                model["serves"] += [rr["id"], *rr.get("roles", [])]
            if name == "qwen38":
                model["launch"] = "tydeus-coder"
            if provider == "alibaba-plan":
                model["launch"] = next(
                    (a for a in aliases if a.startswith("alibaba-plan-")), "alibaba-plan-" + name.split("/")[-1]
                )
            if name == "mimo-v2.6-flash":
                model["launch"] = "mimo_flash"
            if name == "mimo-v2.6-pro":
                model["launch"] = "mimo_pro"
            fleet_match = next(
                (
                    r
                    for r in fleet_rows
                    if r["id"] in providers
                    and providers[r["id"]]["selector_provider"] == provider
                    and any(a in r.get("serves", []) for a in aliases)
                ),
                None,
            )
            if fleet_match:
                model["launch"] = fleet_match.get("engine_provider_ref", "").removeprefix("custom.") or model["launch"]
                model["serves"] = list(dict.fromkeys([*model["serves"], fleet_match["id"], model["launch"]]))
            prices = next((price_for(a) for a in (ident, *model["serves"]) if price_for(a) is not None), None)
            if prices is not None:
                model.update(price_in=prices[0], price_out=prices[1])
            models[ident] = model
    grants = {}
    for host in ("cerberus", "tydeus", "hydra", "proteus", "ultra", "minos", "eih", "pythia", "studio", "argonas"):
        ps = [
            p
            for p, v in providers.items()
            if (not v["plan"] or host == "cerberus")
            and (v["billing"] != "local" or p.startswith(host) or (p == "local" and host == "cerberus"))
        ]
        ms = [m for m, v in models.items() if v["provider"] in ps and "astra" not in m]
        grants[host] = dict(providers=ps, models=ms)
    policy = {
        t: dict(
            author_band=b, reviewer_band=b, min_reviewers=2 if t == "critical" else 1, distinct_reviewer_family=True
        )
        for t, b in [("light", "S3"), ("standard", "S2"), ("heavy", "S2"), ("critical", "S1")]
    }
    return dict(provider=providers, model=models, grant=grants, complexity=policy)


if __name__ == "__main__":
    Path("hive/core/provider-manifest.toml").write_text(
        render(generate(Path(sys.argv[1]), Path(sys.argv[2]) if len(sys.argv) > 2 else None))
    )
