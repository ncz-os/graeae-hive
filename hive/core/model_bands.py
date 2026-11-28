"""Strength equivalence for routing; never changes review approval floors."""

from __future__ import annotations

import json
import math
import os
from pathlib import Path

from hive import review_policy
from hive.core.model_registry import load_registry

BANDS = ("S1", "S2", "S3", "S4")


class ModelBands:
    def __init__(self, *, registry=None):
        self.registry = registry or load_registry()
        path = review_policy.strength_path()
        if not os.environ.get("HIVE_MODEL_STRENGTH") and Path("/etc/hive/model-strength.json").exists():
            path = Path("/etc/hive/model-strength.json")
        data = review_policy._load(path)
        self.models = data["models"]
        self.aliases = dict(data["aliases"])
        # Registry keys and host role spellings resolve to the served model; snapshot aliases win.
        for model in self.registry.models:
            self.aliases.setdefault(model.key.lower(), model.model)
            if model.knemon_alias:
                self.aliases.setdefault(model.knemon_alias.lower(), model.model)
        for host, slots in self.registry.hosts.items():
            for slot, key in slots.items():
                entry = self.registry.by_key(key)
                if entry:
                    self.aliases.setdefault(f"{host}-{slot.removeprefix('zoder_')}".lower(), entry.model)
        self.edges = tuple(float(x) for x in json.loads(os.environ.get("HIVE_MODEL_BAND_EDGES", "[0.80,0.70,0.60]")))
        if (
            len(self.edges) != 3
            or not all(math.isfinite(x) and 0 <= x <= 1 for x in self.edges)
            or not (self.edges[0] > self.edges[1] > self.edges[2])
        ):
            raise ValueError("band edges must be three decreasing scores in [0,1]")
        self.overrides = {}
        path = os.environ.get("HIVE_MODEL_BANDS_FILE")
        if path:
            override = json.loads(Path(path).read_text())
            for model, band in override.items():
                if model == "equivalent":
                    continue
                if band not in BANDS:
                    raise ValueError(f"invalid band for {model}: {band}")
                canonical = self.canonical(model)
                if canonical in self.overrides and self.overrides[canonical] != band:
                    raise ValueError(f"conflicting overrides for {model}")
                self.overrides[canonical] = band
            # Groups are explicit equivalence assertions. Without a band override use the weakest member,
            # so an unknown name can never silently promote a scored model.
            for group in override.get("equivalent", []):
                if not isinstance(group, list) or not group:
                    raise ValueError("equivalent must contain nonempty model lists")
                members = [self.canonical(m) for m in group]
                explicit = {self.overrides[m] for m in members if m in self.overrides}
                if len(explicit) > 1:
                    raise ValueError("conflicting equivalent group bands")
                band = next(iter(explicit)) if explicit else max((self.band(m) for m in members), key=BANDS.index)
                self.overrides.update({m: band for m in members})

    def canonical(self, model):
        name = str(model or "").removeprefix("model:")
        seen = set()
        while name not in self.models and name.lower() in self.aliases and name.lower() not in seen:
            seen.add(name.lower())
            name = self.aliases[name.lower()]
        if name in self.models:
            return name
        return next((m for m in self.models if m.lower() == name.lower()), name.lower())

    def band_for_score(self, score):
        if score is None or not math.isfinite(float(score)) or not 0 <= float(score) <= 1:
            return "S4"
        return next((BANDS[i] for i, edge in enumerate(self.edges) if float(score) >= edge), "S4")

    def band(self, model):
        name = self.canonical(model)
        if name in self.overrides:
            return self.overrides[name]
        row = self.models.get(name, {})
        try:
            return self.band_for_score(row.get("score"))
        except (ValueError, TypeError):
            return "S4"
