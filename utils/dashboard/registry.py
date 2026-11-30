"""Read PCLA registry metadata without importing models or any demo."""
from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

# PCLA's registry stores path prefixes for these trained model seeds.
_MODEL_SEEDS = {
    "tfv4_l6": range(3), "tfv4_lav": range(3),
    "tfv4_wp": range(3), "tfv4_aim": range(3),
    "carl_carl": range(2), "carl_roach": range(5),
    "carl_plant": range(5), "plant2_plant2": range(3),
}


def agent_catalog(root: Path, *, excluded_families=()) -> dict[str, dict[str, Any]]:
    """Expand the installed registry without importing any agents or models."""
    root = Path(root)
    excluded = {family.lower() for family in excluded_families}
    registry = json.loads((root / "agents.json").read_text(encoding="utf-8"))
    result = {}
    for family, variants in registry.items():
        if family.lower() in excluded:
            continue
        for variant, entry in variants.items():
            name = f"{family}_{variant}"
            seeds = entry.get("seeds", _MODEL_SEEDS.get(name, (None,)))
            for seed in seeds:
                selector = name if seed is None else f"{name}_{seed}"
                # Match give_path(): insert the seed before the config extension.
                base, extension = os.path.splitext(entry["config"])
                config = entry["config"] if seed is None else f"{base}{seed}{extension}"
                result[selector] = {"agent": entry["agent"], "config": config}
    return dict(sorted(result.items()))


def unavailable_assets(root: Path, entry: dict[str, Any]) -> str:
    root = Path(root)
    missing = [str(root / entry[key]) for key in ("agent", "config")
               if not (root / entry[key]).exists()]
    return "Missing PCLA assets: " + ", ".join(missing) if missing else ""
