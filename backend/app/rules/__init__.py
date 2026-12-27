"""Loads the YAML rule catalogues (cached)."""
from __future__ import annotations

from functools import lru_cache
from pathlib import Path
from typing import Any

import yaml

RULES_DIR = Path(__file__).parent

CLASS_RANK = {"supported": 0, "convertible": 1, "warning": 2, "unsupported": 3}
CLASS_SEVERITY = {"supported": "info", "convertible": "info", "warning": "warning", "unsupported": "error"}


@lru_cache
def type_catalogue() -> dict[str, Any]:
    with open(RULES_DIR / "type_mappings.yaml", encoding="utf-8") as fh:
        return yaml.safe_load(fh)


@lru_cache
def rule_catalogue() -> dict[str, dict[str, Any]]:
    with open(RULES_DIR / "compatibility_rules.yaml", encoding="utf-8") as fh:
        data = yaml.safe_load(fh)
    return {r["id"]: r for r in data["rules"]}


def limits() -> dict[str, Any]:
    return type_catalogue()["limits"]


def worst_class(classes: list[str]) -> str:
    if not classes:
        return "supported"
    return max(classes, key=lambda c: CLASS_RANK.get(c, 0))
