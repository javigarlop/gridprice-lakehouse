"""Data quality rules: one YAML file (``silver.yml``), compiled for both targets.

``load_rules`` reads and validates the file. ``gridprice.rules.spark.with_rejections`` turns the
rules into a ``_rejections`` column, and ``gridprice.platform.expect_all`` into Lakeflow
expectations on Databricks.
"""

import re
from dataclasses import dataclass
from functools import cache
from pathlib import Path
from typing import Any

import yaml

RULES_FILE = Path(__file__).with_name("silver.yml")
NAME = re.compile(r"[a-z][a-z0-9_]*")


@dataclass(frozen=True)
class Rule:
    name: str
    description: str
    condition: str


def _parse_rule(dataset: str, entry: dict[str, Any]) -> Rule:
    if set(entry) != {"name", "description", "condition"}:
        raise ValueError(f"{dataset}: each rule needs name, description and condition")
    rule = Rule(**{key: str(value).strip() for key, value in entry.items()})
    if not NAME.fullmatch(rule.name):
        raise ValueError(f"{dataset}: rule name {rule.name!r} is not snake_case")
    if not rule.condition:
        raise ValueError(f"{dataset}.{rule.name}: empty condition")
    return rule


def parse_rules(document: dict[str, Any]) -> dict[str, tuple[Rule, ...]]:
    """Check a parsed rules document and return its rules per dataset."""
    rules: dict[str, tuple[Rule, ...]] = {}
    for dataset, entries in document.items():
        if not isinstance(entries, list) or not entries:
            raise ValueError(f"{dataset}: expected a non-empty list of rules")
        parsed = tuple(_parse_rule(dataset, entry) for entry in entries)
        if len({rule.name for rule in parsed}) != len(parsed):
            raise ValueError(f"{dataset}: duplicate rule names")
        rules[dataset] = parsed
    return rules


@cache
def load_rules(dataset: str) -> tuple[Rule, ...]:
    """The rules for one dataset, from ``silver.yml``."""
    rules = parse_rules(yaml.safe_load(RULES_FILE.read_text()))
    if dataset not in rules:
        raise KeyError(f"no rules for {dataset!r} in {RULES_FILE.name}")
    return rules[dataset]
