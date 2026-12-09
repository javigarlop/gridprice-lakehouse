"""The pii column tags set on Databricks match the contracts' restricted columns (ADR 0015)."""

from __future__ import annotations

import re
from pathlib import Path

from gridprice.governance.pii_scan import PII_CLASSIFICATION, PII_TAG, load_contracts

ROOT = Path(__file__).parents[1]
SQL_DIR = ROOT / "governance" / "databricks"
_COLUMN_TAG = re.compile(
    r"ALTER TABLE \$\{catalog\}\.(\w+\.\w+) ALTER COLUMN (\w+) SET TAGS \('pii' = '(\w+)'\)"
)


def sql_tags() -> dict[str, dict[str, str]]:
    """Table -> column -> pii category, from every governance SQL file."""
    tags: dict[str, dict[str, str]] = {}
    for path in sorted(SQL_DIR.glob("*.sql")):
        for table, column, category in _COLUMN_TAG.findall(path.read_text()):
            tags.setdefault(table, {})[column] = category
    return tags


def contract_tags() -> dict[str, dict[str, str]]:
    """Table -> column -> pii category, from the contracts' restricted columns."""
    tags: dict[str, dict[str, str]] = {}
    for table, columns in load_contracts(ROOT / "contracts").items():
        for column, prop in columns.items():
            if prop.classification == PII_CLASSIFICATION:
                (tag,) = prop.pii_tags
                tags.setdefault(table, {})[column] = tag.removeprefix(PII_TAG)
    return tags


def test_every_contracted_pii_column_is_tagged_on_databricks() -> None:
    sql = sql_tags()

    for table, columns in contract_tags().items():
        assert sql.get(table) == columns, table


def test_tags_on_contracted_tables_are_in_the_contract() -> None:
    contracts = contract_tags()

    for table in set(sql_tags()) & set(load_contracts(ROOT / "contracts")):
        assert sql_tags()[table] == contracts.get(table, {}), table


def test_bronze_customers_is_tagged() -> None:
    assert len(sql_tags()["bronze.customers"]) == 9
