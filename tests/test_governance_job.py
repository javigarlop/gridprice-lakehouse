"""The governance task's SQL handling, without Spark; the masks themselves are tested as each
role on Databricks (ADR 0010)."""

from pathlib import Path
from unittest.mock import MagicMock

import pytest

from gridprice.jobs import governance
from gridprice.pii.vault import PII

ENGINEER = "195960a2-cc35-4f73-9ea5-02de42791ee7"


def test_splits_on_line_end_semicolons_drops_comments_and_fills_placeholders() -> None:
    sql = "-- a comment; not a statement\nSELECT 1\nFROM ${catalog}.t;\n\nSELECT '${engineer}';\n"
    assert list(governance.statements(sql, catalog="c", engineer="e")) == [
        "SELECT 1\nFROM c.t",
        "SELECT 'e'",
    ]


def test_a_placeholder_without_a_value_fails_before_any_sql() -> None:
    with pytest.raises(KeyError, match="schema"):
        list(governance.statements("SELECT * FROM ${schema}.t;", catalog="c"))


@pytest.mark.parametrize(
    ("catalog", "engineer", "message"),
    [
        ("gridprice_dev; DROP TABLE x", ENGINEER, "not a plain catalog name"),
        ("Gridprice", ENGINEER, "not a plain catalog name"),
        ("gridprice_dev", "gridprice-engineer", "not an application ID"),
        ("gridprice_dev", f"{ENGINEER}'; DROP TABLE x", "not an application ID"),
    ],
)
def test_refuses_values_that_could_change_the_sql(
    catalog: str, engineer: str, message: str
) -> None:
    spark = MagicMock()
    with pytest.raises(ValueError, match=message):
        governance.apply_governance(spark, catalog, engineer, governance.SQL_DIR)
    spark.sql.assert_not_called()


def test_fails_when_there_is_no_sql(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        governance.apply_governance(MagicMock(), "gridprice_dev", ENGINEER, tmp_path)


def test_runs_every_file_in_name_order(tmp_path: Path) -> None:
    (tmp_path / "b.sql").write_text("SELECT 'b';\n")
    (tmp_path / "a.sql").write_text("SELECT '${catalog}';\nSELECT '${engineer}';\n")
    spark = MagicMock()
    governance.apply_governance(spark, "gridprice_dev", ENGINEER, tmp_path)
    run = [call.args[0] for call in spark.sql.call_args_list]
    assert run == ["SELECT 'gridprice_dev'", f"SELECT '{ENGINEER}'", "SELECT 'b'"]


def test_the_vault_sql_masks_and_tags_every_pii_column() -> None:
    # PII is the vault's own column list: a PII column added there without a mask fails here.
    sql = "\n".join(
        governance.statements(
            (governance.SQL_DIR / "vault.sql").read_text(),
            catalog="gridprice_dev",
            engineer=ENGINEER,
        )
    )
    for column in PII:
        assert f"ALTER COLUMN {column} SET MASK gridprice_dev.governance." in sql
        assert f"ALTER COLUMN {column} SET TAGS ('pii' = " in sql
    assert "ALTER COLUMN customer_id SET MASK" not in sql
    assert "ALTER COLUMN country_code SET MASK" not in sql


def test_main_applies_the_repo_sql_with_both_arguments(monkeypatch: pytest.MonkeyPatch) -> None:
    spark = MagicMock()
    builder = MagicMock()
    builder.getOrCreate.return_value = spark
    monkeypatch.setattr(governance.DatabricksSession, "builder", builder)
    argv = ["governance.py", "--catalog", "gridprice_prod", "--engineer", ENGINEER]
    monkeypatch.setattr("sys.argv", argv)
    governance.main()
    run = [call.args[0] for call in spark.sql.call_args_list]
    assert any(
        statement.startswith("CREATE TABLE IF NOT EXISTS gridprice_prod.governance.role_members")
        for statement in run
    )
    assert any("gridprice_prod.pii.erasure_requests" in statement for statement in run)
    assert any(f"('{ENGINEER}', 'engineer')" in statement for statement in run)
