"""The governance task's SQL handling, without Spark; the masks themselves are tested as each
role on Databricks (ADR 0010)."""

from pathlib import Path
from unittest.mock import MagicMock

import pytest

from gridprice.jobs import governance
from gridprice.pii.vault import PII

ENGINEER = "195960a2-cc35-4f73-9ea5-02de42791ee7"
ANALYST = "2a1b3c4d-0000-4000-8000-000000000001"
AUDITOR = "2a1b3c4d-0000-4000-8000-000000000002"
ANALYST_ES = "2a1b3c4d-0000-4000-8000-000000000003"
PRINCIPALS = {
    "engineer": ENGINEER,
    "analyst": ANALYST,
    "auditor": AUDITOR,
    "analyst_es": ANALYST_ES,
}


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
    ("catalog", "principals", "message"),
    [
        ("gridprice_dev; DROP TABLE x", PRINCIPALS, "not a plain catalog name"),
        ("Gridprice", PRINCIPALS, "not a plain catalog name"),
        ("gridprice_dev", {**PRINCIPALS, "engineer": "gridprice-engineer"}, "not an application"),
        (
            "gridprice_dev",
            {**PRINCIPALS, "analyst_es": f"{ANALYST_ES}'; DROP TABLE x"},
            "analyst_es: not an application ID",
        ),
        ("gridprice_dev", {"engineer": ENGINEER}, "principals must be exactly"),
    ],
)
def test_refuses_values_that_could_change_the_sql(
    catalog: str, principals: dict[str, str], message: str
) -> None:
    spark = MagicMock()
    with pytest.raises(ValueError, match=message):
        governance.apply_governance(spark, catalog, principals, governance.SQL_DIR)
    spark.sql.assert_not_called()


def test_fails_when_there_is_no_sql(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        governance.apply_governance(MagicMock(), "gridprice_dev", PRINCIPALS, tmp_path)


def test_runs_every_file_in_name_order(tmp_path: Path) -> None:
    (tmp_path / "b.sql").write_text("SELECT 'b';\n")
    (tmp_path / "a.sql").write_text("SELECT '${catalog}';\nSELECT '${engineer}';\n")
    spark = MagicMock()
    governance.apply_governance(spark, "gridprice_dev", PRINCIPALS, tmp_path)
    run = [call.args[0] for call in spark.sql.call_args_list]
    assert run == ["SELECT 'gridprice_dev'", f"SELECT '{ENGINEER}'", "SELECT 'b'"]


def test_the_vault_sql_masks_and_tags_every_pii_column() -> None:
    # PII is the vault's own column list: a PII column added there without a mask fails here.
    sql = "\n".join(
        governance.statements(
            (governance.SQL_DIR / "vault.sql").read_text(),
            catalog="gridprice_dev",
            **PRINCIPALS,
        )
    )
    for column in PII:
        assert f"ALTER COLUMN {column} SET MASK gridprice_dev.governance." in sql
        assert f"ALTER COLUMN {column} SET TAGS ('pii' = " in sql
    assert "ALTER COLUMN customer_id SET MASK" not in sql
    assert "ALTER COLUMN country_code SET MASK" not in sql


def test_main_applies_the_repo_sql_with_every_role(monkeypatch: pytest.MonkeyPatch) -> None:
    spark = MagicMock()
    builder = MagicMock()
    builder.getOrCreate.return_value = spark
    monkeypatch.setattr(governance.DatabricksSession, "builder", builder)
    argv = ["governance.py", "--catalog", "gridprice_prod", "--engineer", ENGINEER]
    argv += ["--analyst", ANALYST, "--auditor", AUDITOR, "--analyst-es", ANALYST_ES]
    monkeypatch.setattr("sys.argv", argv)
    governance.main()
    run = [call.args[0] for call in spark.sql.call_args_list]
    assert any(
        statement.startswith("CREATE TABLE IF NOT EXISTS gridprice_prod.governance.role_members")
        for statement in run
    )
    assert any("gridprice_prod.pii.erasure_requests" in statement for statement in run)
    assert any(f"('{ENGINEER}', 'engineer')" in statement for statement in run)
    assert any(f"('{ANALYST_ES}', 'ES')" in statement for statement in run)


def test_the_row_filter_sql_lists_every_role_and_filters_the_vault_by_country() -> None:
    sql = "\n".join(
        governance.statements(
            (governance.SQL_DIR / "row_filters.sql").read_text(),
            catalog="gridprice_dev",
            **PRINCIPALS,
        )
    )
    # Default deny: every role, and the job's own identity, must be listed.
    for principal in (ENGINEER, ANALYST, AUDITOR):
        assert f"('{principal}', '*')" in sql
    assert f"('{ANALYST_ES}', 'ES')" in sql
    assert "(current_user(), '*')" in sql
    assert "WHEN NOT MATCHED BY SOURCE THEN DELETE" in sql
    assert (
        "ALTER TABLE gridprice_dev.pii.customer_vault SET ROW FILTER "
        "gridprice_dev.governance.filter_by_country ON (country_code)"
    ) in sql


def test_the_bill_sets_the_same_row_filter_on_databricks_only() -> None:
    model = (
        Path(__file__).parents[1] / "dbt" / "models" / "marts" / "monthly_bill.sql"
    ).read_text()
    assert "'.governance.filter_by_country', 'columns': ['country_code']" in model
    assert "if target.type == 'databricks' else none" in model
