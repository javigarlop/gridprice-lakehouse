"""The erasure steps' SQL and control flow, without Spark (ADR 0011, ADR 0013).

End to end they run on dev and prod, and on the twin (make twin-erasure-request).
"""

from pathlib import Path
from unittest.mock import MagicMock

import pytest
from pyspark.sql import Row

from gridprice.erasure import flow
from gridprice.erasure.tables import LOCATIONS, Location, checked_ids, predicate
from gridprice.jobs import erasure

REQUEST = Row(request_id="r1", customer_id="C000002", requested_at=None)


def test_predicates_match_customers_meters_or_text() -> None:
    meters = ["ES-000002-1", "ES-000002-0"]
    by = {location.column: location for location in LOCATIONS}
    assert predicate(by["customer_id"], ["C000002"], meters) == "customer_id IN ('C000002')"
    assert predicate(by["meter_id"], ["C000002"], meters) == (
        "meter_id IN ('ES-000002-0', 'ES-000002-1')"
    )
    assert predicate(by["result_row"], ["C000002"], meters) == (
        "result_row RLIKE 'C000002|ES-000002-0|ES-000002-1'"
    )


def test_nothing_to_match_is_false_not_an_empty_in_list() -> None:
    assert predicate(Location("t", "meter_id", erase=True), ["C000002"], []) == "false"
    assert predicate(Location("t", "result_row", erase=True), [], []) == "false"


@pytest.mark.parametrize("value", ["C000002'; DROP TABLE x", "c000002", "", "C 2", "C" * 65])
def test_refuses_ids_that_could_change_the_sql(value: str) -> None:
    with pytest.raises(ValueError, match="not a customer or meter ID"):
        checked_ids([value])


def test_every_table_written_outside_the_pipeline_is_erased_and_every_view_checked() -> None:
    erased = {location.table for location in LOCATIONS if location.erase}
    assert erased == {
        "pii.customer_vault",
        "bronze.customers",
        "bronze.meters",
        "bronze.readings",
        "marts.monthly_bill",
        "marts_elementary.test_result_rows",
    }
    checked = {location.table.split(".")[0] for location in LOCATIONS if not location.erase}
    assert checked == {"silver", "gold", "marts"}  # marts: the twin's masked tables


def _spark(pending: list[Row], *, deleted: int = 3, found: int = 0) -> MagicMock:
    """A session whose queries answer like the erasure tables would."""
    spark = MagicMock()
    spark.catalog.tableExists.return_value = True
    erased = [Row(customer_id="C000001"), *[Row(customer_id=r.customer_id) for r in pending]]
    spark.table.return_value.select.return_value.collect.return_value = erased

    def sql(statement: str) -> MagicMock:
        result = MagicMock()
        if "FROM gridprice_dev.pii.erasure_requests AS r" in statement:
            result.collect.return_value = pending
        elif " UNION " in statement:
            result.collect.return_value = [Row(meter_id="ES-000002-0")]
        elif statement.startswith("DELETE"):
            result.collect.return_value = [(deleted,)]
        elif statement.startswith("SELECT count(*)"):
            result.collect.return_value = [(found,)]
        return result

    spark.sql.side_effect = sql
    return spark


def _statements(spark: MagicMock) -> list[str]:
    return [call.args[0].strip() for call in spark.sql.call_args_list]


@pytest.fixture
def no_landing(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    fake = MagicMock()
    fake.erase.return_value = {"landing/customers": 31}
    fake.scan.return_value = {"landing/customers": 0}
    monkeypatch.setattr(flow, "landing", fake)
    return fake


def test_erase_lists_the_customer_first_then_deletes_and_purges_then_audits(
    no_landing: MagicMock,
) -> None:
    spark = _spark([REQUEST])
    flow.erase(spark, "gridprice_dev", Path("/Volumes/x"))
    run = _statements(spark)
    merges = [i for i, s in enumerate(run) if s.startswith("MERGE INTO gridprice_dev.pii.erased")]
    deletes = [i for i, s in enumerate(run) if s.startswith("DELETE")]
    assert merges
    assert deletes
    assert merges[0] < deletes[0]
    assert "DELETE FROM gridprice_dev.bronze.readings WHERE meter_id IN ('ES-000002-0')" in run
    assert "REORG TABLE gridprice_dev.pii.customer_vault APPLY (PURGE)" in run
    assert not any("silver." in s and s.startswith("DELETE") for s in run)
    no_landing.erase.assert_called_once_with(
        Path("/Volumes/x"), ["C000002"], ["ES-000002-0"], keep_mtime=False
    )
    # The whole erased list, published before the landing files are cleaned.
    control = Path("/Volumes/control/erased_customers.txt")
    no_landing.publish_erased.assert_called_once_with(control, ["C000001", "C000002"])
    calls = [name for name, *_ in no_landing.mock_calls]
    assert calls.index("publish_erased") < calls.index("erase")
    rows = spark.createDataFrame.call_args.args[0]
    assert rows[0][:3] == ("r1", "C000002", "erased")
    assert rows[0][4]["landing/customers"] == 31
    assert run[-1].startswith("INSERT INTO gridprice_dev.pii.erasure_audit")


@pytest.mark.usefixtures("no_landing")
def test_erase_skips_purge_when_nothing_was_deleted() -> None:
    spark = _spark([REQUEST], deleted=0)
    flow.erase(spark, "gridprice_dev", Path("/Volumes/x"))
    assert not any(s.startswith("REORG") for s in _statements(spark))


def test_without_pending_requests_erase_only_republishes_and_verify_does_nothing(
    no_landing: MagicMock,
) -> None:
    for step in (flow.erase, flow.verify):
        spark = _spark([])
        step(spark, "gridprice_dev", Path("/Volumes/gridprice_dev/landing/raw"))
        assert len(_statements(spark)) == 1
        spark.createDataFrame.assert_not_called()
    no_landing.erase.assert_not_called()
    no_landing.publish_erased.assert_called_once_with(
        Path("/Volumes/gridprice_dev/landing/control/erased_customers.txt"), ["C000001"]
    )


@pytest.mark.usefixtures("no_landing")
def test_verify_writes_verified_when_nothing_is_left() -> None:
    spark = _spark([REQUEST], found=0)
    flow.verify(spark, "gridprice_dev", Path("/Volumes/x"))
    rows = spark.createDataFrame.call_args.args[0]
    assert rows[0][2] == "verified"
    assert set(rows[0][4]) == {location.table for location in LOCATIONS} | {"landing/customers"}


@pytest.mark.usefixtures("no_landing")
def test_verify_writes_failed_and_raises_when_rows_are_left() -> None:
    spark = _spark([REQUEST], found=2)
    with pytest.raises(RuntimeError, match="still found"):
        flow.verify(spark, "gridprice_dev", Path("/Volumes/x"))
    assert spark.createDataFrame.call_args.args[0][0][2] == "failed"


@pytest.mark.usefixtures("no_landing")
def test_refuses_catalog_names_that_are_not_plain() -> None:
    spark = _spark([REQUEST])
    with pytest.raises(ValueError, match="not a plain catalog name"):
        flow.erase(spark, "gridprice_dev; DROP TABLE x", Path("/Volumes/x"))
    spark.sql.assert_not_called()


def test_main_runs_the_step_on_the_catalog_volume(monkeypatch: pytest.MonkeyPatch) -> None:
    step = MagicMock()
    monkeypatch.setattr(erasure, "verify", step)
    builder = MagicMock()
    monkeypatch.setattr(erasure.DatabricksSession, "builder", builder)
    erasure.main(["--catalog", "gridprice_prod", "--step", "verify"])
    step.assert_called_once_with(
        builder.getOrCreate.return_value,
        "gridprice_prod",
        Path("/Volumes/gridprice_prod/landing/raw"),
    )


@pytest.mark.usefixtures("no_landing")
def test_erase_without_purge_deletes_but_never_reorgs_and_returns_the_customers() -> None:
    spark = _spark([REQUEST])
    assert flow.erase(spark, "gridprice_dev", Path("/Volumes/x"), purge=False) == ["C000002"]
    run = _statements(spark)
    assert any(s.startswith("DELETE") for s in run)
    assert not any(s.startswith("REORG") for s in run)


def test_erase_can_keep_the_landing_files_mtimes(no_landing: MagicMock) -> None:
    flow.erase(_spark([REQUEST]), "gridprice_dev", Path("/Volumes/x"), keep_mtime=True)
    assert no_landing.erase.call_args.kwargs == {"keep_mtime": True}


@pytest.mark.usefixtures("no_landing")
def test_verify_counts_extra_places_and_fails_when_they_hold_the_person() -> None:
    extra = MagicMock(return_value={"warehouse/data_files": 1})
    spark = _spark([REQUEST], found=0)
    with pytest.raises(RuntimeError, match="warehouse/data_files"):
        flow.verify(spark, "gridprice_dev", Path("/Volumes/x"), extra=extra)
    extra.assert_called_once_with(["C000002"], ["ES-000002-0"])
    rows = spark.createDataFrame.call_args.args[0]
    assert rows[0][2] == "failed"
    assert rows[0][4]["warehouse/data_files"] == 1


def test_main_erases_with_a_purge(monkeypatch: pytest.MonkeyPatch) -> None:
    step = MagicMock()
    monkeypatch.setattr(erasure, "erase", step)
    builder = MagicMock()
    monkeypatch.setattr(erasure.DatabricksSession, "builder", builder)
    erasure.main(["--catalog", "gridprice_dev", "--step", "erase"])
    step.assert_called_once_with(
        builder.getOrCreate.return_value,
        "gridprice_dev",
        Path("/Volumes/gridprice_dev/landing/raw"),
        purge=True,
    )


def _vacuum_spark(vacuumable: list[Row], *, left: int = 0) -> MagicMock:
    """A session whose VACUUM history and DRY RUN answer like Databricks would."""
    spark = MagicMock()
    spark.catalog.tableExists.return_value = True

    def sql(statement: str) -> MagicMock:
        result = MagicMock()
        if "FROM gridprice_dev.pii.erasure_requests AS r" in statement:
            result.collect.return_value = vacuumable
        elif statement.startswith("DESCRIBE HISTORY"):
            result.collect.return_value = [Row(version=9)]
        elif "'VACUUM END'" in statement:
            result.collect.return_value = [Row(files="12")]
        elif statement.endswith("DRY RUN"):
            result.collect.return_value = [Row(path=f"part-{i}") for i in range(left)]
        return result

    spark.sql.side_effect = sql
    return spark


def test_vacuum_waits_for_the_retention_window_after_the_last_erase() -> None:
    spark = _vacuum_spark([])
    assert flow.vacuum(spark, "gridprice_dev") == []
    (query,) = _statements(spark)
    assert f"<= current_timestamp() - INTERVAL {flow.RETENTION_HOURS} HOURS" in query
    assert "a.step = 'verified'" in query
    assert "a.step = 'vacuumed'" in query
    spark.createDataFrame.assert_not_called()


def test_vacuum_cleans_every_erased_table_checks_and_audits() -> None:
    spark = _vacuum_spark([REQUEST])
    assert flow.vacuum(spark, "gridprice_dev") == ["C000002"]
    run = _statements(spark)
    erased = [location.table for location in LOCATIONS if location.erase]
    assert [s for s in run if s.startswith("VACUUM") and not s.endswith("DRY RUN")] == [
        f"VACUUM gridprice_dev.{table}" for table in erased
    ]
    assert sum(s.endswith("DRY RUN") for s in run) == len(erased)
    assert not any("silver." in s or "gold." in s for s in run)
    history = next(s for s in run if "'VACUUM END'" in s)
    assert "version > 9" in history
    rows = spark.createDataFrame.call_args.args[0]
    assert rows[0][:3] == ("r1", "C000002", "vacuumed")
    assert rows[0][4] == dict.fromkeys(erased, 12)
    assert run[-1].startswith("INSERT INTO gridprice_dev.pii.erasure_audit")


def test_vacuum_raises_without_auditing_when_old_files_are_left() -> None:
    spark = _vacuum_spark([REQUEST], left=2)
    with pytest.raises(RuntimeError, match="2 file"):
        flow.vacuum(spark, "gridprice_dev")
    spark.createDataFrame.assert_not_called()


def test_main_vacuums(monkeypatch: pytest.MonkeyPatch) -> None:
    step = MagicMock()
    monkeypatch.setattr(erasure, "vacuum", step)
    builder = MagicMock()
    monkeypatch.setattr(erasure.DatabricksSession, "builder", builder)
    erasure.main(["--catalog", "gridprice_dev", "--step", "vacuum"])
    step.assert_called_once_with(builder.getOrCreate.return_value, "gridprice_dev")
