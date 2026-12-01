"""Silver tariffs, customers and meters: snapshot dedupe, SCD2 history, rules; with chispa."""

from datetime import UTC, date, datetime

import pytest

pytest.importorskip("chispa")

from chispa import assert_df_equality  # noqa: E402
from pyspark.sql import DataFrame, SparkSession  # noqa: E402

from gridprice.rules import load_rules  # noqa: E402
from gridprice.rules.spark import REJECTIONS, passed  # noqa: E402
from gridprice.silver.customers import (  # noqa: E402
    ATTRIBUTES,
    checked_customers,
    customer_history,
)
from gridprice.silver.meters import checked_meters  # noqa: E402
from gridprice.silver.snapshots import one_row_per_snapshot  # noqa: E402
from gridprice.silver.tariffs import checked_tariffs, tariff_history  # noqa: E402

pytestmark = pytest.mark.spark

D1, D2, D3, D4 = (date(2026, 11, day) for day in (1, 2, 3, 4))
LOADED = datetime(2026, 11, 5, 6, 0, tzinfo=UTC)
RELOADED = datetime(2026, 11, 6, 6, 0, tzinfo=UTC)
TARIFFS = "tariff_id string, country_code string, tariff_type string, tariff_name string, energy_price_eur_kwh double, markup_eur_kwh double, standing_charge_eur_month double, price_valid_from date, snapshot_date date, _source_file string, _ingested_at timestamp"  # noqa: E501
CUSTOMERS = "customer_id string, first_name string, iban string, street_address string, country_code string, bidding_zone string, tariff_id string, contract_start_date date, last_changed_on date, snapshot_date date, _source_file string, _ingested_at timestamp"  # noqa: E501
METERS = "meter_id string, customer_id string, bidding_zone string, expected_annual_kwh double, installed_on date, removed_on date, snapshot_date date, _source_file string, _ingested_at timestamp"  # noqa: E501
CONTRACT_START = date(2020, 3, 1)


def tariffs(spark: SparkSession, *rows: tuple) -> DataFrame:
    """Rows of (snapshot_date, energy price, price_valid_from) for the fixed tariff ES-FIXED."""
    return spark.createDataFrame(
        [
            (
                "ES-FIXED",
                "ES",
                "FIXED",
                "ES Fixed",
                price,
                None,
                4.5,
                valid,
                day,
                f"t/{day}",
                LOADED,
            )
            for day, price, valid in rows
        ],
        TARIFFS,
    )


def customers(spark: SparkSession, *rows: tuple) -> DataFrame:
    """Rows of (snapshot_date, tariff_id, last_changed_on, street) for customer C1 in ES."""
    return spark.createDataFrame(
        [
            (
                "C1",
                "Ana",
                "ES9100",
                street,
                "ES",
                "ES",
                tariff,
                CONTRACT_START,
                changed,
                day,
                f"c/{day}",
                LOADED,
            )  # fmt: skip
            for day, tariff, changed, street in rows
        ],
        CUSTOMERS,
    )


def all_tariffs(spark: SparkSession) -> DataFrame:
    return tariffs(spark, (D1, 0.15, D1)).union(
        spark.createDataFrame(
            [("ES-DYNAMIC", "ES", "DYNAMIC", "ES Dynamic", None, 0.02, 4.5, D1, D1, "t", LOADED)],
            TARIFFS,
        )
    )


def tariff_versions(spark: SparkSession, *rows: tuple) -> list[tuple]:
    passed_rows = checked_tariffs(tariffs(spark, *rows), load_rules("tariffs")).where(passed())
    history = tariff_history(passed_rows).orderBy("valid_from")
    return [
        (r.energy_price_eur_kwh, r.valid_from, r.valid_to, r.is_current, r.last_snapshot)
        for r in history.collect()
    ]


def customer_versions(spark: SparkSession, *rows: tuple) -> list[tuple]:
    checked = checked_customers(
        customers(spark, *rows), all_tariffs(spark), load_rules("customers")
    )
    history = customer_history(checked.where(passed())).orderBy("first_snapshot")
    return [(r.tariff_id, r.valid_from, r.valid_to, r.is_current) for r in history.collect()]


def test_redelivered_snapshot_keeps_the_newest_load(spark: SparkSession) -> None:
    first = tariffs(spark, (D1, 0.15, D1))
    again = spark.createDataFrame(
        [("ES-FIXED", "ES", "FIXED", "ES Fixed", 0.16, None, 4.5, D1, D1, "t/again", RELOADED)],
        TARIFFS,
    )
    result = one_row_per_snapshot(first.union(again), ["tariff_id"])
    assert_df_equality(result, again)


def test_unchanged_snapshots_are_one_version(spark: SparkSession) -> None:
    rows = [(day, 0.15, D1) for day in (D1, D2, D3)]
    assert tariff_versions(spark, *rows) == [(0.15, D1, None, True, D3)]


def test_price_revision_starts_a_version_at_price_valid_from(spark: SparkSession) -> None:
    # The revision took effect on D2 and first shows in the D3 snapshot: valid_from is D2.
    result = tariff_versions(spark, (D1, 0.15, D1), (D3, 0.16, D2))
    assert result == [(0.15, D1, D2, False, D1), (0.16, D2, None, True, D3)]


def test_change_and_reversal_are_three_versions(spark: SparkSession) -> None:
    result = tariff_versions(spark, (D1, 0.15, D1), (D2, 0.16, D2), (D3, 0.15, D3))
    assert [(price, start) for price, start, *_ in result] == [(0.15, D1), (0.16, D2), (0.15, D3)]


def test_quarantined_snapshot_does_not_start_a_version(spark: SparkSession) -> None:
    # D2's price is negative: quarantined, and D1 and D3 stay one version.
    rows = [(D1, 0.15, D1), (D2, -1.0, D1), (D3, 0.15, D1)]
    checked = checked_tariffs(tariffs(spark, *rows), load_rules("tariffs"))
    bad = [r[REJECTIONS] for r in checked.where(~passed()).collect()]
    assert bad == [["price_matches_type"]]
    assert tariff_versions(spark, *rows) == [(0.15, D1, None, True, D3)]


def test_entity_missing_from_the_newest_snapshot_is_not_current(spark: SparkSession) -> None:
    gone = tariffs(spark, (D1, 0.15, D1))
    other = spark.createDataFrame(
        [("ES-DYNAMIC", "ES", "DYNAMIC", "ES Dynamic", None, 0.02, 4.5, D1, D2, "t", LOADED)],
        TARIFFS,
    )
    history = tariff_history(checked_tariffs(gone.union(other), load_rules("tariffs")))
    current = {r.tariff_id: r.is_current for r in history.collect()}
    assert current == {"ES-FIXED": False, "ES-DYNAMIC": True}


def test_customers_carry_no_pii(spark: SparkSession) -> None:
    checked = checked_customers(
        customers(spark, (D1, "ES-FIXED", CONTRACT_START, "Calle 1")),
        all_tariffs(spark),
        load_rules("customers"),
    )
    pii = {"first_name", "iban", "street_address"}
    assert pii.isdisjoint(checked.columns)
    assert pii.isdisjoint(customer_history(checked).columns)
    assert pii.isdisjoint(ATTRIBUTES)


def test_tariff_switch_starts_at_last_changed_on_first_at_contract_start(
    spark: SparkSession,
) -> None:
    result = customer_versions(
        spark,
        (D1, "ES-FIXED", date(2026, 10, 15), "Calle 1"),
        (D3, "ES-DYNAMIC", D2, "Calle 1"),
    )
    assert result == [("ES-FIXED", CONTRACT_START, D2, False), ("ES-DYNAMIC", D2, None, True)]


def test_move_alone_does_not_start_a_version(spark: SparkSession) -> None:
    result = customer_versions(
        spark, (D1, "ES-FIXED", CONTRACT_START, "Calle 1"), (D2, "ES-FIXED", D2, "Calle 2")
    )
    assert result == [("ES-FIXED", CONTRACT_START, None, True)]


def test_customer_rules(spark: SparkSession) -> None:
    rows = spark.createDataFrame(
        [
            ("C1", "A", "ES91", "s", "ES", "ES", "NL-FIXED", CONTRACT_START, D1, D1, "c", LOADED),
            ("C2", "B", "ES91", "s", "ES", "ES", "XX-NONE", CONTRACT_START, D1, D1, "c", LOADED),
            ("C3", "C", "DE91", "s", "DE", "DE", "ES-FIXED", CONTRACT_START, D1, D1, "c", LOADED),
            ("C4", "D", "ES91", "s", "ES", "ES", "ES-FIXED", D2, D1, D1, "c", LOADED),
        ],
        CUSTOMERS,
    )
    nl = spark.createDataFrame(
        [("NL-FIXED", "NL", "FIXED", "NL Fixed", 0.14, None, 6.0, D1, D1, "t", LOADED)], TARIFFS
    )
    checked = checked_customers(rows, all_tariffs(spark).union(nl), load_rules("customers"))
    result = {r.customer_id: r[REJECTIONS] for r in checked.collect()}
    assert result == {
        "C1": ["tariff_in_country"],
        "C2": ["tariff_known"],
        "C3": ["tariff_in_country", "zone_matches_country"],
        "C4": ["change_dates_valid"],
    }


def test_meters_keep_the_latest_snapshot_and_check_the_rules(spark: SparkSession) -> None:
    meters = spark.createDataFrame(
        [
            ("M1", "C1", "ES", 3300.0, D1, None, D1, "m/1", LOADED),
            ("M1", "C1", "ES", 3300.0, D1, D3, D3, "m/3", LOADED),
            ("M2", "C9", "ES", 0.0, D1, None, D3, "m/3", LOADED),
            ("M3", "C1", "FR", 3300.0, D2, D2, D3, "m/3", LOADED),
        ],
        METERS,
    )
    known = customers(spark, (D1, "ES-FIXED", CONTRACT_START, "Calle 1"))
    checked = checked_meters(meters, known, load_rules("meters"))
    result = {r.meter_id: (r.removed_on, r[REJECTIONS]) for r in checked.collect()}
    assert result == {
        "M1": (D3, []),
        "M2": (None, ["customer_known", "annual_kwh_positive"]),
        "M3": (D2, ["zone_known", "lifetime_valid"]),
    }
