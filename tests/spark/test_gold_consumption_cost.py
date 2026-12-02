"""Gold consumption cost: joins on SCD2 versions by local date, unit prices, cost_status."""

from collections.abc import Sequence
from datetime import UTC, date, datetime
from decimal import Decimal

import pytest

pytest.importorskip("chispa")

from pyspark.sql import Row, SparkSession  # noqa: E402

from gridprice.gold.consumption_cost import GOLD_COLUMNS, consumption_cost  # noqa: E402

pytestmark = pytest.mark.spark

READINGS = "meter_id string, bidding_zone string, mtu_start_utc timestamp, mtu_minutes long, consumption_kwh double"  # noqa: E501
METERS = "meter_id string, customer_id string"
CUSTOMERS = "customer_id string, tariff_id string, valid_from date, valid_to date"
TARIFFS = "tariff_id string, tariff_type string, energy_price_eur_kwh double, markup_eur_kwh double, valid_from date, valid_to date"  # noqa: E501
PRICES = "bidding_zone string, mtu_start_utc timestamp, price_eur_mwh double"

# Madrid is UTC+1 in winter: 22:45 UTC is 23:45 on Nov 30 locally, 23:00 UTC is midnight Dec 1.
LAST_LOCAL_MTU_NOV = datetime(2026, 11, 30, 22, 45, tzinfo=UTC)
FIRST_LOCAL_MTU_DEC = datetime(2026, 11, 30, 23, 0, tzinfo=UTC)
NOON = datetime(2026, 11, 21, 11, 0, tzinfo=UTC)
LONG_AGO = date(2020, 1, 1)
DEC_1 = date(2026, 12, 1)

TARIFF_ROWS = [
    ("ES-FIXED", "FIXED", 0.15, None, LONG_AGO, None),
    ("NL-DYN", "DYNAMIC", None, 0.02, LONG_AGO, None),
    # Revised on Dec 1: 0.20 to 0.22 EUR/kWh.
    ("ES-GREEN", "FIXED", 0.20, None, LONG_AGO, DEC_1),
    ("ES-GREEN", "FIXED", 0.22, None, DEC_1, None),
    ("ES-DYN", "DYNAMIC", None, 0.03, LONG_AGO, None),
]


def gold(
    spark: SparkSession,
    readings: list[tuple],
    meters: list[tuple],
    customers: list[tuple],
    prices: Sequence[tuple] = (),
) -> dict[tuple[str, datetime], Row]:
    result = consumption_cost(
        spark.createDataFrame(readings, READINGS),
        spark.createDataFrame(meters, METERS),
        spark.createDataFrame(customers, CUSTOMERS),
        spark.createDataFrame(TARIFF_ROWS, TARIFFS),
        spark.createDataFrame(list(prices), PRICES),
    )
    assert tuple(result.columns) == GOLD_COLUMNS
    rows = result.collect()
    assert len(rows) == len(readings), "Gold keeps every reading"
    return {(row.meter_id, row.mtu_start_utc.replace(tzinfo=UTC)): row for row in rows}


def reading(meter: str, start: datetime, kwh: float = 2.0, zone: str = "ES") -> tuple:
    return (meter, zone, start, 15, kwh)


def by_meter(rows: dict[tuple[str, datetime], Row], meter: str) -> Row:
    (row,) = [row for (m, _), row in rows.items() if m == meter]
    return row


def test_fixed_tariff_costs_kwh_times_energy_price(spark: SparkSession) -> None:
    rows = gold(
        spark,
        [reading("M1", NOON)],
        [("M1", "C1")],
        [("C1", "ES-FIXED", LONG_AGO, None)],
        [("ES", NOON, 80.0)],
    )
    row = by_meter(rows, "M1")
    assert row.cost_status == "ok"
    assert row.unit_price_eur_kwh == Decimal("0.150000")
    assert row.energy_cost_eur == Decimal("0.300000")
    # A fixed tariff doesn't use the day-ahead price, so Gold doesn't show one.
    assert row.price_eur_mwh is None


def test_dynamic_tariff_pays_day_ahead_price_plus_markup(spark: SparkSession) -> None:
    rows = gold(
        spark,
        [reading("M1", NOON, 2.0, "NL"), reading("M2", NOON, 1.0, "ES")],
        [("M1", "C1"), ("M2", "C2")],
        [("C1", "NL-DYN", LONG_AGO, None), ("C2", "ES-DYN", LONG_AGO, None)],
        # A negative price: the customer is paid for part of the energy.
        [("NL", NOON, 120.0), ("ES", NOON, -50.0)],
    )
    nl, es = by_meter(rows, "M1"), by_meter(rows, "M2")
    assert (nl.cost_status, nl.price_eur_mwh) == ("ok", 120.0)
    assert nl.unit_price_eur_kwh == Decimal("0.140000")  # 120 / 1000 + 0.02
    assert nl.energy_cost_eur == Decimal("0.280000")
    assert es.unit_price_eur_kwh == Decimal("-0.020000")  # -50 / 1000 + 0.03
    assert es.energy_cost_eur == Decimal("-0.020000")


def test_missing_price_keeps_the_row_with_a_null_cost(spark: SparkSession) -> None:
    """NL has no prices for 2026-11-21: dynamic readings stay, flagged; fixed ones are priced."""
    rows = gold(
        spark,
        [reading("M1", NOON, 2.0, "NL"), reading("M2", NOON)],
        [("M1", "C1"), ("M2", "C2")],
        [("C1", "NL-DYN", LONG_AGO, None), ("C2", "ES-FIXED", LONG_AGO, None)],
        [("ES", NOON, 80.0)],
    )
    dynamic, fixed = by_meter(rows, "M1"), by_meter(rows, "M2")
    assert dynamic.cost_status == "price_missing"
    assert (dynamic.unit_price_eur_kwh, dynamic.energy_cost_eur) == (None, None)
    assert dynamic.consumption_kwh == 2.0
    assert dynamic.tariff_id == "NL-DYN"
    assert fixed.cost_status == "ok"


def test_versions_are_picked_by_local_date_not_utc_date(spark: SparkSession) -> None:
    """Both readings are on Nov 30 in UTC; the second is Dec 1 in Madrid, after both changes."""
    rows = gold(
        spark,
        [reading("M1", LAST_LOCAL_MTU_NOV), reading("M1", FIRST_LOCAL_MTU_DEC)],
        [("M1", "C1")],
        # The customer switches from the fixed tariff to Green on Dec 1.
        [("C1", "ES-FIXED", LONG_AGO, DEC_1), ("C1", "ES-GREEN", DEC_1, None)],
    )
    before, after = rows[("M1", LAST_LOCAL_MTU_NOV)], rows[("M1", FIRST_LOCAL_MTU_DEC)]
    assert (before.local_date, before.tariff_id, before.unit_price_eur_kwh) == (
        date(2026, 11, 30),
        "ES-FIXED",
        Decimal("0.150000"),
    )
    assert str(before.mtu_start_local) == "2026-11-30 23:45:00"
    # Green, at its Dec 1 price revision (0.22, not the 0.20 valid until Nov 30).
    assert (after.local_date, after.tariff_id, after.unit_price_eur_kwh) == (
        DEC_1,
        "ES-GREEN",
        Decimal("0.220000"),
    )


def test_cost_status_says_what_is_missing(spark: SparkSession) -> None:
    rows = gold(
        spark,
        [
            reading("M-ORPHAN", NOON),
            reading("M-EARLY", NOON),
            reading("M-NOTARIFF", NOON),
        ],
        [("M-EARLY", "C-EARLY"), ("M-NOTARIFF", "C-NOTARIFF")],
        [
            # The contract starts after the reading.
            ("C-EARLY", "ES-FIXED", DEC_1, None),
            ("C-NOTARIFF", "XX-GONE", LONG_AGO, None),
        ],
    )
    statuses = {meter: row.cost_status for (meter, _), row in rows.items()}
    assert statuses == {
        "M-ORPHAN": "meter_unknown",
        "M-EARLY": "no_contract",
        "M-NOTARIFF": "tariff_unknown",
    }
    assert all(row.energy_cost_eur is None for row in rows.values())
