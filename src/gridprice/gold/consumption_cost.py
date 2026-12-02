"""Gold consumption cost: the energy cost of every 15-minute reading, per meter and MTU.

One row per row of ``silver.readings``, never fewer: a reading whose cost can't be computed
keeps a NULL cost and says why in ``cost_status``, so Gold's kWh always add up to Silver's and a
completeness check can count the gaps. The joins, all left joins, in order:

1. **Meter → customer** (``silver.meters``). A meter belongs to one customer for life.
2. **Customer → tariff** (``silver.customers``, SCD2): the contract version valid on the
   reading's **local date**, in the bidding zone's time zone. The generator applies changes at
   local midnight, and ``valid_from``/``valid_to`` are dates, ``valid_to`` exclusive.
3. **Tariff → price terms** (``silver.tariffs``, SCD2), the same way on the same date.
4. **Day-ahead price** (``silver.prices``) on zone and MTU start, one to one: Silver prices are
   in 15-minute MTUs like the readings.

Unit price, EUR/kWh:

- ``FIXED``: the tariff's ``energy_price_eur_kwh``. No day-ahead price needed.
- ``DYNAMIC``: ``price_eur_mwh / 1000 + markup_eur_kwh``. It can be negative, like the price.

``cost_status`` is the first thing missing, or ``ok``: ``meter_unknown``, ``no_contract``,
``tariff_unknown``, ``price_missing`` (dynamic tariffs only; NL and DE_LU have no prices for
2026-11-21). The monthly standing charge isn't here: it's per month, not per MTU, so the billing
mart adds it (PLAN.md Phase 3).

Money columns are ``DECIMAL``, so sums over millions of rows don't drift as doubles do.
"""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from gridprice.silver.prices import wall_clock, zone_timezone

UNIT_PRICE = "decimal(12,6)"
COST = "decimal(18,6)"
STATUSES = ("ok", "meter_unknown", "no_contract", "tariff_unknown", "price_missing")
GOLD_COLUMNS = (
    "meter_id",
    "customer_id",
    "bidding_zone",
    "tariff_id",
    "tariff_type",
    "mtu_start_utc",
    "mtu_start_local",
    "local_date",
    "mtu_minutes",
    "consumption_kwh",
    "price_eur_mwh",
    "unit_price_eur_kwh",
    "energy_cost_eur",
    "cost_status",
)


def _valid_on(day: Column, valid_from: Column, valid_to: Column) -> Column:
    """``day`` is in the SCD2 interval [valid_from, valid_to); ``valid_to`` NULL is open."""
    return (day >= valid_from) & (valid_to.isNull() | (day < valid_to))


def consumption_cost(
    readings: DataFrame,
    meters: DataFrame,
    customers: DataFrame,
    tariffs: DataFrame,
    prices: DataFrame,
) -> DataFrame:
    """Every Silver reading with its customer, tariff, unit price, cost and ``cost_status``.

    The four inputs besides ``readings`` are small (thousands of rows), so they are broadcast:
    each reading is matched against them without a shuffle of the readings.
    """
    local = readings.withColumn(
        "mtu_start_local",
        wall_clock(F.col("mtu_start_utc"), zone_timezone(F.col("bidding_zone"))),
    ).withColumn("local_date", F.to_date("mtu_start_local"))

    meter = F.broadcast(meters.select("meter_id", "customer_id"))
    contract = F.broadcast(
        customers.select(
            F.col("customer_id").alias("_c_customer_id"),
            "tariff_id",
            F.col("valid_from").alias("_c_from"),
            F.col("valid_to").alias("_c_to"),
        )
    )
    terms = F.broadcast(
        tariffs.select(
            F.col("tariff_id").alias("_t_tariff_id"),
            "tariff_type",
            "energy_price_eur_kwh",
            "markup_eur_kwh",
            F.col("valid_from").alias("_t_from"),
            F.col("valid_to").alias("_t_to"),
        )
    )
    price = F.broadcast(
        prices.select(
            F.col("bidding_zone").alias("_p_zone"),
            F.col("mtu_start_utc").alias("_p_start"),
            "price_eur_mwh",
        )
    )

    joined = (
        local.join(meter, "meter_id", "left")
        .join(
            contract,
            (F.col("customer_id") == F.col("_c_customer_id"))
            & _valid_on(F.col("local_date"), F.col("_c_from"), F.col("_c_to")),
            "left",
        )
        .join(
            terms,
            (F.col("tariff_id") == F.col("_t_tariff_id"))
            & _valid_on(F.col("local_date"), F.col("_t_from"), F.col("_t_to")),
            "left",
        )
        .join(
            price,
            (F.col("bidding_zone") == F.col("_p_zone"))
            & (F.col("mtu_start_utc") == F.col("_p_start")),
            "left",
        )
    )

    status = (
        F.when(F.col("customer_id").isNull(), "meter_unknown")
        .when(F.col("tariff_id").isNull(), "no_contract")
        .when(F.col("tariff_type").isNull(), "tariff_unknown")
        .when(
            (F.col("tariff_type") == "DYNAMIC") & F.col("price_eur_mwh").isNull(), "price_missing"
        )
        .otherwise("ok")
    )
    unit_price = F.when(F.col("cost_status") != "ok", F.lit(None)).otherwise(
        F.when(F.col("tariff_type") == "FIXED", F.col("energy_price_eur_kwh")).otherwise(
            F.col("price_eur_mwh") / 1000 + F.col("markup_eur_kwh")
        )
    )
    return (
        joined.withColumn("cost_status", status)
        # The day-ahead price is shown only where the tariff uses it.
        .withColumn(
            "price_eur_mwh",
            F.when(F.col("tariff_type") == "DYNAMIC", F.col("price_eur_mwh")),
        )
        .withColumn("unit_price_eur_kwh", unit_price.cast(UNIT_PRICE))
        .withColumn(
            "energy_cost_eur",
            (F.col("consumption_kwh").cast(COST) * F.col("unit_price_eur_kwh")).cast(COST),
        )
        .select(*GOLD_COLUMNS)
    )
