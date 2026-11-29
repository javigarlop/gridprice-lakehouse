"""CDC events for tariffs -> an SCD1 table with AUTO CDC (the open-source API is SCD1 only)."""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession

spark = SparkSession.active()

LANDING = "/twin/landing/spike_auto_cdc"
EVENT_SCHEMA = "tariff_id STRING, price_eur_kwh DOUBLE, op STRING, seq BIGINT"


@dp.temporary_view
def tariff_changes() -> DataFrame:
    """Every JSON file dropped into the landing folder, read as a stream."""
    return spark.readStream.format("json").schema(EVENT_SCHEMA).load(LANDING)


dp.create_streaming_table("tariffs_scd1")

dp.create_auto_cdc_flow(
    target="tariffs_scd1",
    source="tariff_changes",
    keys=["tariff_id"],
    sequence_by="seq",
    apply_as_deletes="op = 'DELETE'",
    except_column_list=["op"],
    stored_as_scd_type=1,
)
