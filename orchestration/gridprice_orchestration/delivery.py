"""Synthetic deliveries on the twin: one Dagster partition per delivery day.

The twin's counterpart of the Generate synthetic data workflow, which delivers to the prod
Volume at 06:30 UTC. Each partition runs the same generator as ``make generate`` for one
delivery day and writes its files into the twin's landing area, in the Volume layout; the
``landing_sensor`` then runs the pipeline.

**What a backfill means here.** Silver is rebuilt from Bronze on each update, so a backfill
doesn't recompute anything itself: it (re)delivers the files of a range of days.

- **Days never delivered** (for example back to the first delivery day, 2026-09-02) land in
  Bronze on the next pipeline run and extend Silver's history.
- **Days already delivered** are a no-op: the generator is deterministic per seed and day, so
  it rewrites the same paths with the same content, and Bronze reads each path once (Auto
  Loader on Databricks, Spark's file source on the twin). Rerunning is always safe.

Prices aren't delivered here: they need the ENTSO-E token, and ``make twin-deliver`` copies the
locally fetched files.
"""

from datetime import date, timedelta

import dagster as dg

from gridprice.erasure.flow import control_file
from gridprice.ingestion.synthetic.__main__ import DEFAULT_CUSTOMERS, DEFAULT_SEED, read_erased, run
from gridprice.ingestion.synthetic.model import EPOCH
from gridprice_orchestration.pipeline import LANDING

FIRST_DELIVERY = EPOCH + timedelta(days=1)
# end_offset=1: today's delivery is a partition from midnight UTC, not only after the day ends.
DELIVERY_DAYS = dg.DailyPartitionsDefinition(
    start_date=FIRST_DELIVERY.isoformat(), timezone="UTC", end_offset=1
)


@dg.asset(
    partitions_def=DELIVERY_DAYS,
    key=["landing", "synthetic"],
    group_name="landing",
    kinds={"python", "parquet"},
)
def synthetic_delivery(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """Write one delivery day's tariffs, customers, meters and readings into the landing area."""
    day = date.fromisoformat(context.partition_key)
    # Like the prod delivery (infra/databricks/deliver-synthetic.sh): leave out every customer
    # the erasure job has listed (gridprice_orchestration.erasure). No file: no one erased.
    erased_list = control_file(LANDING)
    erased = read_erased(erased_list) if erased_list.exists() else frozenset()
    paths = run([day], DEFAULT_CUSTOMERS, DEFAULT_SEED, LANDING, erased)
    for path in paths:
        context.log.info(f"wrote {path}")
    return dg.MaterializeResult(
        metadata={"delivery_day": str(day), "files": len(paths), "left_out": len(erased)}
    )


delivery_job = dg.define_asset_job(
    "delivery_job",
    selection=dg.AssetSelection.assets(synthetic_delivery),
)

# The daily delivery, at the time the prod workflow delivers. Running by default: the twin lands
# data daily while it is up (PLAN.md Phase 1 exit gate). Missed days aren't caught up on their
# own; backfill them from the asset's Partitions tab.
daily_delivery = dg.build_schedule_from_partitioned_job(
    delivery_job,
    hour_of_day=6,
    minute_of_hour=30,
    default_status=dg.DefaultScheduleStatus.RUNNING,
)
