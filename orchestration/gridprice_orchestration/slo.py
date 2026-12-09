"""The contracts' freshness and completeness SLOs as Dagster asset checks (ADR 0017).

One asset check per service level in ``contracts/*.odcs.yaml`` (``gridprice.slo``), on the asset
of the table it names: ``gold/consumption_cost`` and ``silver/prices``. They run in two ways:

- **after the pipeline**, as a run of their own that ``slo_after_pipeline``
  (``gridprice_orchestration.pipeline``) starts when ``pipeline_job`` succeeds. Not inside
  ``pipeline_job``: there they ran next to the vault, dbt and grants steps, and the extra Spark
  driver went past the container's memory limit;
- **every hour**, in ``slo_job`` (checks only, nothing is materialized). A pipeline that stops
  running never checks itself, so the schedule is what notices stale data.

A failed check is an ERROR, except the prices check: on the twin, prices arrive only when someone
runs ``make twin-deliver`` (the ENTSO-E token stays out of the twin), so it is a WARN here. On
Databricks prod they are fetched daily.
"""

from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path

import dagster as dg
from pyspark.sql import SparkSession
from twin_uc import CATALOG

from gridprice.slo import evaluate as evaluate_slo
from gridprice.slo import load_slos

CONTRACTS = Path("/opt/gridprice/contracts")
SLOS = {slo.id: slo for slo in load_slos(CONTRACTS)}
# Twin-only leniency: its prices are delivered by hand.
WARN_ON_TWIN = frozenset({"prices_availability"})


def _severity(slo_id: str) -> dg.AssetCheckSeverity:
    if slo_id in WARN_ON_TWIN:
        return dg.AssetCheckSeverity.WARN
    return dg.AssetCheckSeverity.ERROR


@dg.multi_asset_check(
    specs=[
        dg.AssetCheckSpec(
            name=slo.id,
            asset=dg.AssetKey(slo.table.split(".")),
            description=slo.description,
        )
        for slo in SLOS.values()
    ],
    can_subset=True,
)
def slo_checks(context: dg.AssetCheckExecutionContext) -> Iterator[dg.AssetCheckResult]:
    """Check the selected service levels with one Spark session."""
    now = datetime.now(UTC)
    spark = SparkSession.builder.appName("slo-checks").getOrCreate()
    try:
        for key in context.selected_asset_check_keys:
            slo = SLOS[key.name]
            outcome = evaluate_slo(spark, CATALOG, slo, now)
            context.log.info(f"{slo.id}: {'pass' if outcome.passed else 'FAIL'}, {outcome.summary}")
            yield dg.AssetCheckResult(
                asset_key=key.asset_key,
                check_name=key.name,
                passed=outcome.passed,
                severity=_severity(slo.id),
                description=outcome.summary,
                metadata=outcome.metadata,
            )
    finally:
        spark.stop()


slo_job = dg.define_asset_job("slo_job", selection=dg.AssetSelection.checks(slo_checks))

# Hourly, so a stale table is noticed within the hour even when nothing else runs.
hourly_slo_checks = dg.ScheduleDefinition(
    job=slo_job, cron_schedule="15 * * * *", default_status=dg.DefaultScheduleStatus.RUNNING
)
