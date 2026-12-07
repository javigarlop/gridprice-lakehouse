"""GDPR erasure on the twin: the Dagster counterpart of the Databricks erasure job (ADR 0013).

On Databricks, an INSERT into ``pii.erasure_requests`` starts ``gridprice-erasure-<env>``
(``erase`` → pipeline update → ``verify``, ADR 0011). The twin has no table update trigger, so
``make twin-erasure-request`` inserts the request and queues ``erasure_job``. Three runs follow,
chained by sensors, because the rebuild is the whole ``pipeline_job``:

1. ``erasure_job``: ``erase`` (the shared ``gridprice.erasure.flow.erase``: list the customer,
   publish the erased list, ``DELETE``, rewrite the landing files with their old mtimes so
   ``landing_sensor`` stays quiet), then ``drop_for_rebuild``: UC OSS blocks ``REORG`` and
   ``VACUUM`` on catalog-managed tables, so every table that holds or held the person is
   dropped and its files, the pipeline checkpoints and orphan folders are deleted.
2. ``rebuild_after_erasure`` starts ``pipeline_job``: Bronze from every landing file, Silver,
   Gold, the vault, dbt and the grants, all new tables without the person and without history.
3. ``verify_after_rebuild`` starts ``erasure_verify_job``: the shared ``verify`` (every table and
   landing file), plus every data file on disk, read raw.

The instance runs one run at a time (dagster.yaml), so a delivery's run waits for the erasure.
If the rebuild fails, run ``make twin-pipeline`` and then ``make twin-erasure-verify``.
"""

import sys
from collections.abc import Sequence
from pathlib import Path

import dagster as dg
from pyspark.sql import SparkSession
from twin_uc import CATALOG, ensure_schema, table_ids

from gridprice.erasure import flow, twin
from gridprice.erasure.tables import checked_ids
from gridprice_orchestration.pipeline import LANDING, pipeline_job

ERASURE_SQL = Path("/opt/gridprice/governance/databricks/erasure.sql")
# On an erasure_job run: how many customers it erased (0: nothing to rebuild).
ERASED_TAG = "gridprice/erased"
# On the rebuild and verify runs: the erasure_job run they follow.
ERASURE_RUN_TAG = "gridprice/erasure_run"


def ensure_erasure_tables(spark: SparkSession) -> None:
    """The request queue and the audit log, from the Databricks DDL (governance/databricks)."""
    ensure_schema("pii", "PII vault and erasure tables; clear-text PII, never granted to analysts")
    twin.ensure_tables(spark, CATALOG, ERASURE_SQL)


@dg.op
def erase(context: dg.OpExecutionContext) -> list[str]:
    """Erase every pending request's customer, without a purge; the rebuild purges."""
    spark = SparkSession.builder.appName("erasure-erase").getOrCreate()
    try:
        ensure_erasure_tables(spark)
        customers = flow.erase(spark, CATALOG, LANDING, purge=False, keep_mtime=True)
    finally:
        spark.stop()
    context.instance.add_run_tags(context.run_id, {ERASED_TAG: str(len(customers))})
    context.log.info(f"erased: {customers or 'nothing pending'}")
    return customers


@dg.op
def drop_for_rebuild(context: dg.OpExecutionContext, customers: list[str]) -> None:
    """Drop the tables pipeline_job rebuilds, and delete their files and checkpoints."""
    if not customers:
        context.log.info("nothing erased, so nothing to rebuild")
        return
    spark = SparkSession.builder.appName("erasure-drop").getOrCreate()
    try:
        deleted = twin.drop_for_rebuild(spark, CATALOG, table_ids)
    finally:
        spark.stop()
    for table, files in deleted.items():
        context.log.info(f"{table}: {files} deleted")
    context.add_output_metadata({"tables dropped": len(deleted) - 1, **deleted})


@dg.op
def verify(context: dg.OpExecutionContext) -> None:
    """Check every table, landing file and data file on disk; fails if anything is left."""
    spark = SparkSession.builder.appName("erasure-verify").getOrCreate()
    try:
        kept = [
            twin.location(spark, f"{CATALOG}.{table}")
            for table in twin.KEPT_TABLES
            if spark.catalog.tableExists(f"{CATALOG}.{table}")
        ]

        def on_disk(customers: Sequence[str], meters: Sequence[str]) -> dict[str, int]:
            return {"warehouse/data_files": twin.files_holding(customers, meters, kept)}

        customers = flow.verify(spark, CATALOG, LANDING, extra=on_disk)
    finally:
        spark.stop()
    context.log.info(f"verified: {customers or 'nothing to verify'}")


@dg.job(tags={"gridprice/kind": "erasure"})
def erasure_job() -> None:
    drop_for_rebuild(erase())


@dg.job(tags={"gridprice/kind": "erasure"})
def erasure_verify_job() -> None:
    verify()


@dg.run_status_sensor(
    run_status=dg.DagsterRunStatus.SUCCESS,
    monitored_jobs=[erasure_job],
    request_job=pipeline_job,
    default_status=dg.DefaultSensorStatus.RUNNING,
)
def rebuild_after_erasure(context: dg.RunStatusSensorContext) -> dg.RunRequest | dg.SkipReason:
    """After an erasure_job run that erased someone, rebuild everything with pipeline_job."""
    run = context.instance.get_run_by_id(context.dagster_run.run_id) or context.dagster_run
    if run.tags.get(ERASED_TAG, "0") == "0":
        return dg.SkipReason(f"run {run.run_id} erased no one")
    return dg.RunRequest(run_key=f"rebuild-{run.run_id}", tags={ERASURE_RUN_TAG: run.run_id})


@dg.run_status_sensor(
    run_status=dg.DagsterRunStatus.SUCCESS,
    monitored_jobs=[pipeline_job],
    request_job=erasure_verify_job,
    default_status=dg.DefaultSensorStatus.RUNNING,
)
def verify_after_rebuild(context: dg.RunStatusSensorContext) -> dg.RunRequest | dg.SkipReason:
    """After the rebuild an erasure started, verify the erasure."""
    erasure_run = context.dagster_run.tags.get(ERASURE_RUN_TAG)
    if not erasure_run:
        return dg.SkipReason("not a rebuild after an erasure")
    return dg.RunRequest(
        run_key=f"verify-{context.dagster_run.run_id}", tags={ERASURE_RUN_TAG: erasure_run}
    )


def request(customer: str) -> None:
    """Record an erasure request, as ``make erasure-request`` does on Databricks."""
    (customer,) = checked_ids([customer])
    spark = SparkSession.builder.appName("erasure-request").getOrCreate()
    try:
        ensure_erasure_tables(spark)
        spark.sql(f"""
            INSERT INTO {CATALOG}.pii.erasure_requests
            SELECT uuid(), '{customer}', current_timestamp(), current_user()
        """)  # noqa: S608 - the ID is checked
    finally:
        spark.stop()
    print(f"requested the erasure of {customer}")


if __name__ == "__main__":
    request(sys.argv[1])
