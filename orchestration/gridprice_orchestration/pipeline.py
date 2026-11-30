"""The gridprice pipeline on the twin: the Dagster counterpart of the Databricks ingest job.

On Databricks, a file arrival trigger starts the Lakeflow pipeline when files land in the
Volume (ADR 0001). Here, a sensor watches the twin's landing folder and runs the same pipeline
code (Bronze, Silver) with open-source ``spark-pipelines`` (``twin.spark-pipeline.yml``).
"""

import os
import subprocess
import time
from collections.abc import Iterator
from pathlib import Path

import dagster as dg
from pyspark.sql import SparkSession
from twin_uc import CATALOG, ensure_schema

SCHEMAS = {
    "bronze": "Raw landed data, one row per landed file row",
    "silver": "Deduplicated, rule-checked data; rejected rows in <dataset>_quarantine",
}
BRONZE = ("prices", "tariffs", "customers", "meters", "readings")
# Silver table -> the Bronze tables it reads, for the asset graph.
SILVER = {
    "readings": ("readings", "meters"),
    "readings_quarantine": ("readings", "meters"),
    "prices": ("prices",),
    "prices_quarantine": ("prices",),
}
LANDING = Path("/twin/landing/raw")
SPEC = "/opt/gridprice/src/gridprice/pipelines/twin.spark-pipeline.yml"
# Like the Databricks trigger's wait_after_last_change_seconds: one delivery writes many files,
# so wait until the folder has been quiet for this long, then start one run.
QUIET_SECONDS = 30


SPECS = [
    dg.AssetSpec(["bronze", table], kinds={"spark", "delta"}, group_name="bronze")
    for table in BRONZE
] + [
    dg.AssetSpec(
        ["silver", table],
        deps=[["bronze", source] for source in sources],
        kinds={"spark", "delta"},
        group_name="silver",
    )
    for table, sources in SILVER.items()
]


@dg.multi_asset(specs=SPECS, name="gridprice_pipeline")
def gridprice_pipeline(context: dg.AssetExecutionContext) -> Iterator[dg.MaterializeResult]:
    """Update every Bronze and Silver table with one ``spark-pipelines`` run."""
    for schema, comment in SCHEMAS.items():
        ensure_schema(schema, comment)
    # Working directory /tmp: Spark writes scratch files to it, and the code mount is read-only.
    process = subprocess.run(  # noqa: S603 - fixed command, no user input
        ["/opt/spark/bin/spark-pipelines", "run", "--spec", SPEC],
        cwd="/tmp",  # noqa: S108 - container scratch directory
        # One stream: the Python traceback of a failed import goes to stdout, Spark's logs to
        # stderr, and the end of the combined output shows what went wrong.
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        check=False,
        env=os.environ,
    )
    output = process.stdout[-5000:]
    context.log.info(output)
    if process.returncode != 0:
        raise dg.Failure("spark-pipelines run failed", metadata={"output": output})

    spark = SparkSession.builder.appName("pipeline-counts").getOrCreate()
    try:
        for spec in SPECS:
            name = ".".join([CATALOG, *spec.key.path])
            df = spark.table(name)
            yield dg.MaterializeResult(
                asset_key=spec.key,
                metadata={
                    "table": name,
                    "rows": df.count(),
                    "files": df.select("_source_file").distinct().count(),
                },
            )
    finally:
        spark.stop()


pipeline_job = dg.define_asset_job(
    "pipeline_job", selection=dg.AssetSelection.assets(gridprice_pipeline)
)


@dg.sensor(
    job=pipeline_job, minimum_interval_seconds=30, default_status=dg.DefaultSensorStatus.RUNNING
)
def landing_sensor(context: dg.SensorEvaluationContext) -> dg.SensorResult | dg.SkipReason:
    """Start ``pipeline_job`` when new files have landed and the folder has been quiet a while.

    The cursor is the newest file modification time already handed to a run, so files with the
    same path that are overwritten later start a run too. The pipeline still skips them
    (Spark's file source, like Auto Loader, reads each path once).
    """
    if not LANDING.is_dir():
        return dg.SkipReason(f"{LANDING} does not exist yet; run make twin-deliver")
    newest = max((f.stat().st_mtime for f in LANDING.rglob("*.parquet")), default=0.0)
    seen = float(context.cursor or 0)
    if newest <= seen:
        return dg.SkipReason("no new files")
    if time.time() - newest < QUIET_SECONDS:
        return dg.SkipReason(f"files still landing; waiting for {QUIET_SECONDS} s of quiet")
    return dg.SensorResult(
        run_requests=[dg.RunRequest(run_key=f"landing-{newest}")],
        cursor=str(newest),
    )
