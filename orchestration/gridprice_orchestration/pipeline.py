"""The gridprice pipeline on the twin: the Dagster counterpart of the Databricks ingest job.

On Databricks, a file arrival trigger starts the Lakeflow pipeline when files land in the
Volume (ADR 0001). Here, a sensor watches the twin's landing folder and runs the same pipeline
code (Bronze, Silver, Gold) with open-source ``spark-pipelines``, in three runs, one per layer:
``twin.bronze.spark-pipeline.yml``, ``twin.silver.spark-pipeline.yml``, then
``twin.gold.spark-pipeline.yml``. In one run, a layer read the previous layer as it was before
the run (Silver the old Bronze, Gold an empty Silver; ADR 0008).
"""

import os
import signal
import subprocess
import time
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path

import dagster as dg
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from twin_uc import CATALOG, ensure_schema

from gridprice.lineage import LANDING_PREFIX, declared_events, send
from gridprice_orchestration.slo import slo_checks, slo_job

SCHEMAS = {
    "bronze": "Raw landed data, one row per landed file row",
    "silver": "Deduplicated, rule-checked data; rejected rows in <dataset>_quarantine",
    "gold": "Business facts built from Silver; cost per meter and 15-minute MTU",
}
BRONZE = ("prices", "tariffs", "customers", "meters", "readings")
# Silver table -> the Bronze tables it reads, for the asset graph.
SILVER = {
    "readings": ("readings", "meters"),
    "readings_quarantine": ("readings", "meters"),
    "prices": ("prices",),
    "prices_quarantine": ("prices",),
    "tariffs": ("tariffs",),
    "tariffs_quarantine": ("tariffs",),
    "customers": ("customers", "tariffs"),
    "customers_quarantine": ("customers", "tariffs"),
    "meters": ("meters", "customers"),
    "meters_quarantine": ("meters", "customers"),
}
# Gold table -> the Silver tables it reads.
GOLD = {"consumption_cost": ("readings", "meters", "customers", "tariffs", "prices")}
LANDING = Path("/twin/landing/raw")
PIPELINES = Path("/opt/gridprice/src/gridprice/pipelines")
# Run in this order, each after the one before has finished.
PIPELINE_SPECS = (
    str(PIPELINES / "twin.bronze.spark-pipeline.yml"),
    str(PIPELINES / "twin.silver.spark-pipeline.yml"),
    str(PIPELINES / "twin.gold.spark-pipeline.yml"),
)
# Like the Databricks trigger's wait_after_last_change_seconds: one delivery writes many files,
# so wait until the folder has been quiet for this long, then start one run.
QUIET_SECONDS = 30
# A full Bronze + Silver update takes about 4 minutes (2026-12-01); a run (Bronze or Silver)
# still going after this is taken as hung. GRIDPRICE_PIPELINE_TIMEOUT_SECONDS overrides it.
DEFAULT_TIMEOUT_SECONDS = 30 * 60


# The landing asset of the synthetic datasets (gridprice_orchestration.delivery), by key: the
# delivery module imports this one.
SYNTHETIC_LANDING = dg.AssetKey(["landing", "synthetic"])

SPECS = (
    [
        dg.AssetSpec(
            ["bronze", table],
            deps=[] if table == "prices" else [SYNTHETIC_LANDING],
            kinds={"spark", "delta"},
            group_name="bronze",
        )
        for table in BRONZE
    ]
    + [
        dg.AssetSpec(
            ["silver", table],
            deps=[["bronze", source] for source in sources],
            kinds={"spark", "delta"},
            group_name="silver",
        )
        for table, sources in SILVER.items()
    ]
    + [
        dg.AssetSpec(
            ["gold", table],
            deps=[["silver", source] for source in sources],
            kinds={"spark", "delta"},
            group_name="gold",
        )
        for table, sources in GOLD.items()
    ]
)


def declared_inputs() -> dict[str, list[str]]:
    """Each pipeline table (schema.table) and what it reads, for the declared lineage."""
    inputs = {f"bronze.{table}": [f"{LANDING_PREFIX}{table}"] for table in BRONZE}
    inputs |= {f"silver.{t}": [f"bronze.{s}" for s in sources] for t, sources in SILVER.items()}
    inputs |= {f"gold.{t}": [f"silver.{s}" for s in sources] for t, sources in GOLD.items()}
    return inputs


def send_declared_lineage(context: dg.AssetExecutionContext) -> None:
    """Send Marquez the pipeline's declared lineage (ADR 0018); never fails the run."""
    url = os.environ.get("OPENLINEAGE_URL")
    if not url:
        return
    events = declared_events(CATALOG, declared_inputs(), datetime.now(UTC), str(LANDING))
    try:
        sent = send(url, events)
    except OSError as error:  # Marquez is opt-in (make twin-lineage-up), so often down
        context.log.info(f"declared lineage not sent to {url}: {error}")
        return
    context.log.info(f"declared lineage: {sent} events sent to {url}")


def timeout_seconds() -> int:
    return int(os.environ.get("GRIDPRICE_PIPELINE_TIMEOUT_SECONDS", DEFAULT_TIMEOUT_SECONDS))


def run_spark_pipelines(spec: str) -> tuple[int | None, str]:
    """Run one twin pipeline; return its exit code (None if it timed out) and its log's end.

    ``spark-pipelines`` starts a Spark Connect server JVM and a Python client. If the JVM dies
    (killed at the container's memory limit, 2026-12-01), the client waits for it forever. So
    the run gets its own process group and a timeout, and on timeout the whole group is killed,
    the JVM included.
    """
    process = subprocess.Popen(  # noqa: S603 - fixed command, no user input
        ["/opt/spark/bin/spark-pipelines", "run", "--spec", spec],
        # Working directory /tmp: Spark writes scratch files to it; the code mount is read-only.
        cwd="/tmp",  # noqa: S108 - container scratch directory
        # One stream: the Python traceback of a failed import goes to stdout, Spark's logs to
        # stderr, and the end of the combined output shows what went wrong.
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        env=os.environ,
        start_new_session=True,
    )
    try:
        output, _ = process.communicate(timeout=timeout_seconds())
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
        output, _ = process.communicate()
        return None, output[-5000:]
    return process.returncode, output[-5000:]


@dg.multi_asset(specs=SPECS, name="gridprice_pipeline")
def gridprice_pipeline(context: dg.AssetExecutionContext) -> Iterator[dg.MaterializeResult]:
    """Update Bronze, then Silver, then Gold, with three ``spark-pipelines`` runs."""
    for schema, comment in SCHEMAS.items():
        ensure_schema(schema, comment)
    for spec in PIPELINE_SPECS:
        name = Path(spec).name
        started = time.monotonic()
        returncode, output = run_spark_pipelines(spec)
        context.log.info(f"{name}:\n{output}")
        # Read by gridprice.twin_runs, which prints the lines that start with "timing:".
        context.log.info(f"timing: {name} {time.monotonic() - started:.0f} s")
        if returncode is None:
            raise dg.Failure(
                f"spark-pipelines run of {name} timed out after {timeout_seconds()} s and was "
                "killed",
                metadata={"output": output},
            )
        if returncode != 0:
            raise dg.Failure(f"spark-pipelines run of {name} failed", metadata={"output": output})
    started = time.monotonic()
    send_declared_lineage(context)
    context.log.info(f"timing: declared lineage {time.monotonic() - started:.0f} s")

    started = time.monotonic()
    spark = SparkSession.builder.appName("pipeline-counts").getOrCreate()
    context.log.info(f"timing: counts session {time.monotonic() - started:.0f} s")
    started = time.monotonic()
    try:
        for spec in SPECS:
            name = ".".join([CATALOG, *spec.key.path])
            df = spark.table(name)
            # One pass per table: the row count and, where there is one, the distinct source
            # files (Gold has no _source_file: its rows come from several Silver tables).
            counts = [F.count(F.lit(1)).alias("rows")]
            if "_source_file" in df.columns:
                counts.append(F.countDistinct("_source_file").alias("files"))
            row = df.agg(*counts).first()
            metadata: dict[str, str | int] = (
                {"table": name, **row.asDict()} if row else {"table": name}
            )
            yield dg.MaterializeResult(asset_key=spec.key, metadata=metadata)
    finally:
        spark.stop()
    context.log.info(f"timing: row counts {time.monotonic() - started:.0f} s")


# One job, like the Databricks ingest job: the pipeline, then the vault after Bronze customers
# (gridprice_orchestration.pii), dbt after Gold and the vault (gridprice_orchestration.dbt_models,
# group marts), and the grants after dbt (gridprice_orchestration.governance). Dagster orders them
# by their dependencies. Selected by key and group, so this module imports none of them.
# Without the SLO checks: in the job they ran next to the vault, dbt and grants steps, and the
# extra Spark driver went past dagster-code's memory limit (2026-12-09). slo_after_pipeline runs
# them as a run of their own instead, which max_concurrent_runs keeps from overlapping anything.
pipeline_job = dg.define_asset_job(
    "pipeline_job",
    selection=(
        dg.AssetSelection.assets(gridprice_pipeline)
        | dg.AssetSelection.assets(dg.AssetKey(["pii", "customer_vault"]))
        | dg.AssetSelection.groups("marts")
        | dg.AssetSelection.assets(dg.AssetKey(["governance", "twin_grants"]))
    )
    - dg.AssetSelection.checks(slo_checks),
)


@dg.run_status_sensor(
    run_status=dg.DagsterRunStatus.SUCCESS,
    monitored_jobs=[pipeline_job],
    request_job=slo_job,
    default_status=dg.DefaultSensorStatus.RUNNING,
)
def slo_after_pipeline(context: dg.RunStatusSensorContext) -> dg.RunRequest:
    """After every successful pipeline run, check the SLOs on what it wrote (ADR 0017)."""
    return dg.RunRequest(run_key=f"slo-{context.dagster_run.run_id}")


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
