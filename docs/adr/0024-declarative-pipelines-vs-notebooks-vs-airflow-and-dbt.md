# 0024: Spark Declarative Pipelines up to Gold, dbt for the marts, a Lakeflow Job around them

- **Status:** Accepted
- **Date:** 2026-12-13 (Phase 6)

## Context

The data goes from landed files to Bronze, Silver, Gold and the marts. PLAN.md §3 chose Spark
Declarative Pipelines (`pyspark.pipelines`), the open-source API behind Lakeflow, and turned down
"plain notebooks + jobs: no declarative story, no Lakeflow transfer". PLAN.md §6 asks for an ADR
that compares three ways to build it:

- **Spark Declarative Pipelines:** each table is a function that returns a DataFrame, and the
  engine works out the order, creates the tables and refreshes them.
- **Notebooks or Python files run as job tasks:** each task writes its tables with
  `saveAsTable`, `MERGE` and the like, and the job orders the tasks.
- **Airflow and dbt:** every layer is a dbt model in SQL, and Airflow schedules `dbt build`.

The result is a mix of all three, so this ADR records which part does what, and why.

## What was built

| Layer | Built with | Why there |
|---|---|---|
| **Bronze** (prices, tariffs, meters, readings) | Streaming tables in the pipeline. Auto Loader on Databricks, Spark's file source on the twin | Loads only new files, and the engine keeps the checkpoint |
| **Bronze customers** | COPY INTO in a job task on Databricks (ADR 0006); a pipeline table on the twin, where COPY INTO doesn't exist | To use both ingestion methods |
| **Silver** | Materialized views over Bronze, with a quarantine view next to each table | Silver keeps the newest delivery per meter and MTU. A late file can change any past day, so each update recomputes from Bronze. That makes reruns and re-deliveries idempotent (PR #23) |
| **Gold** | A materialized view, in a second update of the same pipeline | So the Gold condition can skip it after a bad delivery (PR #64) |
| **The vault, governance, the quarantine gate** | Python files as job tasks | `MERGE`, grants and a task value, which aren't tables a pipeline defines |
| **Marts and masked tables** | dbt (dbt-databricks on the SQL warehouse, dbt-spark on the twin) | Enforced contracts, unit tests and tests that analysts can read in SQL (ADR 0005) |
| **Order and triggers** | A Lakeflow Job on Databricks; Dagster on the twin (ADR 0022) | |

The 23 data quality rules are in one YAML file (`src/gridprice/rules/silver.yml`). They are
applied by shared code that adds a `_rejections` column, so the quarantine is the same on both
targets. On Databricks the same rules are also Lakeflow expectations in warn mode, which show
pass and fail counts per rule in the pipeline's UI.

## How the options compare

| | Declarative pipelines (chosen up to Gold) | Notebooks or files as job tasks | Airflow + dbt for every layer (not tried here) |
|---|---|---|---|
| **Order of tables** | From the code's reads; no list to keep | By hand, in the job's task graph | From `ref()` in dbt |
| **Incremental Bronze** | Streaming tables with checkpoints | Own checkpoints or COPY INTO | dbt incremental models; dbt doesn't read files on its own, so a loader goes before it |
| **Rules and quarantine** | Expectations on Databricks, plus our rules code | Our rules code only | dbt tests, which report bad rows rather than route them |
| **Lineage on Databricks** | Built in, table and column level | Built in for UC tables | Built in for UC tables |
| **Runs on the twin** | Yes, with open-source `spark-pipelines` and three gaps (below) | Yes | Yes |
| **Cost on Databricks** | Pipeline DBUs ($0.35) | Job DBUs ($0.35) | dbt needs a SQL warehouse on Free Edition ($0.70 per DBU); 52% of a run's cost today (ADR 0020) |

## What the open-source pipelines don't do

Found on the twin (Spark 4.2.0), each with a workaround:

- **No AUTO CDC for SCD2,** and SCD1 fails on Delta 4.4.1 (ADR 0003). SCD2 is built in Silver
  with window functions, on both targets (ADR 0007).
- **No expectations and no private datasets.** The rules code does the quarantine, and the checked
  dataset is a temporary view on the twin, but a private materialized view on Databricks
  (`gridprice.platform.expectations`).
- **Silver didn't wait for a streaming Bronze table** loading new files in the same run, so Silver
  was one run behind. The twin runs three specs, Bronze, Silver, then Gold (ADR 0008).
  Databricks orders them correctly.
- **`DataFrame.drop()` and `distinct()` fail at flow registration** on a fresh twin. The code
  avoids them (`silver/meters.py` uses `groupBy`).

## Decision

- **Declarative pipelines from Bronze to Gold.** The same files run on Lakeflow and on the twin.
  The engine owns the order, the checkpoints and the table lifecycle. Silver as materialized views
  gives idempotency without `MERGE` logic.
- **dbt for the marts and masked tables.** That's where enforced contracts, unit tests and SQL
  that analysts read pay off. dbt doesn't do ingestion or the Silver rules.
- **Python job tasks for what isn't a table definition:** the vault `MERGE`, grants, the
  quarantine gate's task value and VACUUM.
- **One pipeline, two updates.** Free Edition allows one active pipeline per type. The Gold
  condition needs Gold in a separate update, so the job runs the pipeline twice with
  `refresh_selection`.
- **Not Airflow and dbt for every layer.** Ingestion would need a loader before dbt anyway. The
  rules would become tests that report bad rows instead of routing them. On Free Edition, every
  layer would run on the SQL warehouse at twice the DBU price. `flight-lakehouse` already
  shows Airflow.

## Consequences

- **Three tools write tables.** The pipeline writes Bronze to Gold, dbt the marts, and the Python
  tasks the vault. Each one's tables are listed in its own place (pipeline code, dbt models,
  `gridprice.pii`). The erasure code has to know all of them (`LOCATIONS` in
  `gridprice.erasure.tables`).
- **The two-update split adds runtime.** The job takes 3.7–4.1 min against 2.0–3.6 min with one
  update (2 runs, before dbt; COST.md), likely from a second start-up.
- **Silver recomputes in full on the twin.** Whether Databricks refreshes the materialized views
  incrementally is not measured (COST.md, 10× section).
- **The shared code has two kinds of branch on the target.** The checked dataset's type, and the
  Bronze customers file on the twin. Both are named in the code where they happen.
- **A Lakeflow-only feature means a twin counterpart.** AUTO CDC, expectations, private datasets
  and COPY INTO each have one. A new Lakeflow feature is used only if the twin can do without
  it, or does the same thing another way.

## References

- [ADR 0003: No AUTO CDC on the open-source twin; SCD2 with dbt snapshots](0003-auto-cdc-on-the-twin.md)
- [ADR 0005: Test data contracts through Spark on the twin and a SQL warehouse on Databricks](0005-data-contract-tests.md)
- [ADR 0006: Load Bronze customers with COPY INTO, everything else with Auto Loader](0006-copy-into-for-customers.md)
- [ADR 0007: SCD2 from daily snapshots in Silver, with window functions](0007-scd2-from-snapshots-in-silver.md)
- [ADR 0008: Bronze, then Silver, as two pipeline runs on the twin](0008-bronze-then-silver-on-the-twin.md)
- [ADR 0020: Cost model: the twin on CI runners, serverless DBUs only for production](0020-cost-model-ci-runner-vs-serverless-dbus.md)
- [ADR 0022: Dagster, not Airflow, orchestrates the twin](0022-dagster-vs-airflow-on-the-twin.md)
- [COST.md](../../COST.md)
- [Spark Declarative Pipelines programming guide](https://spark.apache.org/docs/latest/declarative-pipelines-programming-guide.html)
- [Lakeflow Spark Declarative Pipelines](https://docs.databricks.com/aws/en/ldp/)
