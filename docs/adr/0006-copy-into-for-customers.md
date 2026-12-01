# 0006: Load Bronze customers with COPY INTO, everything else with Auto Loader

- **Status:** Accepted
- **Date:** 2026-11-30 (Phase 1)

## Context

Five datasets land in the Unity Catalog Volume `/Volumes/<catalog>/landing/raw/`:

| Dataset | Files | Volume |
|---|---|---|
| `prices/` | `run=<UTC time>/<zone>/<date>.parquet`, about 3 a day | 96 rows per zone and day |
| `readings/` | `<zone>/<date>.parquet`, 3 a day | about 194,000 rows a day |
| `meters/`, `tariffs/` | `<date>.parquet`, 1 a day each, full snapshots | about 2,000 and 9 rows a day |
| `customers/` | `<date>.parquet`, 1 a day, full snapshot with PII | 2,000 rows a day |

Databricks has two ways to load files into a Delta table incrementally: **Auto Loader**
(`cloudFiles`) and **COPY INTO**. Prices already load with Auto Loader in the `gridprice`
Lakeflow pipeline (PR #5). The project should use both, so it shows when each one fits; the
Data Engineer Associate exam covers the difference (Ingestion, 21%).

## Options

| | Auto Loader | COPY INTO |
|---|---|---|
| What it is | A Structured Streaming source; here, inside a declarative pipeline | A SQL command; runs on a SQL warehouse, a notebook or a job |
| Remembers loaded files in | The stream's checkpoint | The target table's Delta log |
| Target table | Created and owned by the pipeline | Must exist first; `CREATE TABLE IF NOT EXISTS t` with no columns works |
| Schema | Inferred and tracked in a schema location, with evolution modes | Inferred per run; `mergeSchema` adds new columns |
| Scale (Databricks guidance) | Millions of files; can use file notifications instead of listing | Thousands of files; lists the source path on every run |
| Retry a file | Reset the checkpoint (or a full refresh) | `COPY_OPTIONS ('force' = 'true')` |

Both are idempotent: a rerun loads only files they haven't seen.

Where COPY INTO could run:

- **Inside the Lakeflow pipeline.** Not possible: a declarative pipeline only defines datasets,
  and COPY INTO is a command that writes to a table the pipeline doesn't own.
- **A SQL file task on the SQL warehouse.** Plain SQL, but the source path in `FROM '<path>'`
  must be a literal, and it differs between dev and prod (`/Volumes/gridprice_<env>/…`). It
  would need a templating step, or a hard-coded file per target.
- **A Python task (`spark_python_task`) on serverless job compute** that builds the statement
  with the catalog from a job parameter.

## Decision

- **Auto Loader for `prices`, `readings`, `meters` and `tariffs`**, in the one `gridprice`
  pipeline (Free Edition allows one active pipeline per type). `readings` is the largest
  dataset and grows every day; prices need the `run=` partition column; all four benefit from
  the pipeline's graph, retries and, later, expectations in the same place as Silver.
- **COPY INTO for `customers`**: one small file a day (about 365 a year, far inside COPY INTO's
  range), and a load that is easiest to explain as plain SQL. It runs as
  `src/gridprice/jobs/bronze_customers.py`, a `spark_python_task` named `bronze_customers` in the
  `ingest` job, on serverless environment version 5:
  - `CREATE TABLE IF NOT EXISTS <catalog>.bronze.customers` with no columns, then
    `COPY INTO … FILEFORMAT = PARQUET PATTERN = '*.parquet' COPY_OPTIONS ('mergeSchema' = 'true')`.
  - The same lineage columns as the Auto Loader tables: `_source_file`, `_source_modified_at`
    (from `_metadata`), `_ingested_at`.
  - The catalog arrives as `--catalog ${var.catalog}` and must match `[a-z][a-z0-9_]*`, because it
    is put into SQL text.
  - ~~No `depends_on`: it runs next to the pipeline task, not after it.~~ **Changed 2026-12-01
    ([ADR 0007](0007-scd2-from-snapshots-in-silver.md)):** it runs first, and the pipeline task
    `depends_on` it with `run_if: ALL_DONE`, so Silver customers and meters see the same day's
    snapshot, and a failed COPY INTO still doesn't stop the pipeline.
  - The file lives in `src/gridprice/jobs/`, not `src/gridprice/pipelines/bronze/`, because the
    pipeline's `glob` include would load it as a pipeline source.

## Results

Verified on dev on 2026-11-30:

| Test | Result |
|---|---|
| First load (Databricks Connect, from a laptop) | 62,000 rows from 31 snapshot files, as Delta version 1 |
| Rerun of the same command | 0 rows inserted; **no new Delta version** is written |
| Job run `1029372121377329` (both tasks) | `SUCCESS`; `bronze_customers` inserted 0 rows |
| Auto Loader tables in the same deploy | `tariffs` 279, `meters` 63,726, `readings` 5,999,911 rows (93 files); `prices` unchanged |

## Consequences

- Two ingestion methods to explain and maintain, which is the point of the choice, not a cost to
  remove later.
- `bronze.customers` is a normal Delta table in the pipeline's target schema, not a pipeline
  dataset: it doesn't show in the pipeline graph, and a pipeline full refresh does not reset it.
  To reload it, drop the table or run COPY INTO with `force`.
- Customers and the pipeline can fail independently: a failed `bronze_customers` task doesn't stop
  the Auto Loader tables, and the job run shows which task failed. (Still true with `run_if: ALL_DONE`, ADR 0007.)
- The job still starts only on new files under `prices/`, so customers delivered at 06:30 UTC
  load at the prices run, about 13:30 UTC.
- COPY INTO is Databricks-only. The twin loads customers through its own Dagster sensor like the
  other datasets; there is no shared code for this one load.
- If customers ever arrive as many small files (for example CDC events instead of a daily
  snapshot), move them to Auto Loader.

## References

- [COPY INTO](https://docs.databricks.com/aws/en/sql/language-manual/delta-copy-into)
- [Get started using COPY INTO to load data](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/copy-into/)
- [What is Auto Loader?](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/)
- [ADR 0001: file arrival trigger](0001-file-arrival-trigger.md)
