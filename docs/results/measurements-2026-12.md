# Measurements, December 2026

Raw numbers behind [COST.md](../../COST.md) and the README. Each one names its source (a run, a
query, a file) so it can be checked again. Dates and times are UTC. Prices are Databricks **list
prices in USD** from `system.billing.list_prices`; Free Edition itself charges nothing.

Measured 2026-12-11 unless stated. Items marked **pending** are not measured yet.

## 1. Databricks: DBUs

Source: `system.billing.usage`, readable by the workspace owner on Free Edition (checked
2026-12-11). Region US East (Ohio). One workspace holds dev, prod and the Phase 1 spikes.
Queried 2026-12-11 18:04; billing data then reached 2026-12-11 09:00 (`max(usage_end_time)`), so
that day's later runs are not in these tables.

### Whole workspace, 2026-11-22 to 2026-12-11 09:00

| Product | Unit | Usage | List price | USD |
|---|---|---|---|---|
| SQL (serverless SQL warehouse: dbt, contracts, ad-hoc queries) | DBU | 49.36 | 0.70 / DBU | 34.55 |
| JOBS (serverless job tasks) | DBU | 21.06 | 0.35 / DBU | 7.37 |
| DLT (the Lakeflow pipeline) | DBU | 19.02 | 0.35 / DBU | 6.66 |
| PREDICTIVE_OPTIMIZATION | DBU | 3.47 | 0.35 / DBU | 1.21 |
| INTERACTIVE (Databricks Connect) | DBU | 1.57 | 0.75 / DBU | 1.18 |
| GENIE | DBU | 0.30 | free tier, or 0.07 / DBU | 0 to ≈ 0.02 |
| DEFAULT_STORAGE | DSU | 51.02 | 0.023 / DSU | 1.17 |
| NETWORKING | GB | 0.74 | 0.045–0.09 / GB | < 0.07 |

Compute DBUs without Genie: **94.48**, about **$51** at list price. Of these, the prod ingest job
and pipeline used **25.40 (27%)**.

```sql
SELECT billing_origin_product, sku_name, usage_unit, round(sum(usage_quantity), 2)
FROM system.billing.usage GROUP BY ALL ORDER BY 1;

SELECT round(sum(CASE WHEN usage_metadata.job_id = '795299703480640'
                        OR usage_metadata.dlt_pipeline_id = 'd9e8e89e-e36a-4d42-b002-e8dec45b2988'
                      THEN usage_quantity END), 2) AS prod_dbu,
       round(sum(CASE WHEN usage_unit = 'DBU' AND billing_origin_product <> 'GENIE'
                      THEN usage_quantity END), 2) AS compute_dbu
FROM system.billing.usage;
```

**SQL warehouse per day** (DBU). Until 2026-12-11 no production job used the warehouse; dbt and the
contract tests ran by hand. Days missing from the list used none.

| 11-25 | 11-26 | 11-27 | 11-28 | 11-29 | 11-30 | 12-01 | 12-02 | 12-03 | 12-04 | 12-08 | 12-09 | 12-10 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 0.72 | 2.74 | 0.84 | 2.65 | 1.43 | 3.37 | 2.16 | 4.98 | 17.52 | 2.03 | 5.30 | 4.91 | 0.71 |

```sql
SELECT usage_date, round(sum(usage_quantity), 3)
FROM system.billing.usage WHERE billing_origin_product = 'SQL' GROUP BY 1 ORDER BY 1
```

### Prod ingest job and pipeline, per day

Ingest job `795299703480640`, pipeline `d9e8e89e-e36a-4d42-b002-e8dec45b2988`. The job's Python
tasks are billed per job run (`usage_metadata.job_run_id`, product JOBS); its pipeline tasks are
billed to the pipeline per update (`usage_metadata.dlt_update_id`, product DLT). Both SKUs cost
$0.35 per DBU. The job's file-arrival trigger has been live since 2026-11-28; the Python tasks
arrived on 11-30.

| Day | Job runs | Pipeline updates | Python tasks DBU | Pipeline DBU | Total DBU | USD (list) | Kind of day |
|---|---|---|---|---|---|---|---|
| 11-28 | 0 | 2 | | 0.264 | 0.264 | 0.092 | development (trigger only, no Python tasks yet) |
| 11-29 | 0 | 4 | | 0.462 | 0.462 | 0.162 | development |
| 11-30 | 1 | 1 | 0.164 | 0.353 | 0.517 | 0.181 | development (first prod load) |
| 12-01 | 2 | 2 | 0.475 | 0.374 | 0.849 | 0.297 | development |
| 12-02 | 4 | 4 | 0.763 | 1.062 | 1.825 | 0.639 | development |
| 12-03 | 5 | 3 | 1.545 | 1.081 | 2.626 | 0.919 | development |
| 12-04 | 2 | 3 | 0.966 | 0.933 | 1.899 | 0.665 | development (erasure) |
| **12-05** | 2 | 2 | 1.042 | 0.677 | 1.719 | 0.602 | quiet |
| **12-06** | 2 | 2 | 1.012 | 0.971 | 1.983 | 0.694 | quiet |
| **12-07** | 1 | 1 | 0.540 | 0.564 | 1.104 | 0.386 | quiet |
| 12-08 | 5 | 4 | 2.390 | 1.606 | 3.996 | 1.399 | development |
| 12-09 | 6 | 5 | 2.762 | 2.214 | 4.976 | 1.742 | development |
| 12-10 | 2 | 3 | 1.061 | 1.217 | 2.278 | 0.797 | development |
| 12-11 to 09:00 | 1 | 2 | 0.367 | 0.531 | 0.898 | 0.314 | the 06:48 run only |

The quiet days (no deploy, test or run by hand) give the daily-run figures:

- **Per job run:** 12-05 0.860 DBU, 12-06 0.992, 12-07 1.104, and the first two-update run on
  12-11 0.898: **0.86–1.10 DBU, $0.30–0.39.**
- **Per quiet day (1–2 runs):** 1.10–1.98 DBU, **$0.39–0.69.**
- **Python tasks' share of a run's DBUs:** 41–61% (12-05 61%, 12-06 51%, 12-07 49%, 12-11 41%).

```sql
SELECT usage_date,
       round(sum(CASE WHEN usage_metadata.job_id = '795299703480640' THEN usage_quantity END), 3) AS job_dbu,
       round(sum(CASE WHEN usage_metadata.dlt_pipeline_id = 'd9e8e89e-e36a-4d42-b002-e8dec45b2988'
                      THEN usage_quantity END), 3) AS pipeline_dbu,
       count(DISTINCT usage_metadata.job_run_id) AS job_runs,
       count(DISTINCT usage_metadata.dlt_update_id) AS updates
FROM system.billing.usage
WHERE usage_metadata.job_id = '795299703480640'
   OR usage_metadata.dlt_pipeline_id = 'd9e8e89e-e36a-4d42-b002-e8dec45b2988'
GROUP BY 1 ORDER BY 1;
-- USD: the same rows joined to system.billing.list_prices on sku_name and the price's time range.
```

### The dbt task (from 2026-12-11)

The `dbt` task joined the ingest job on 2026-12-11 (PR #67). It is billed in two places: the dbt
CLI runs on serverless job compute (product JOBS, under the run's `job_run_id`, with the Python
tasks; billing has no per-task split), and the SQL it sends runs on the Serverless Starter
Warehouse (`f86598b702f46c43`, 2X-Small, auto-stop 10 min; product SQL, billed to the warehouse
and not to a job run). Queried 2026-12-12 09:50 UTC; billing then reached 2026-12-12 07:00.

**First file-arrival run with dbt:** `442895232348401`, started 2026-12-11 23:50:44, SUCCESS;
whole job 6.74 min, `dbt` task 23:55:23, 2.09 min. The second, `481448490418833` (2026-12-12
06:45:43, SUCCESS, whole job 5.57 min, `dbt` 1.98 min), was not yet fully billed when queried.

| Part | Product | DBU | List price | USD |
|---|---|---|---|---|
| Python tasks + dbt CLI | JOBS | 0.767 | 0.35 | 0.268 |
| Pipeline (2 updates, `b159f6d6`, `73214dbe`) | DLT | 0.640 | 0.35 | 0.224 |
| SQL warehouse (hours 23:00 and 00:00: 0.246 + 0.530) | SQL | 0.776 | 0.70 | 0.543 |
| **Run** | | **2.183** | | **1.035** |

- **The warehouse DBUs are dbt's alone.** Query history (`/api/2.0/sql/history/queries`,
  warehouse `f86598b702f46c43`, 12-11 23:00 to 12-12 00:50) has 269 queries, all with
  `query_source.job_info.job_id` = the ingest job; they ran 23:56:17 to 23:57:21, 199.5 s of
  summed duration. No other SQL usage in billing from 12-11 19:00 to 12-12 06:00.
- **About a minute of queries is billed as 0.776 DBU.** Most of the billed warehouse time is
  likely start-up and the 10-minute auto-stop idle after the last query (not measured on its own).
- **The dbt CLI's job compute** can only be estimated: the run's JOBS DBUs (0.767) less the
  Python tasks of runs without dbt (0.37–0.54 per run: 12-05 0.521, 12-06 0.506, 12-07 0.540,
  12-11 0.367) gives **0.23–0.40 DBU**.

So a run with dbt costs about **$1.04 at list price, against $0.30–0.39 without it**, and the
warehouse is 52% of that.

```sql
SELECT usage_metadata.job_run_id, billing_origin_product, round(sum(usage_quantity), 3)
FROM system.billing.usage
WHERE usage_metadata.job_id = '795299703480640' AND usage_date >= '2026-12-11'
GROUP BY ALL ORDER BY 1;

SELECT usage_metadata.dlt_update_id, min(usage_start_time), round(sum(usage_quantity), 3)
FROM system.billing.usage
WHERE usage_metadata.dlt_pipeline_id = 'd9e8e89e-e36a-4d42-b002-e8dec45b2988'
  AND usage_date >= '2026-12-11'
GROUP BY 1 ORDER BY 2;

SELECT usage_start_time, usage_metadata.warehouse_id, round(sum(usage_quantity), 3)
FROM system.billing.usage
WHERE billing_origin_product = 'SQL' AND usage_date >= '2026-12-11'
GROUP BY ALL ORDER BY 1;
```

## 2. Databricks: runtimes

Source: Jobs API (`databricks jobs list-runs --job-id 795299703480640 --expand-tasks`), every
file-arrival run in one `list-runs` page of the 25 newest runs, queried 2026-12-11 before that
day's runs by hand: 21 file-arrival runs from 2026-12-03 10:10 to 2026-12-11 06:48, all
succeeded; the other 4 were started by hand. 12-03 10:10 is where the page ends, not a chosen
start.

| Shape of the job | Runs | Whole job | Pipeline |
|---|---|---|---|
| One pipeline update (until 2026-12-10 04:30) | 19 | 2.0–3.6 min | 1.5–2.9 min |
| Two updates, Bronze/Silver then Gold (PR #64) | 2 | 3.7–4.1 min | 1.5–1.9 + 1.4–1.5 min |

File-arrival runs per day: 12-03 2 (from 10:10), 12-04 2, 12-05 2, 12-06 2, 12-07 1, 12-08 4,
12-09 5, 12-10 2. They come from the synthetic delivery, the price fetch and re-uploads by hand.

Each Python task takes 0.4–0.7 min whatever it does (`quarantine_gate` 0.2–0.3 min); start-up is
not measured on its own.

dbt task (prod run `765650367388299`, `--only dbt`): 1.8 min, `PASS=51 WARN=0 ERROR=0`.

## 3. Rows (prod)

Snapshot 2026-12-11 17:17, as the workspace owner, after dbt run `765650367388299`.

| Table | Rows | Size |
|---|---|---|
| `bronze.readings` | 7,930,008 | 13.8 MB, 7 files, `delta.parquet.compression.codec` zstd |
| `bronze.meters` | 84,450 | 0.3 MB |
| `bronze.customers` | 81,959 | 0.5 MB |
| `bronze.prices` | 20,928 | 0.2 MB |
| `bronze.tariffs` | 369 | |
| `silver.readings` | 7,862,356 | (materialized view: no `DESCRIBE DETAIL`) |
| `silver.readings_quarantine` | 13,388 (0.17%) | |
| `silver.prices` | 13,056 | |
| `silver.customers` / `meters` / `tariffs` | 2,089 / 2,079 / 17 | |
| other Silver quarantines | 0 | |
| `gold.consumption_cost` | 7,862,356 | (materialized view) |
| `marts.monthly_bill` | 5,997 | 0.1 MB |
| `pii.customer_vault` | 1,999 | 0.1 MB |

Gold covers local dates 2026-10-27 to 2026-12-09 (44 days), 1,999 customers, 2,037 meters:
7,862,356 / 44 ≈ **178,700 readings a day**. Gold = Silver readings. Bronze − Silver − quarantine
= 54,264 duplicate or superseded readings.

## 4. GDPR erasure

Source: `pii.erasure_audit` (`make erasure-audit ENV=dev|prod`) and the twin's Dagster runs.

| Target | Customer | Request → verified | Request → vacuumed |
|---|---|---|---|
| Databricks dev | C000002 | 7.2 min | 11,324 min, 7.9 days |
| Databricks dev | C000003 | 6.3 min | pending (window opens 2026-12-15) |
| Databricks prod | C000002 | 7.0 min | 10,463.5 min, 7.3 days |
| Twin, laptop | C000003 | 16.9 min | n/a: the twin rebuilds instead (ADR 0013) |
| Twin, CI runner | C000002 | GitHub step 20.2 min (`erasure_job` 3.4, rebuild `pipeline_job` 9.0, `erasure_verify_job` 2.5), run 48844432640 | n/a |

Both vacuums were started by hand with `--only erasure_vacuum` once the 168-hour window had passed:
dev run `438726069324042` (dev has no trigger), prod run `419851379110863` (window opened 10:55,
run at 17:15). In normal operation the next file-arrival run does it. Files deleted on prod:
vault 4, Bronze customers 4, meters 5, readings 4, bills 5; `VACUUM … DRY RUN` empty afterwards.
Old versions are refused by time travel past the retention
(`DELTA_UNSUPPORTED_TIME_TRAVEL_BEYOND_DELETED_FILE_RETENTION_DURATION`).

## 5. Twin: memory and runtime

Laptop, Docker Desktop VM with 4.1 GB (4,109,803,520 B) and 8 CPUs. Each container's cgroup
sampled every 5 s with [`sample_mem.sh`](sample_mem.sh) into
[`twin-memory-2026-12-11.csv`](twin-memory-2026-12-11.csv) (bytes): `anon` is process memory,
`current` adds the page cache (what `docker stats` shows).

Window 17:37:39–17:54:20: the catch-up `delivery_job` `8473355a` (17:37:36–17:37:45), a queued
`slo_job` `1078b22d` (17:37:57–17:38:27; dagster-code reaches 2.22 GB anon in it), the sensor's
`pipeline_job` `fdefe1f7` (SUCCESS, 17:38:47–17:50:05, **11.3 min**: Bronze, Silver, Gold, vault,
dbt, grants), then `slo_job` `ea2d152e` (17:50:33–17:51:04). Inside `pipeline_job`, dagster-code
drops to 0.1–0.4 GB between steps, each of which starts its own Spark session. "Idle" is the last samples, 17:54:14–17:54:20,
after all three; the first sample was already inside `delivery_job`.

| Container | Idle anon | Peak anon | Peak with page cache | oom_kill |
|---|---|---|---|---|
| dagster-code (Spark in-process) | 0.07 GB | 2.41 GB | 2.68 GB | 0 |
| uc | | 0.34 | 0.42 | 0 |
| dagster-webserver | | 0.15 | 0.18 | 0 |
| dagster-daemon | | 0.12 | 0.15 | 0 |
| postgres | | 0.01 | 0.07 | 0 |
| **Total (summed per sample)** | **0.67 GB** (1.29 GB with cache) | **2.97 GB** at 17:49:51 | **3.39 GB** at 17:50:58 | |

dagster-code's `mem_limit: 2560m` is 2.68 GB (2.5 GiB): its process-memory peak is **90%** of it,
and with page cache it reaches the limit, where the kernel reclaims cache instead of killing.
The total with page cache peaked during `slo_job`, just after the pipeline. Marquez and Evidence
were off (opt-in Compose profiles).

## 6. Twin in CI (GitHub Actions)

Runner: 2 CPUs, 7.7 GiB. From PLAN.md Phase 5 and ADR 0019. The repository is private, so the
minutes count against GitHub Free's 2,000 a month (ADR 0019).

| Run | Result | Time | Notes |
|---|---|---|---|
| 48362094129 | both jobs green | 84 min wall, ~132 runner min | `pipeline_job` 19.6–23.7 min, with the row counts |
| 48495769747 | both jobs green | twin job 103 min (timeout 120) | the counts took 181 s per pipeline run |
| **48844432640** | both jobs green | **59.4 min wall, ~96 runner min** (twin 59.4, redelivery 36.2) | first run without the row counts (PR #66), by hand on `main` `4947d3b`, 2026-12-11 |

Run 48844432640, per step (GitHub step times; Dagster run times from the log's `timing` lines):

| Step | Minutes | Dagster runs inside |
|---|---|---|
| Start the twin | 3.8 | |
| First load (ten days) | 12.5 | `pipeline_job` 10.0 (pipeline 5.9, vault 1.1, dbt 2.3), `slo_job` 1.0 |
| Daily run (one more day) | 14.3 | `pipeline_job` **11.5** (pipeline 7.1, vault 0.9, dbt 2.8), `slo_job` 1.0 |
| Contracts | 2.1 | |
| Spark unit tests | 1.4 | |
| Role tests | 4.7 | |
| GDPR erasure | 20.2 | `erasure_job` 3.4, rebuild `pipeline_job` 9.0, `erasure_verify_job` 2.5 |
| Re-delivery test (own job) | 31.8 | after 4.1 to start its twin |

The daily `pipeline_job` went from 19.6–23.7 min to 11.5 min, and its pipeline step from 13–16 to
7.1. The counts measured 181 s per pipeline run, so they explain about 3 min of that per run;
the rest of the difference is not explained by this change (runner variance between runs is not
measured).
