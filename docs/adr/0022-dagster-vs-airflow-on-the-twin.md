# 0022: Dagster, not Airflow, orchestrates the twin

- **Status:** Accepted
- **Date:** 2026-12-13 (Phase 6)

## Context

The two targets have different orchestrators:

- **On Databricks, Lakeflow Jobs.** The ingest job runs on file arrival (ADR 0001). It runs the
  pipeline's two updates, the Python tasks, the Gold condition and the dbt task. The erasure job
  starts on a table update trigger (ADR 0011). Neither Dagster nor Airflow runs on Databricks.
- **On the twin, something has to stand in for Lakeflow Jobs.** It has to start the pipeline
  when files land, deliver a synthetic day on a schedule, run dbt and the grants after Gold, and
  chain the erasure's three steps. It runs in Docker Compose on a laptop with about 4 GB, and on a
  CI runner (ADR 0019).

PLAN.md §3 chose Dagster OSS 1.13 for this on 2026-11-29, with one line against Airflow 3:
"already covered", meaning `flight-lakehouse` already uses it. Kestra was turned down as
task-centred. PLAN.md §6 asks for the comparison in an ADR. This is that ADR, written after
Phases 1–5 used Dagster, so it records what Dagster was used for, not what it promises.

## What the twin uses Dagster for

All of it is in `orchestration/gridprice_orchestration/` (about 750 lines).

| Need on the twin | How Dagster does it | Lakeflow Jobs counterpart |
|---|---|---|
| **Tables as the unit** | Every Bronze, Silver and Gold table, the vault, each dbt model and the grants is an asset, keyed `<schema>/<table>`. The asset graph runs from `landing/synthetic` to the masked tables | The pipeline's own graph, plus the job's tasks |
| **Start on file arrival** | `landing_sensor`: newest file time as the cursor, and 30 s of quiet before a run, like the trigger's `wait_after_last_change_seconds` | File arrival trigger |
| **One delivery per day, and backfills** | `landing/synthetic` is partitioned by delivery day (from 2026-09-02). A backfill of days already delivered is a no-op (PR #23) | The GitHub Actions delivery workflow |
| **dbt after Gold** | `dagster-dbt` makes each model and seed an asset, with dbt's tests as its asset checks. dbt's sources map to the pipeline assets that write them | The `dbt` task, after `gold` |
| **Data checks on a table** | The contracts' SLOs are asset checks on `gold/consumption_cost` and `silver/prices`, run after every pipeline run and every hour (ADR 0017) | None. The SLO checks run only on the twin |
| **Chaining runs** | Run status sensors: erasure → rebuild → verify (ADR 0013), and pipeline → SLO checks | The erasure job's tasks, in one job |
| **Memory** | `max_concurrent_runs: 1`, since each run starts its own Spark driver | Serverless |

## What Airflow 3 would have given

From Airflow's documentation, not tried in this project:

- **Assets, but as triggers.** Airflow 3 renamed datasets to assets. A DAG can be scheduled when
  an asset is updated, and an `@asset` function is a DAG with one task. But the unit that runs and
  is retried is still the task. There is no built-in check attached to a table and shown with it.
  A check is one more task.
- **dbt models as tasks.** The usual route is Astronomer Cosmos, which turns each dbt model into
  a task. It works, but the result is a graph of tasks, not of tables with their tests.
- **Backfills by run interval.** Airflow 3 runs backfills in the scheduler, over a DAG's
  logical dates. That fits a daily delivery, but the date belongs to the run, not to a partition
  of the table it wrote.
- **More services.** An Airflow 3 install needs an API server, a scheduler, a DAG processor and a
  metadata database. The twin's Dagster needs a webserver, a daemon, a code server and Postgres.
  That's about the same, so the memory budget doesn't decide the choice.

## Decision

- **Dagster orchestrates the twin.** Its assets are the same tables that Databricks manages, so
  the twin's graph can be read next to Unity Catalog's lineage. Its asset checks are where the
  SLOs live, and dagster-dbt shows dbt's tests on the models they test.
- **Lakeflow Jobs orchestrates Databricks.** Dagster is not deployed there. The Databricks job
  graph is in the bundle (`resources/`), and the twin's is in Dagster. No test compares them, so a
  change to one is made in the other by hand, in the same PR.
- **The shared code doesn't import Dagster.** Dagster's assets and ops call the same functions
  that the Databricks tasks call (`gridprice.pii.vault.refresh_vault`,
  `gridprice.erasure.flow.erase` and `verify`, `gridprice.slo`). Replacing Dagster would mean
  rewriting `orchestration/` only.
- **Airflow stays shown by `flight-lakehouse`,** not here. That way the two projects cover both
  orchestrators.

## Consequences

- **The twin's job is one asset job, not a fixed list of steps.** `pipeline_job` is a selection
  (pipeline, vault, `marts` group, grants), and Dagster orders it by the assets' dependencies. A
  new dbt model joins it with no change to the job.
- **Every orchestrated step on the twin is a run in one process.** Spark runs in the code server,
  which peaked at 90% of its 2.5 GiB limit during a daily run (COST.md). The SLO checks had to
  leave `pipeline_job` and run on their own, because an extra Spark driver went past that limit
  (ADR 0017).
- **The code server holds the runs.** Restarting `dagster-code` kills a run in progress. This
  happened on 2026-12-04, and left Silver ahead of Gold. The role-test service reuses the
  Dagster image without building it, because a rebuild there recreated `dagster-code` on the
  next `make twin-up` and killed a run.
- **The erasure is three runs, not one job.** The rebuild is the whole `pipeline_job`, so two run
  status sensors chain erasure → rebuild → verify. If the rebuild fails, the steps are rerun by
  hand (`make twin-pipeline`, then `make twin-erasure-verify`).
- **Partitions are only on the delivery.** The pipeline's tables are not partitioned in Dagster:
  Silver and Gold are rebuilt from Bronze on every run, so a backfill only (re)delivers files.
- **The comparison with Airflow is from documentation.** The parts above that describe Airflow 3
  were not measured or run in this project.

## References

- [ADR 0001: Start Bronze ingestion with a file arrival trigger](0001-file-arrival-trigger.md)
- [ADR 0008: Bronze, then Silver, as two pipeline runs on the twin](0008-bronze-then-silver-on-the-twin.md)
- [ADR 0011: GDPR erasure on Databricks](0011-gdpr-erasure-on-databricks.md)
- [ADR 0013: GDPR erasure on the twin](0013-gdpr-erasure-on-the-twin.md)
- [ADR 0017: Freshness and completeness SLOs in the contracts, checked by Dagster](0017-slos-in-contracts-checked-by-dagster.md)
- [ADR 0019: The whole twin in CI, and bundle validation without deploys](0019-the-twin-in-ci.md)
- [COST.md](../../COST.md)
- [Dagster: asset checks](https://docs.dagster.io/guides/test/asset-checks)
- [Dagster: dbt integration](https://docs.dagster.io/integrations/libraries/dbt)
- [Airflow 3: assets](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/assets.html)
- [Airflow: backfill](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/backfill.html)
- [Astronomer Cosmos](https://astronomer.github.io/astronomer-cosmos/)
