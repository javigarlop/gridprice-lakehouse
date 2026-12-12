# 0020: Cost model: the twin on CI runners, serverless DBUs only for production

- **Status:** Accepted
- **Date:** 2026-12-12 (Phase 6)

## Context

The project runs the same pipeline in two places: on Databricks Free Edition, deployed by the
bundle, and on the open-source twin, on the laptop and in GitHub Actions (ADR 0019). Each place is
paid for in its own unit. Databricks bills DBUs by product, and the SQL warehouse costs twice as
much per DBU as job and pipeline compute. GitHub bills runner minutes. PLAN.md §6 asks for a
cost model that says which work goes where, and how a run's cost is measured.

Facts that shaped the decision, all from [COST.md](../../COST.md) and
[the measurements](../results/measurements-2026-12.md):

- **Free Edition charges nothing, so cost means list price.** `system.billing.usage` is readable
  by the workspace owner (checked 2026-12-11). Priced with `system.billing.list_prices` (US
  East, USD), serverless jobs and pipelines cost $0.35 per DBU, and the serverless SQL warehouse
  $0.70.
- **Development cost the most.** Over 2026-11-22 to 2026-12-11 the workspace used 94.5 compute
  DBUs, about $51 at list price. The prod ingest job and pipeline were 25.4 of them (27%), and
  the SQL warehouse, all of it run by hand, was 49.4.
- **A prod run is small, but it doesn't shrink with the work.** Before dbt, a run used
  0.86–1.10 DBU ($0.30–0.39). Each Python task takes 0.4–0.7 min whatever it does, which points
  to serverless start-up. With the dbt task, the first measured run used 2.18 DBU ($1.04). The
  warehouse was 52% of that cost, for about one minute of queries.
- **A twin run in CI is about 96 runner minutes** (run 48844432640: first load, daily run,
  contracts, role tests, an erasure and the re-delivery test). The repo is private, so those
  minutes count against GitHub Free's 2,000 a month. Once it is public, standard runners are free.
- **Free Edition has a daily quota and no SLA, and inactive accounts may be deleted** (PLAN.md
  §11). Using it for tests spends the same quota that production needs.

## Decision

- **Tests run on the twin in CI, and Databricks only validates.** The whole-pipeline checks
  (dbt tests, contracts, SLOs, role tests, the erasure end to end, the re-delivery test) run on
  the twin (ADR 0019). On Databricks, every PR only runs `databricks bundle validate --strict`,
  which uses no compute. Deploys and dev runs stay manual.
  - Whole-pipeline tests on a Databricks dev target were not measured. They would spend the daily
    quota, and their cost would mix with development in the same workspace.
- **Production runs on file arrival, not on a clock.** So the cost grows with the deliveries
  (the synthetic delivery, the price fetch, re-uploads: 1–5 a day so far), and a day without
  files starts no compute (storage is still billed).
- **A run's cost is measured from billing, with fixed attribution rules:**
  - Python tasks and the dbt CLI: product JOBS, by `usage_metadata.job_run_id`. Billing has no
    per-task split, so a task's share is estimated against runs without it.
  - The pipeline: product DLT, by `usage_metadata.dlt_update_id`.
  - The SQL warehouse: product SQL, billed to the warehouse and not to a run. It is matched to a
    run by its billing hours, and query history (`query_source.job_info`) confirms that every
    query in those hours came from the job.
  - Figures are quoted from **quiet days** (no deploys, tests or runs by hand). Development days
    are reported apart.
- **dbt stays in the job, on the SQL warehouse.** Without it the prod marts refresh only by hand
  (PR #67). On Free Edition, which is serverless only, the dbt task needs a SQL warehouse.
- **The first saving to try is the warehouse's auto-stop, then merging the small Python tasks.**
  The auto-stop comes first because the warehouse is 52% of a run's cost for a minute of work,
  and the auto-stop is set to 10 minutes. Neither saving is measured yet. Free Edition's lowest
  auto-stop setting is still to verify.

## Consequences

- **The two costs are in different units and aren't added up.** A twin CI run is about 96
  runner minutes, $0 once the repo is public. A Databricks run is DBUs at list price. COST.md
  keeps them in separate columns.
- **Every claimed number can be repeated.** The queries are in the measurements file, and the
  CI timings come from named workflow runs.
- **A per-run figure is an estimate whenever runs share a warehouse cycle.** Runs within 10
  minutes of each other share one warehouse start and idle period. The monthly estimate
  ($31–62 at 1–2 runs a day) assumes each run pays its own, so it is an upper bound for bunched
  runs.
- **The dbt task made a run about three times dearer** ($1.04 against $0.30–0.39). That is the
  price of marts that refresh with the data, and the auto-stop change is how to bring it down.
- **The cost so far rests on one billed run with dbt.** COST.md says so. A week of quiet days
  would give a range.
- **Once the repo is public, the twin can run on every PR** (ADR 0019) at no runner cost. The
  Databricks side doesn't change.
- **At 10× the data, the two sides scale differently** (estimate, not measured). The twin
  rebuilds Silver and Gold in full, and its code server already uses 90% of its memory limit. On
  Databricks, Bronze loads only new files, and the fixed start-up of the Python tasks doesn't
  grow with the data.

## References

- [COST.md](../../COST.md)
- [Measurements, 2026-12](../results/measurements-2026-12.md)
- [ADR 0019: The whole twin in CI](0019-the-twin-in-ci.md)
- [ADR 0001: Start Bronze ingestion with a file arrival trigger](0001-file-arrival-trigger.md)
- [Billable usage system table](https://docs.databricks.com/aws/en/admin/system-tables/billing)
- [GitHub Actions billing](https://docs.github.com/en/billing/managing-billing-for-your-products/managing-billing-for-github-actions/about-billing-for-github-actions)
