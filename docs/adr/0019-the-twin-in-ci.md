# 0019: The whole twin in CI, and bundle validation without deploys

- **Status:** Accepted
- **Date:** 2026-12-09 (Phase 5)

## Context

PLAN.md Phase 5 asks for GitHub Actions to run the whole twin pipeline on the runner, with
ruff, mypy, pytest, `dbt build`, the contract tests, the Presidio scan and the erasure
end-to-end test. It also asks for `databricks bundle validate` on every PR and a deploy to dev
on merge.

Until now, CI ran lint, types, the unit tests, the PII scan of one generated day and a security
audit. Everything that needs the twin ran only on the laptop (`make test-twin`,
`make test-twin-roles`, `make contracts-twin`), when someone remembered.

Facts that shaped the decision, checked on 2026-12-09:

- **Runner minutes.** The repo is private, so Actions minutes are counted (2,000 a month on
  GitHub Free). December had used about 145 by the 9th. On the laptop, the pipeline alone took
  28 min (run `1bfef005`), and the erasure's rebuild 11 min more (ADR 0013).
- **Prices need a token.** The twin's prices come from ENTSO-E, which needs `ENTSOE_API_KEY`.
- **Deploying as the service principal would duplicate dev.** The dev target's bundle files live
  under the deployer's own workspace folder. A deploy by `gridprice-ci` would create a second copy
  of the dev jobs and pipelines, and those pipelines would try to write the tables that the
  owner's pipelines already own.

## Decision

Made with the project owner on 2026-12-09.

- **A `Twin` workflow** (`.github/workflows/twin.yml`) runs the twin from `infra/compose` on a
  fresh runner:
  1. ten delivery days of synthetic data (2,000 customers), then one more day: the first load
     and the daily run;
  2. the contracts (`make contracts-twin`), the Spark unit tests and the role tests;
  3. a GDPR erasure: request, rebuild, verify;
  4. the re-delivery test.

  It runs **weekly (Sundays 02:00 UTC), on a PR only with the label `twin`, and by hand**
  (`workflow_dispatch`). Lint, unit tests and the PII scan still run on every PR in `CI`.
  - Not on every push to `main`, nor nightly: at about an hour a run, nightly alone is about
    1,800 minutes a month, and each merge adds an hour (8 PRs were merged on 2026-12-09).
- **The twin's own sensors start the runs**, as on the laptop. CI only delivers files
  (`make twin-deliver`) or a request (`make twin-erasure-request`). `gridprice.twin_runs` waits
  through Dagster's GraphQL API until every run of a job created since the delivery is finished.
  It fails on a run that didn't succeed, or on a failed asset check of severity ERROR: dbt's tests
  and the SLO checks. WARN checks are printed only, such as `prices_availability` on the twin
  (ADR 0017) and the known price gaps.
- **Synthetic prices** (`gridprice.ingestion.synthetic.prices`, `entsoe --synthetic`,
  `make fetch-prices SYNTHETIC=1`): a stand-in for `entsoe-py`'s client.
  - It goes through the same `run` and `to_frame`, so the files and their checks are the real ones.
  - The prices are 15-minute values with a daily shape, seeded per zone and day.
  - CI needs no secret for the twin, and the ENTSO-E API isn't called on every run.
- **Ten days, so the SLO checks are meaningful.** Completeness looks at UTC days 10 to 4 days ago
  (ADR 0017). With fewer days, the checks would fail on missing history, not on a bug.
- **No lineage in CI.** `TWIN_OPENLINEAGE_URL` is empty, so `with-uc-token.sh` adds no listener
  and the pipeline sends no declared events (ADR 0018). The laptop default is unchanged.
- **Databricks: validate, don't deploy.** A `bundle` job in `CI` runs
  `databricks bundle validate --strict` for dev and prod on every PR, as `gridprice-ci`. Deploys
  stay manual (`make deploy-dev`, `make deploy-prod`), as the owner. Deploy-on-merge is dropped
  for the reason above.
  - Making the service principal own dev would fix that. But then the owner couldn't deploy dev
    from a branch any more, and on Free Edition that is how a change is tried on Databricks
    before it is merged.

## Consequences

- A change that breaks the twin is caught by the next Sunday, not on its PR, unless the PR
  carries the `twin` label. Label PRs that touch `pipelines/`, `orchestration/`, `dbt/` or
  `infra/compose/`.
- A private repo's standard runner is smaller than a public one's (the workflow prints its CPUs
  and memory), but it still has more than the laptop's Docker (3.8 GB). The containers keep their
  memory limits, so the twin fits the same way it does on the laptop. A run that needs more than
  a limit still fails as it would locally.
- **Only the sensors start runs in CI.** The workflow stops the twin's two schedules (hourly SLOs,
  daily delivery) once the twin is up. In the first run (`48320394735`), the hourly SLO schedule
  fired at 14:15 on the still-empty catalog, a minute after the delivery. Its failed run was taken
  for the one the pipeline's sensor starts. The pipeline itself passed: ten days in 16.7 min,
  every dbt test passing.
- **The SLOs are judged after the daily run, not the first load.** The ten days end yesterday, so
  after the first load `readings_latency` fails by design: 40.1 h in run `48326186694`, where
  completeness passed. The workflow waits for that `slo_job` with `--ignore-checks` (a failed run
  still fails), and the daily run's checks count.
- **The re-delivery test runs in a job of its own, in parallel.** In run `48334741824` every
  other step passed in 87 min: twin up 4.3, first load 19.8 (pipeline 16.8), daily run 21.4
  (pipeline 18.5, SLOs all passing), contracts 2.8, Spark tests 1.8, role tests 6.3, erasure 30.3.
  Then the re-delivery test hit the job's 120 min limit 33 min in (about 16 min on the laptop).
  The runner is about twice as slow as the laptop. The test uses its own catalog and data, so it
  needs nothing from the main job.
- **One day costs about as much as ten.** Bronze's streaming tables read only new files, but
  Silver and Gold are materialized views, which open-source `spark-pipelines` rebuilds in full on
  every run, and dbt's marts are tables. So the twin's run time grows with the whole history, not
  with the delivery.
- A run is about 130 runner minutes (two jobs), so the weekly run is about 560 minutes a month,
  plus the labelled PRs, next to the other workflows' roughly 500. Once the repo is public (Phase 6), standard runners are free, and the
  twin should run on every PR.
- Validation as `gridprice-ci` needs that principal to read the other service principals (the
  bundle's `lookup` variables). The first PR run shows whether it can.
- Phase 5's measurements (runtime, peak memory, rows, erasure time) will come from this workflow's
  runs, so they are repeatable and in the open.

## References

- [ADR 0013: GDPR erasure on the twin](0013-gdpr-erasure-on-the-twin.md)
- [ADR 0017: SLOs in contracts, checked by Dagster](0017-slos-in-contracts-checked-by-dagster.md)
- [ADR 0018: OpenLineage and Marquez on the twin](0018-openlineage-and-marquez-on-the-twin.md)
- [GitHub Actions billing](https://docs.github.com/en/billing/managing-billing-for-your-products/managing-billing-for-github-actions/about-billing-for-github-actions)
