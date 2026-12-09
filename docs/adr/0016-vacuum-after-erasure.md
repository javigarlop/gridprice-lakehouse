# 0016: VACUUM after erasure, once the 7-day retention window has passed

- **Status:** Accepted
- **Date:** 2026-12-09 (Phase 4)

## Context

The erasure job deletes a person's rows and purges them from the current files with
`REORG TABLE … APPLY (PURGE)` (ADR 0011). The files from before the purge stay in the table's
history until `VACUUM` deletes them. ADR 0011 left that to predictive optimization: "predictive
optimization runs `VACUUM` on its own". The first `governance-auditor` run (2026-12-08) flagged
it as a gap: nothing showed it happens.

Checked on dev, 2026-12-09:

- **Time travel still reaches the person.** `bronze.readings VERSION AS OF 3` (before the
  `DELETE` at version 4, 2026-12-03 20:09 UTC) returned C000002's 2,991 readings, 5.5 days after
  the erasure.
- **No `VACUUM` ever ran.** `DESCRIBE HISTORY` has `DELETE` and `REORG`, no `VACUUM`;
  `system.storage.predictive_optimization_operations_history` lists only `ANALYZE` for
  `gridprice_dev`.
- **Databricks refuses time travel past the retention window.** `VERSION AS OF 2` (2026-11-30)
  failed with `DELTA_UNSUPPORTED_TIME_TRAVEL_BEYOND_DELETED_FILE_RETENTION_DURATION (168 HOURS)`.
  That guard blocks the query, but the files stay in storage until a `VACUUM`.
- **Which tables accept `VACUUM`** (`VACUUM … DRY RUN`, which deletes nothing): all six the
  erasure deletes from, the pipeline's streaming tables `bronze.meters` and `bronze.readings`
  included. Silver and Gold materialized views refuse it (`EXPECT_TABLE_NOT_VIEW`), as they
  refuse `DELETE` and time travel.

## Options

- **A. Keep the 7-day retention and run `VACUUM` once it has passed.** Time travel keeps working
  for recovery and debugging, and the person is gone from every file 7 to 8 days after the
  request. GDPR asks for "without undue delay", at most one month.
- **B. Shorten `delta.deletedFileRetentionDuration` to 1 day on the PII tables** and run `VACUUM`
  in the erasure job. Gone in about a day, but little time travel is left, and a slow streaming
  reader can lose files it still needs. The streaming tables' properties belong to the pipeline.
- **C. Rely on predictive optimization** and only record when the old files are gone. Nothing
  shows that it runs `VACUUM` on these tables.

## Decision

**A**, chosen with the project owner on 2026-12-09.

- **A third erasure step, `vacuum`** (`gridprice.erasure.flow.vacuum`,
  `gridprice.jobs.erasure --step vacuum`):
  - it picks the requests that are `verified`, not yet `vacuumed`, and whose last `erased` audit
    row is at least `RETENTION_HOURS` (168, Databricks' default) old;
  - for each of the 6 tables the erasure deletes from, it runs `VACUUM` with the table's own
    retention, reads the files deleted from the `VACUUM END` row in `DESCRIBE HISTORY`, then
    checks that `VACUUM … DRY RUN` lists no file left past the window;
  - then it writes a `vacuumed` audit row whose `row_counts` holds the files deleted per table.
    If a file is left, it raises and writes nothing, so the next run tries again.
- **Why the wait is enough:** `REORG` runs before the `erased` audit row is written, so every
  file that held the person was removed from the table no later than `erased_at`. Seven days
  later, `VACUUM` deletes all of them. Files written after the purge never held the person.
- **It runs in the ingest job,** as the task `erasure_vacuum`, with no dependencies. The ingest
  job runs at least daily, and the erasure job's only trigger is a new request. On most runs it
  finds nothing and runs one query.
- **Only on Databricks.** UC OSS refuses `VACUUM`; the twin rebuilds its tables instead
  (ADR 0013).

## Consequences

- An erasure now has three timestamps in `pii.erasure_audit`: `erased` (minutes),
  `verified` (minutes), `vacuumed` (7 to 8 days). `make erasure-audit` shows each, measured from
  the request.
- Until `vacuumed`, someone with `SELECT` on Bronze can read the person through time travel.
  Only the engineer and the owner have it. The other roles have no grant on Bronze, and see the
  vault masked or not at all.
- **The vault and the bill can't be time-travelled at all** (checked on prod, 2026-12-09). They
  have a row filter (ADR 0014), and the vault also has column masks (ADR 0010). Databricks refuses
  `VERSION AS OF` on such a table, even for the owner:
  `ROW_LEVEL_SECURITY_COLUMN_MASK_FEATURE_NOT_SUPPORTED.TIME_TRAVEL`. So until `vacuumed`, the old
  files there are in storage but out of reach of SQL; the exposure is the Bronze tables only.
  `DESCRIBE HISTORY` and `VACUUM … DRY RUN` still work on both, so the `vacuum` step isn't
  affected. The cost: a bad write to the vault or the bill can't be undone with time travel
  (`RESTORE` is likely refused too; not tried). Both can be rebuilt instead: the vault from Bronze
  by `pii_vault` (as after the dev incident of 2026-12-03), the bill by dbt.
- `VACUUM` also deletes the Change Data Feed files of `bronze.meters` and `bronze.readings`, which
  hold the deleted rows as `delete` changes.
- **Silver and Gold:** the materialized views keep old files in storage that the pipeline owns.
  They can't be read with time travel, and we can't `VACUUM` them; the pipeline's own maintenance
  removes them. This is the one place where the physical deletion isn't ours to check.
- **First real runs:** dev C000002 is eligible from 2026-12-10 20:10 UTC, prod C000002 from
  2026-12-11 10:55 UTC, dev C000003 from 2026-12-15 18:18 UTC.

## References

- [VACUUM](https://docs.databricks.com/aws/en/sql/language-manual/delta-vacuum)
- [GDPR and CCPA compliance with Delta Lake](https://docs.databricks.com/aws/en/security/privacy/gdpr-delta)
- [ADR 0011: GDPR erasure on Databricks](0011-gdpr-erasure-on-databricks.md)
- [ADR 0013: GDPR erasure on the twin](0013-gdpr-erasure-on-the-twin.md)
