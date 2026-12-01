# 0007: SCD2 from daily snapshots in Silver, with window functions

- **Status:** Accepted
- **Date:** 2026-12-01 (Phase 2)
- **Supersedes:** the SCD2 decision in [ADR 0003](0003-auto-cdc-on-the-twin.md)

## Context

Tariffs, customers and meters land as **full daily snapshots** (`<date>.parquet`, one file a
day each), and Bronze keeps every row of every snapshot ([ADR 0006](0006-copy-into-for-customers.md)).
By 2026-11-30, Bronze held 31 delivery days (2026-10-30 to 2026-11-29 on the twin).

Gold computes cost per customer per 15-minute MTU, so for every MTU it needs the customer's
tariff, the tariff's price and the meter in use **on that day**. The generator changes all three
over time: about 40% of tariffs get a price revision on the 1st of each month, customers switch
tariffs (0.1% a day) and move (0.05% a day; a move means a new meter).

[ADR 0003](0003-auto-cdc-on-the-twin.md) ruled out AUTO CDC on the twin and chose dbt snapshots
for the tariff dimension in Phase 3.

## Options

- **dbt snapshots (ADR 0003).** A snapshot compares the source with the snapshot table **each time
  it runs** and records changes from then on. Run in Phase 3 over a source that is already a
  daily snapshot, it sees only the current state: the 31 days already in Bronze become one
  version per entity, and every rebuild of the snapshot table loses its history for good.
- **AUTO CDC `FROM SNAPSHOT` on Databricks.** Built for exactly this input, but the twin has no
  AUTO CDC at all (ADR 0003), so it would mean two implementations.
- **A Delta `MERGE` that closes and opens versions.** Same code on both targets, but stateful:
  a late or corrected snapshot means replaying from that day, and the result depends on run order.
- **Rebuild the history from every Bronze snapshot on each update** ("gaps and islands" with
  window functions), as a Silver materialized view. Stateless and deterministic: same Bronze, same
  history, whatever was loaded when.

## Decision

**SCD2 in Silver, rebuilt from Bronze each update**, in `gridprice.silver.snapshots`, as
materialized views like the other Silver tables:

1. **One row per entity and snapshot date** (the newest load, if a day was delivered twice).
2. **Rules** (`rules/silver.yml`) on each snapshot row; rejected rows go to `<dataset>_quarantine`
   and are left out of the history, so a bad snapshot between two good ones doesn't start a
   version.
3. **Versions:** per entity, ordered by snapshot date, a version starts when the tracked columns
   differ from the previous snapshot (compared as JSON, so NULL to a value is a change). A
   change and its reversal (A, B, A) are three versions.
4. **Validity:** `valid_from` comes from a business date in the data, not the snapshot date (a
   snapshot shows a change a day after it took effect, at the earliest); `valid_to` is the next
   version's `valid_from` (exclusive); `is_current` means the last version and the entity is in
   the newest snapshot (otherwise it was deleted at the source).

Per table:

| Table | History | `valid_from` |
|---|---|---|
| `silver.tariffs` | SCD2 on type, name and prices | `price_valid_from`: exact |
| `silver.customers` | SCD2 on tariff, zone, country and contract start; **no PII** | later versions: `last_changed_on`, the day the change took effect. First version: `contract_start_date` (see below) |
| `silver.meters` | none: the latest snapshot per meter | not needed: `installed_on` to `removed_on` (exclusive) is the meter's lifetime, and a meter's customer and zone never change |

**The first customer version is an assumption.** Changes before a customer's first snapshot are
invisible, so the first tariff Silver sees is taken to hold since the contract started.
`last_changed_on` would be no better: a move after an earlier switch also sets it, which would
leave a gap with no tariff. Only the period before the first snapshot is affected.

**No PII in Silver** (decided the same day): customers pass through an allowlist of columns
(`gridprice.silver.customers.ATTRIBUTES`), not a denylist, before the rules run, so the
quarantine holds no PII either. Names, contact details, date of birth, address and IBAN stay in
Bronze until the vault (PLAN.md Phase 4).

The ingest job now runs `bronze_customers` (COPY INTO) **before** the pipeline task, with
`run_if: ALL_DONE`, so Silver customers and meters see the same day's snapshot, and a failed
COPY INTO still doesn't stop the pipeline.

## Results

On the twin, 2026-12-01 (`make twin-pipeline`, 31 delivery days):

| Table | Rows | Notes |
|---|---|---|
| `silver.tariffs` | 12 versions of 9 tariffs | 3 price revisions on 2026-11-01, seen between snapshots. 4 tariffs' first version starts 2026-10-01: revised before the first snapshot, and `price_valid_from` says so, so there's no guess as for customers |
| `silver.customers` | 2,071 versions of 2,000 customers | 71 tariff switches; 2,000 current; no `valid_to <= valid_from` |
| `silver.meters` | 2,064 meters | 2,000 installed; 64 removed by moves |
| quarantines | 0 rows each | expected: the generator injects no bad rows into these datasets |

11 chispa tests (`tests/spark/test_silver_snapshots.py`) cover redelivered snapshots, unchanged
runs, revisions, change and reversal, a quarantined snapshot in the middle, deleted entities,
the PII allowlist, the first-version assumption, a move that isn't a version, and every new
rule.

**Finding on the twin:** open-source `spark-pipelines` 4.2 resolves a `DataFrame.drop()` while it
registers a flow, before the datasets the flow reads exist, and fails with
`TABLE_OR_VIEW_NOT_FOUND`. A minimal pipeline (one materialized view, one `drop()` over it)
reproduces it. Readings and prices had worked only because their Bronze tables already
existed; a fresh twin would have failed on its first run. Silver code uses
`gridprice.silver.without` (`SELECT * EXCEPT (...)`) instead, which is resolved with the rest of
the query and is also Databricks SQL.

Databricks dev: the first run (2026-12-01) failed before reaching these tables, on
`silver.prices` from PR #20: `DELTA_FEATURES_REQUIRE_MANUAL_ENABLEMENT` for `timestampNtz`.
Its `TIMESTAMP_NTZ` columns need that Delta table feature, which open-source Delta adds on its
own and Databricks doesn't for an existing table. The three price datasets now set
`delta.feature.timestampNtz = supported` in their table properties.

Databricks dev, after the fix (2026-12-01):

| Update | Result |
|---|---|
| `292b8383` (job run, first with the new tables) | `COMPLETED`, but **`silver.meters` 0 rows**: it ran at 08:50:00–05, before its input `meters_checked` (2,064 rows at 08:50:13), although the pipeline's flow definitions list `meters_checked` as its input. The new tariffs, customers and meters quarantines also ran early (0 rows each; correct only because there are no bad rows). `silver.tariffs` 12 and `silver.customers` 2,071 waited and were right. |
| `6cc1f48b` (pipeline update, no full refresh) | `COMPLETED`; every Silver flow after its input. `silver.tariffs` 12 (9 current), `silver.customers` 2,071 (2,000 current), `silver.meters` 2,064 (2,000 installed), the same as the twin. `silver.prices` has `delta.feature.timestampNtz = supported`. |

**Finding (Lakeflow, first run):** every flow that ran early is a new materialized view that
only filters and selects from a private materialized view created in the same update; new ones
with window functions (`silver.tariffs`, `silver.customers`) and existing ones with the same
shape (`silver.readings`, `silver.prices`) waited. Cause not confirmed. **Workaround:** after the
first deploy of a new Silver table, run a second pipeline update and check its row count.

## Consequences

- Phase 3 has no tariff snapshot to build: Gold joins `silver.tariffs` and `silver.customers` on
  `valid_from <= day < coalesce(valid_to, …)`, and meters on their lifetime.
- Each update recomputes the history from every snapshot. That is about 2,000 customer rows a
  day, so 730,000 after a year, small enough to recompute. If it grows by orders of magnitude,
  keep a compacted history and only process new snapshots.
- `is_current` uses a window over the whole table (one partition), for the same reason as the
  `drop()` finding: an aggregate cross-joined back reads the dataset twice in one query. Fine at
  this size.
- **Prod's first deploy needs a second pipeline update** (the first-run finding above); check
  `silver.meters` and the quarantines afterwards.
- Readings' `meter_known` and spike rules still read the latest Bronze meter snapshot, not
  `silver.meters`; unchanged in this step.
- AUTO CDC SCD2 still isn't used anywhere in the project, so exam practice for it has to come from
  the Databricks Academy courses (as in ADR 0003).

## References

- [ADR 0003: no AUTO CDC on the twin](0003-auto-cdc-on-the-twin.md)
- [ADR 0006: COPY INTO for customers](0006-copy-into-for-customers.md)
- [dbt snapshots](https://docs.getdbt.com/docs/build/snapshots)
- [AUTO CDC from snapshots (Databricks)](https://docs.databricks.com/aws/en/ldp/cdc)
- [`SELECT * EXCEPT` (Databricks SQL)](https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-qry-select.html)
