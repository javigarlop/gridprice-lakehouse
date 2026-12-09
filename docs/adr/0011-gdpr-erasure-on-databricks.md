# 0011: GDPR erasure on Databricks: a triggered job that deletes, purges and verifies

- **Status:** Accepted
- **Date:** 2026-12-03 (Phase 4)

## Context

A customer can ask to be erased (GDPR Art. 17). PLAN.md §4 sets the steps: delete the vault row,
delete their rows downstream, `REORG … APPLY (PURGE)`, `VACUUM` after a documented retention
window, clean the landing files, write an audit row, then prove they can't be found.

Where one customer's data lives on Databricks (checked on dev, 2026-12-03):

| Where | Kind | What it allows |
|---|---|---|
| `pii.customer_vault` | Delta table, masked (ADR 0010) | `DELETE`, `REORG`, time travel |
| `bronze.customers` | Delta table (COPY INTO) | Same |
| `bronze.meters`, `bronze.readings` | Streaming tables, Change Data Feed on | `DELETE`, `REORG` and time travel all work |
| Silver (6) and Gold | Pipeline materialized views | **No `DELETE`** ("expects a table but … is a view"), **no time travel** (`UNSUPPORTED_FEATURE.TIME_TRAVEL`) |
| `marts.monthly_bill`, `marts_elementary.test_result_rows` | dbt tables | `DELETE` |
| Landing Volume | One Parquet file per day per dataset, each holding everyone | Rewrite only |

Readings carry a meter ID, not a customer ID; a customer who moved has more than one meter.

## Decisions

Made with the project owner on 2026-12-03:

- **Delete everything**, bills included. A real retailer must keep invoices for years (tax law;
  Art. 17(3)(b) allows it) and would keep bills tied to an ID whose vault row is gone; here, an
  erased person must be found nowhere, which a test can prove.
- **The source honours erasures.** The synthetic generator delivers all 2,000 customers every
  day, so it must stop delivering an erased one, as a CRM told about the erasure would
  (Art. 19). See "The source stops delivering" below.
- **A table update trigger** on `pii.erasure_requests` starts the job; an `INSERT` is the request
  (`make erasure-request`).

## Design

`gridprice-erasure-<env>` (`resources/erasure.job.yml`, `gridprice.jobs.erasure`):

1. **`erase`**: add the customers to `pii.erased_customers` *first*, so a vault refresh running
   at the same time skips them. Publish the whole erased list (below). Find every meter they had (Bronze, Silver and earlier audit rows).
   `DELETE` from the 6 tables written outside the pipeline; `REORG TABLE … APPLY (PURGE)` where
   rows were deleted, because a `DELETE` only writes a deletion vector and leaves the data in the
   files. Rewrite each landing file that holds them (`gridprice.erasure.landing`).
2. **`recompute`**: a pipeline update; the Silver and Gold MVs lose the person. Up to 3 retries,
   10 minutes apart, because the ingest job may be running an update.
3. **`verify`**: count their rows in all 13 tables and every landing file. All zero writes
   `verified`; anything left writes `failed` and fails the task. A request stays pending until
   verified, so the next run tries again.

`pii.erasure_audit` is append-only: one row per request and step, with the rows deleted or
found per location. It keeps the `customer_id`, the minimum needed to show the erasure was
done (Art. 5(2)). The auditor reads it through the grant on `pii` (ADR 0009).

### The source stops delivering

Every `erase` run, even with nothing pending, writes every ID in `pii.erased_customers` to
`/Volumes/<catalog>/landing/control/erased_customers.txt`. The `control` Volume is outside
`raw/`, so writing to it starts no ingest run; on prod, `gridprice-ci` may only read it.

`infra/databricks/deliver-synthetic.sh` is the one delivery path, used by the Generate synthetic
data workflow (prod) and `make upload-synthetic-dev`. It downloads the list (a missing file means
no one was erased; any other error stops the delivery), runs the generator with `--erased`, and
generates into a fresh folder, so a local `landing/` with older files can't be uploaded. The
generator removes the erased customers, every meter they had and its readings *after*
generating the day, so everyone else's data is byte-for-byte what it would have been (unit test).

## Verified (2026-12-03, dev)

`C000002` (ES, one meter `ES-000002-0`), run `107918147926333`, started by the trigger
(`TABLE`); one run handled both requests for the customer (see the first finding).

| Location | `erase` deleted | `verify` found |
|---|---|---|
| `pii.customer_vault` | 1 | 0 |
| `bronze.customers` / landing customers files | 31 / 31 (one snapshot a day) | 0 / 0 |
| `bronze.meters` / landing meters files | 31 / 31 | 0 / 0 |
| `bronze.readings` / landing readings files | 2,991 / 2,991 | 0 / 0 |
| `marts.monthly_bill` | 2 | 0 |
| Elementary samples | 0 | 0 |
| Silver ×6, Gold (recomputed) | — | 0 each |

Silver readings went from 5,948,969 to 5,945,995 (−2,974: the 2,991 Bronze rows minus
duplicates and quarantined rows), and Gold still equals Silver. The vault's history ends
`MERGE`, `DELETE`, `REORG`.

| Step | Duration |
|---|---|
| Request → run start (trigger) | 1 min 55 s |
| `erase` | 121 s |
| `recompute` (pipeline update, first attempt) | 142 s |
| `verify` | 57 s |
| **Request → `verified`** | **7.2 min** |

**A new delivery after the erasure** (`make upload-synthetic-dev DAYS=1`, 2026-12-03, a new
day): the published list held `C000002`; the delivered files had 1,999 customers and no row for
them in customers, meters or readings. The ingest run it started (`FILE_ARRIVAL`, all tasks
succeeded) loaded 1,999 customers for 12-03 into Bronze, Silver has 1,999 current customers, Gold
reaches 12-02, and `C000002` has 0 rows in Bronze, the vault, Silver and Gold.

**Not finished yet:** `bronze.readings VERSION AS OF 2` still returns the 2,991 readings. Time
travel reaches the person until `VACUUM`, which is the second step below.

## Verified (2026-12-04, prod)

The same customer, `C000002`, on prod (deployed from `main` at `73eab37`, job created
2026-12-03 20:17 UTC, so well past the first finding's window). Request at 10:52:07 UTC
(`make erasure-request ENV=prod CUSTOMER=C000002`), run `693012837794518`, started by the
trigger.

| Location | `erase` deleted | `verify` found |
|---|---|---|
| `pii.customer_vault` | 1 | 0 |
| `bronze.customers` / landing customers files | 34 / 34 | 0 / 0 |
| `bronze.meters` / landing meters files | 34 / 34 | 0 / 0 |
| `bronze.readings` / landing readings files | 3,281 / 3,281 | 0 / 0 |
| `marts.monthly_bill` | 3 | 0 |
| Elementary samples | 0 | 0 |
| Silver ×6, Gold (recomputed) | — | 0 each |

After the run the vault holds 1,999 customers, `pii.erased_customers` holds `C000002`, and the
published `landing/control/erased_customers.txt` lists them, so the next prod delivery leaves
them out. Gold still equals Silver readings (6,520,129).

| Step | Duration |
|---|---|
| Request → run start (trigger) | 1 min 28 s |
| `erase` | 127 s |
| `recompute` (pipeline update) | 152 s |
| `verify` | 55 s |
| **Request → `verified`** | **7.0 min** |

A manual run of the job on 2026-12-03 (`ONE_TIME`, no request pending) erased nothing and wrote
no audit row, as intended.

## Findings

- **A change right after the job is created can be missed.** The first request was committed
  15 s after `bundle deploy` created the job (job 20:02:32, insert 20:02:47) and started no run;
  a second request 3.5 minutes later started one within 2 minutes. Probably the trigger's first
  check took the table as it was as its starting point (not documented). Since a request stays
  pending until verified, the run handled both. After a first deploy, wait a few minutes before
  the first request.
- **A table update trigger needs its table first.** `bundle deploy` failed with `The table
  'gridprice_dev.pii.erasure_requests' does not exist. Please create a table in Unity Catalog and
  grant SELECT privilege to <owner>` (400). `make erasure-tables ENV=…` creates both tables once,
  before the job's first deploy; the ingest job's governance task runs the same SQL on every run,
  so a dropped table comes back.
- Landing files are rewritten on local disk and copied over the original: Auto Loader has no
  file filter here, so a temporary file in the Volume would be loaded. An overwrite doesn't start
  the ingest job and isn't reloaded (ADR 0001; `cloudFiles.allowOverwrites` is off; COPY INTO
  skips loaded paths).

## Consequences

- **Erasure finishes in two steps.** Right away, the person is gone from every current table and
  file. Their data stays in old table versions (time travel, Change Data Feed files, the MVs'
  backing tables) until `VACUUM` removes files older than the retention window, 7 days by
  default; predictive optimization runs `VACUUM` on its own. That is well inside GDPR's one month.
  A follow-up checks that time travel can no longer reach them, and measures that duration too.
  **Update (2026-12-09):** predictive optimization had run no `VACUUM` after 6 days, so the
  ingest job now runs it once the window has passed ([ADR 0016](0016-vacuum-after-erasure.md)).
- The delivery honours erasures from the next run after `erase`. A delivery already running when
  the list changes can still bring the person back; `verify` then fails and the next request
  run cleans up again.
- Query history keeps the erasure job's SQL, which names the customer and meter IDs. Without the
  vault row, those IDs no longer point to a person.
- The twin needs its own erasure flow (Dagster); it comes later.

## References

- [Table update triggers](https://docs.databricks.com/aws/en/jobs/trigger-table-update)
- [REORG TABLE](https://docs.databricks.com/aws/en/sql/language-manual/delta-reorg-table)
- [GDPR and CCPA compliance with Delta Lake](https://docs.databricks.com/aws/en/security/privacy/gdpr-delta)
- [ADR 0010: column masks on the vault](0010-column-masks-on-the-vault.md)
