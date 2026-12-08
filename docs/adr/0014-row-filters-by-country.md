# 0014: Row filters by country on Databricks, and a table per country on the twin

- **Status:** Accepted
- **Date:** 2026-12-07 (Phase 4)

## Context

PLAN.md Phase 4 asks for native row filters on Databricks next to the column masks (ADR 0010).
The exit gate has the `governance-auditor` check them. Until now no role was limited by country:

- the analyst read every bill;
- the twin's per-country masked tables (`customers_masked_es`, `_nl`, `_de`) existed, but the
  analyst read all of them.

A row filter needs a principal that sees only some rows. Free Edition has no account groups, so
a role is a service principal (ADR 0009).

## Decision

Made with the project owner on 2026-12-07.

- **A fourth role, `gridprice-analyst-es`:** an analyst of Spain's customers only. `make roles`
  creates it; it gets the same `USE_SCHEMA, SELECT` on `marts` as the analyst (bundle). The
  analyst, the engineer and the auditor keep seeing every country, so the filter can be
  compared with an analyst it doesn't limit.
- **`governance.country_access`** (principal, country, `*` for every country) is written by the
  ingest job's governance task on every run, with `MERGE … WHEN NOT MATCHED BY SOURCE THEN DELETE`
  like `governance.role_members`. It lists the engineer, the analyst, the auditor and the
  task's own identity (`current_user()`) with `*`, and the ES analyst with `ES`.
- **Default deny:** `governance.filter_by_country(row_country)` is true only when the caller has
  a row for `*` or for that country. A caller missing from the table sees no rows, the same rule
  as the masks (an unlisted caller sees masked values). A NULL country is seen only by `*`
  principals. The function runs with its owner's rights, so callers need no grant on
  `country_access`.
- **Filtered tables, both on `country_code`:**
  - `pii.customer_vault`: `ALTER TABLE … SET ROW FILTER` in `governance/databricks/row_filters.sql`,
    applied by the governance task.
  - `marts.monthly_bill`: it gains `country_code`, taken from `silver.customers` (customers move
    only within their country, so it is one value per customer). dbt-databricks 1.13 sets the
    filter in the `CREATE` statement (`row_filter` config), so a rebuilt bill is never
    readable unfiltered between the `CREATE` and an `ALTER`. The config is Databricks-only; the
    twin builds the same model without it.
- **The job identity must be `*`:** `pii_vault`'s `MERGE` and the erasure job's `DELETE` read the
  vault through the filter. A job that saw fewer rows would insert customers it couldn't see as
  new rows (the same trap as the masks, ADR 0010). dbt's tests and `make contracts-dev` run as the
  same user.
- **The twin:** UC OSS has no row filters (ADR 0004), so the counterpart is a table per country.
  `analyst_es@gridprice.test` gets `USE SCHEMA` on `marts` and `SELECT` on
  `marts.customers_masked_es` only (`governance/oss/grants.yml`).

## Verified

Twin, 2026-12-07:

- `make dbt-twin`: PASS=33 WARN=1 (the known price gaps). That includes `not_null` and
  `accepted_values` on the bill's new `country_code`.
- `make twin-grants` created `analyst_es` and granted it `customers_masked_es` only.
- `make test-twin-roles`: 35 passed. The ES analyst reads `customers_masked_es` and is refused
  the bill, the all-country `customers_masked`, Gold, Silver, the vault and the erasure tables.

Databricks dev, 2026-12-08 (deployed from `phase4/row-filters`):

- `make roles` created `gridprice-analyst-es`. Ingest run `189365317569257` (`--only
  pii_vault,governance`) applied `row_filters.sql`: `country_access` holds 4 `*` principals and
  1 `ES`. `information_schema.row_filters` lists `filter_by_country` on `country_code` for
  `pii.customer_vault` and `marts.monthly_bill` (set by dbt).
- Run `344590009411270` (`--only pii_vault`) ran the vault's `MERGE` through the filter:
  0 rows inserted, updated or deleted, so the job identity sees every country.
- The bill by role: the ES analyst reads ES 2,397 rows only. The analyst reads DE 1,800,
  ES 2,397, NL 1,800. The engineer and the owner read 5,997, and no row has a NULL country.
- The vault: the ES analyst is refused (`INSUFFICIENT_PERMISSIONS`, no `USE SCHEMA` on `pii`).
  The auditor reads all 1,999 rows (DE 600, ES 799, NL 600), still masked.
- `make dbt-dev CMD="test -s monthly_bill"`: PASS=8. `make contracts-dev` on
  `marts_monthly_bill.odcs.yaml`: 47 checks passed.

Databricks prod, 2026-12-08 (PR #44 merged):

- Ingest run `635528667409` (`--only pii_vault,governance`) applied `row_filters.sql`:
  `country_access` holds 4 `*` principals and 1 `ES`. `make dbt-prod` rebuilt the bill with its
  filter: PASS=50 WARN=1 (the Gold source-freshness anomaly, unrelated). Both tables are listed
  in `information_schema.row_filters`.
- The bill by role: the ES analyst reads ES 2,397 rows only; the analyst and the engineer read
  DE 1,800, ES 2,397, NL 1,800.
- The vault: the ES analyst is refused (`INSUFFICIENT_PERMISSIONS`); the auditor reads all 1,999
  rows (DE 600, ES 799, NL 600), still masked.
- The vault's `MERGE` through the filter: ingest run `1025885581350163` (2026-12-08 18:57 UTC),
  the first under it, inserted 0 rows and updated 1 (vault version 17). The vault still has
  1,999 rows and 1,999 distinct customers, so the job sees every country.

## Consequences

- **The filter depends on the governance task.** The function has to exist before dbt builds the
  bill: on a new environment, run the ingest job's `governance` task before `make dbt-<env>`.
- **Adding a principal means editing `row_filters.sql`** and passing its ID to the governance
  task, as with the masks; an unlisted principal sees nothing.
- **dbt's tests and the contract tests run through the filter.** They see every row only because
  the user who runs them is the job's identity, listed with `*`. A CI identity that runs dbt
  later must be listed too.
- **Per-country tables on the twin don't scale** to many countries or many scoped roles; the row
  filter does. That difference belongs in the Phase 6 ADR comparing the two catalogs.
