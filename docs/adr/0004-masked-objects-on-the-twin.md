# 0004: Masked objects on the twin are tables, not views

- **Status:** Accepted
- **Date:** 2026-11-29 (Phase 1, spike 3)

## Context

Phase 4 gives the `analyst` role masked and per-country objects only: partial IBANs, no names.
Unity Catalog OSS has no column masks, row filters or tags (PLAN.md §4), so on the twin dbt
builds `*_masked` objects, and grants decide who reads what. That only protects anything if the
analyst can read a masked object **without** SELECT on the table under it. On Databricks, a
view does this: it runs with its owner's rights. The spike asked whether a UC OSS 0.7.0 view
behaves the same way.

## Options

- **Masked views.** Always current, no storage, no refresh. Only useful if a view grant works
  without a grant on its base table.
- **Masked tables**, materialized by dbt and granted on their own. Works whatever views do, but
  the copies use storage and are only as fresh as the last `dbt build`.

## Spike results

`spikes/view_grants/` (`make spike-view-grants`), run on 2026-11-29 against a separate UC OSS
0.7.0 server with `server.authorization=enable` (`uc-auth`), so the main twin stays open.

Set up as admin:
- a base table `crm.customers` (name, IBAN);
- a view `crm.customers_masked` and a table `crm.customers_masked_tbl`, both with
  `concat('**** ', right(iban, 4))`;
- a user `analyst@gridprice.test`, granted `USE CATALOG`, `USE SCHEMA`, and `SELECT` on the two
  masked objects only.

The analyst's access token is signed by `Mint.java` with the server's own key and claims (`iss`
`internal`, `sub` the email, `type` `ACCESS`), as UC's token exchange would issue it. There's no
identity provider locally; the grants being tested don't depend on how the token was obtained.

| Check, as analyst | Result |
|---|---|
| REST: get the base table | Denied (HTTP 403), as designed |
| REST: get the masked view | Allowed (HTTP 200) |
| **Spark: `SELECT` from the masked view** | **Denied:** `Failed to load table gridprice_twin.crm.customers (HTTP 403)`. The refusal is for the *base table* |
| Spark: `SELECT` from the base table | Denied (HTTP 403), as designed |
| Spark: `SELECT` from the masked table | Allowed: `(1, '**** 1332'), (2, '**** 4300')` |
| Spark: the view again, after also granting `SELECT` on the base table | Allowed. So the base table grant was the only block |
| Spark: read the base table's Delta files by path | Allowed (2 rows), without any grant |

**Why the view fails:** UC OSS stores a view as SQL text. Spark fetches that text, which the
analyst may do, then expands it on the client and loads each table in it **as the analyst**.
A UC OSS view runs with the caller's rights, so it can't show a caller anything they couldn't
already read. Databricks resolves views with the owner's rights inside its own trusted runtime;
UC OSS has no such step.

**Why reading by path works:** UC OSS enforces grants on its API, that is on table names. The
twin's tables are local files (`file://`), so any process that can see `.twin/warehouse/` reads
them directly. With cloud storage, UC would vend short-lived storage credentials scoped to the
caller's grants; on local disk there are no credentials to withhold.

## Decision

- **On the twin, masked and per-country objects are tables**, materialized by dbt and granted
  to `analyst` on their own. This is the fallback PLAN.md §4 already names.
- **On Databricks, they can be views** (or native column masks and row filters). Same dbt
  models, with `materialized` set per target.

## Consequences

- The twin's masked tables are as fresh as the last `dbt build`, and they need erasing too: the
  GDPR erasure job (Phase 4) must delete from every masked table, not only from Silver and Gold.
- **The twin proves role isolation at the catalog level, not at the storage level.** README, CV
  and `governance-auditor` claims about the twin must say that. Storage-level isolation is shown
  on Databricks only.
- Phase 4 turns on `server.authorization=enable` for the main twin. Every client then needs a
  token: Spark (`spark.sql.catalog.gridprice_twin.token`), the pipelines, Dagster. Users need a
  way to get tokens, either `Mint.java` for local test users or a real identity provider.
- Rerun `make spike-view-grants` after a UC OSS upgrade: if the first Spark view check turns
  "allowed", views become an option on the twin.

## References

- [Unity Catalog OSS: authorization](https://docs.unitycatalog.io/server/auth/)
- [Databricks: views and ownership](https://docs.databricks.com/aws/en/views/)
- [Databricks: column masks and row filters](https://docs.databricks.com/aws/en/tables/row-and-column-filters)
