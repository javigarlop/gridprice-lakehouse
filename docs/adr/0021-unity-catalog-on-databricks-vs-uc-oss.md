# 0021: Unity Catalog on Databricks vs Unity Catalog OSS

- **Status:** Accepted
- **Date:** 2026-12-12 (Phase 6)

## Context

The same governance design runs on two catalogs:

- **Unity Catalog on Databricks Free Edition**, the production target;
- **Unity Catalog OSS 0.7.0** on the twin, with Spark 4.2.0 and Delta Lake 4.4.1
  (`infra/compose/compose.yml`), with `server.authorization=enable` since ADR 0012.

They share a name and a grant model, but not their features. Phases 1–4 found the differences
one at a time, each in its own ADR. ADR 0010 left the comparison of masks and masked tables to a
later ADR, and ADR 0014 left the cost of a table per country to "the Phase 6 ADR comparing the two
catalogs". This is that ADR. It gathers what was found, says what each catalog is trusted to
prove, and covers PLAN.md §6's comparison "vault vs column masks (open source vs Databricks)".

## What each catalog gave us

Every row comes from a test or probe recorded in the ADR it cites.

| Need | Unity Catalog on Databricks | Unity Catalog OSS 0.7.0 (twin) | ADR |
|---|---|---|---|
| **Roles** | Service principals, one per role. Workspace groups can't receive UC grants on Free Edition (`PRINCIPAL_DOES_NOT_EXIST`), and there are no account groups | Local users, with tokens signed by the server's own key (`Mint.java`). No identity provider | 0009, 0012 |
| **Grants and inheritance** | Schema and catalog grants reach future tables | The same, and a table's grant survives dbt's `CREATE OR REPLACE` | 0009, 0012 |
| **A refused write** | Fails at once with `PERMISSION_DENIED` | **Hangs**: Delta asks UC to commit, UC refuses, and the commit client retries with no error. Unreferenced files stay on disk | 0009, 0012 |
| **Views as a security boundary** | A view runs with its owner's rights, so a view grant is enough | A view runs with the **caller's** rights: Spark expands it on the client and loads the base table as the caller | 0004 |
| **Column masks** | Native, on the vault's 9 PII columns; the caller is identified by `current_user()` in a role table | None. Masked **tables** built by dbt, granted on their own | 0004, 0010 |
| **Row filters** | Native, on the vault and the bill; default deny | None. A **table per country** (`customers_masked_es`, `_nl`, `_de`) | 0014 |
| **Tags** | PII tags on columns and `contains_pii` on the table | None | 0010 |
| **Storage isolation** | Files in platform storage that callers can't read directly | **Catalog level only**: any process that sees `.twin/warehouse/` reads every table's files, unmasked, with no grant (Leak B, accepted) | 0004, 0012 |
| **Purging erased data** | `REORG … APPLY (PURGE)`, then `VACUUM` once the 7-day window has passed | Both **refused** on managed tables (`… is blocked by the catalog for Catalog-Managed tables`). The twin drops and rebuilds its tables instead | 0011, 0013, 0016 |
| **Starting work on a table change** | Table update trigger (the erasure job) | None. `delta.lastUpdateVersion` stays 0 on a commit, so a Dagster job is queued by hand | 0011, 0013 |
| **Lineage** | Built in, table and column level (screenshots in `docs/img/`) | None in UC OSS. OpenLineage to Marquez, opt-in. The declarative pipeline's lineage is **declared** by our code, not observed | 0018 |
| **Turning authorization on** | Always on | Objects made before it have **no owner**, and the admin can't act in them. The twin's catalog had to be rebuilt | 0012 |
| **Stability** | Managed service | A sandbox project whose APIs are "not stable" (PLAN.md §3). Pinned at v0.7.0 | — |

## The vault and the masks

Both targets have the same **vault**, `pii.customer_vault`: the only table outside Bronze with
personal data, keyed on `customer_id`, which Silver, Gold and the bills carry as the pseudonym.
There is no separate token, so the README and CV don't call it tokenization (PLAN.md Phase 4,
2026-12-04). What differs is how a reader is kept from the PII in it:

| | Column masks (Databricks) | Masked tables (twin) |
|---|---|---|
| Copies of the PII | None: masks run on read | One more table per masked object, each to erase from (ADR 0013 rebuilds them) |
| Freshness | Always current | As fresh as the last `dbt build` |
| A new role or country | A row in `governance.role_members` or `country_access` | A new dbt model and a grant per role-country pair |
| Who is affected | **Every caller, jobs included.** A job missing from `role_members` would `MERGE` against masked values and rewrite every customer (ADR 0010) | Only the readers granted the masked tables |
| Fails | Closed: dropping `governance` makes every read of the vault fail | Closed: an ungranted table is refused with HTTP 403 |

## Decision

- **Unity Catalog on Databricks is the system of record for governance.** Masks, row filters,
  tags, storage-level isolation, the erasure purge and lineage are claimed for Databricks only.
- **The twin proves catalog-level isolation and the shared logic.** Its job is to show that the
  roles' grants, the masked and per-country objects, the erasure's `erase` and `verify` steps
  and the dbt models behave the same way, in CI and without Databricks. It doesn't stand in for
  Databricks' access controls.
- **Each Databricks-only feature has a named counterpart on the twin**, as in the table above:
  masked tables for masks, a table per country for row filters, a rebuild for `REORG` and
  `VACUUM`, a queued Dagster job for the table update trigger, and Marquez for lineage. Shared
  code takes a flag where they differ (`purge=True` on Databricks, `purge=False` on the twin),
  rather than being written twice.
- **Claims name the catalog.** The README, the CV and the `governance-auditor`'s reports say
  "on Databricks" or "on the twin, at the catalog level". This repeats what ADRs 0004 and 0012
  already ask, as a rule for all of Phase 6.
- **UC OSS stays pinned** at v0.7.0. After an upgrade, rerun the spikes that would change this
  table: `make spike-view-grants` (views with the owner's rights) and `make probe-twin-erasure`
  (`REORG` and `VACUUM` on managed tables).

## Consequences

- **The twin can't show the masks working, only that the masked values are right.** A bug in
  a Databricks mask function is caught only on Databricks: by the `governance-auditor`, or by the
  role tests run as each principal (ADR 0009).
- **Per-country tables don't scale.** Three countries and one scoped role need three tables and
  their grants. A row filter needs one row per principal. A real deployment with many countries
  or roles would only scale on Databricks.
- **The twin's role tests guard against a hang, not an error.** A job that writes as the wrong
  identity waits instead of failing, so every twin job that writes has a timeout (ADR 0012).
- **Erasure takes longer on the twin** because it rebuilds everything: 16.9 min from request to
  verified on the laptop, against 6.3–7.2 min on Databricks (COST.md). But old files are gone
  right away, against 7.3–7.9 days for `VACUUM`'s retention window.
- **Moving the twin to cloud storage would narrow the gap.** UC OSS then vends storage
  credentials scoped to the caller's grants, which would close Leak B. That is not built here.
- **On a paid workspace,** grants would go to account groups, not service principals. Only the
  principal names passed to `governance/databricks/` change (ADR 0009).

## References

- [ADR 0004: Masked objects on the twin are tables](0004-masked-objects-on-the-twin.md)
- [ADR 0009: Roles as service principals](0009-roles-as-service-principals.md)
- [ADR 0010: Column masks and PII tags on the vault](0010-column-masks-on-the-vault.md)
- [ADR 0011: GDPR erasure on Databricks](0011-gdpr-erasure-on-databricks.md)
- [ADR 0012: Grants on the twin](0012-grants-on-the-twin.md)
- [ADR 0013: GDPR erasure on the twin](0013-gdpr-erasure-on-the-twin.md)
- [ADR 0014: Row filters by country](0014-row-filters-by-country.md)
- [ADR 0016: VACUUM after erasure](0016-vacuum-after-erasure.md)
- [ADR 0018: OpenLineage and Marquez on the twin](0018-openlineage-and-marquez-on-the-twin.md)
- [Unity Catalog OSS: authorization](https://docs.unitycatalog.io/server/auth/)
- [Databricks: row filters and column masks](https://docs.databricks.com/aws/en/tables/row-and-column-filters)
