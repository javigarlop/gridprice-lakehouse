# 0010: Column masks and PII tags on the vault, applied by the ingest job

- **Status:** Accepted
- **Date:** 2026-12-03 (Phase 4)

## Context

`pii.customer_vault` is the only table outside Bronze with personal data (Phase 4 decision of
2026-12-03): one row per customer with name, email, phone, date of birth, address and IBAN. Three
roles exist as service principals (ADR 0009). The engineer and the auditor can both read the
`pii` schema, but only the engineer should see who a customer is; the auditor checks that a
customer exists or was erased. The analyst has no grant on `pii` at all.

Unity Catalog column masks are SQL functions attached to a column. Unity Catalog calls the
function on every read and returns its result in place of the value. A mask usually decides who
sees the real value with `is_account_group_member()`, but Free Edition has no account groups
(ADR 0009).

Open questions, answered on a throwaway copy of the dev vault before building:

| Question | Result (2026-12-03, dev, SQL warehouse) |
|---|---|
| Can a mask call a function that reads a role table? | Yes |
| Can a caller filter on the real value (`WHERE email = '<real>'`)? | No: 0 rows; filters see the masked value |
| Does `CREATE OR REPLACE FUNCTION` work while the mask is attached? | Yes, and the change applies at once |
| Can `SET MASK` and `SET TAGS` run again? | Yes, and they add no Delta version |
| Does `MERGE` into a masked table work? | Yes, but it **reads the target through the mask** (`secureviewunaryexpression` in the history's predicate) |

## Decision

- **Who sees PII:** `governance.role_members (principal, role)`, in a new `governance` schema
  with no grants. `governance.sees_pii()` is true when the caller's `current_user()` is listed as
  `engineer`. Listed: the `gridprice-engineer` application ID (bundle variable, looked up by
  name), and the identity the job runs as. Anyone else sees masked values.
- **Masks**, one function per kind of value:

  | Function | Columns | Everyone but an engineer sees |
  |---|---|---|
  | `mask_text` | first and last name, phone, street, postcode, city | `***` |
  | `mask_email` | email | `***@gmail.com` (domain kept) |
  | `mask_iban` | IBAN | `ES******************0833` (country and last 4, same length) |
  | `mask_date` | date of birth | NULL |

  `customer_id` and `country_code` are not masked.
- **Tags:** each PII column gets `pii = name | email | phone | date_of_birth | address | iban`,
  and the table gets `contains_pii = true`. These are plain tags: they help people find and
  understand the data, but no policy acts on them yet.
- **Applied by the ingest job**, as a `governance` task after `pii_vault` (`run_if: ALL_DONE`),
  which runs every `governance/databricks/*.sql` file (`gridprice.jobs.governance`). Not a
  one-off `make` target: the dev `pii` schema was dropped and rebuilt on 2026-12-03, and a
  rebuilt vault must not stay unmasked until someone remembers a manual step.

## Verified (2026-12-03, dev)

| Check | Result |
|---|---|
| Auditor reads the vault | `C000001 \| *** \| *** \| ***@gmail.com \| *** \| NULL \| *** \| *** \| *** \| ES******************0833 \| ES` |
| Engineer and the owner read the vault | Clear text |
| Auditor reads `role_members` or calls `sees_pii()` | `INSUFFICIENT_PERMISSIONS` at `USE SCHEMA` on `governance`, yet the masks work: they run with their owner's rights |
| Analyst reads the vault | Still refused at `USE SCHEMA` on `pii` |
| `information_schema.column_masks` / `column_tags` | 9 masked and 9 tagged columns; `contains_pii = true` in `table_tags` |
| `pii_vault` rerun under the masks | MERGE through the mask, 0 rows updated or inserted, 0 files added |
| The `governance` task re-applying everything | No version added to the vault |

**Finding:** a no-op MERGE writes an **empty commit** (a new version with 0 files added). This
happened before the masks too (version 2, whose predicate doesn't go through the mask), so the
earlier note that "the rerun wrote no Delta version" doesn't hold on runtime 19.16. What matters
for erasure is that no data files are written, so the history holds no new copy of anyone's data.

## Consequences

- **A mask applies to every caller, the table owner and the jobs included.** If the job's
  identity weren't listed, `pii_vault` would compare masked targets (`***@gmail.com`) with real
  sources and rewrite all 2,000 customers every day: new copies of every person's data in the
  vault's history, which is what the vault was designed to avoid. Whoever the job runs as must be
  an engineer in `role_members`; the governance SQL adds `current_user()` for that reason.
- If the vault is recreated, it's unmasked from `pii_vault`'s `CREATE TABLE` until the
  `governance` task of the same run, a few seconds later. Only the engineer and the auditor can
  read `pii` during that window.
- Dropping `governance` (the schema or its functions) makes every read of the vault fail, since
  the masks point at missing functions. It doesn't leak anything: the vault fails closed.
- Masks exist only on Databricks; the twin uses masked dbt tables (ADR 0004). The two approaches
  are compared in a later ADR.
- Row filters (one country per analyst object) can reuse `role_members` with more roles.

## References

- [Row filters and column masks](https://docs.databricks.com/aws/en/tables/row-and-column-filters)
- [Apply tags to Unity Catalog securable objects](https://docs.databricks.com/aws/en/database-objects/tags)
- [ADR 0004: masked objects on the twin](0004-masked-objects-on-the-twin.md)
- [ADR 0009: roles as service principals](0009-roles-as-service-principals.md)
