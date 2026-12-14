# 0025: Right to erasure vs time travel: delete, purge and VACUUM, not crypto-shredding

- **Status:** Accepted
- **Date:** 2026-12-14 (Phase 6)

## Context

Delta Lake keeps every earlier version of a table. That is what makes time travel, `RESTORE`
and Change Data Feed work. It also means a `DELETE` doesn't erase anyone: the deleted rows stay
in older files, which time travel can still read. GDPR Art. 17 asks for erasure "without undue
delay", and Art. 12(3) sets one month as the limit for answering a request.

PLAN.md §4 first planned **crypto-shredding**. The vault would hold a token per person, and
deleting the vault row would make every copy left in history meaningless. On 2026-12-03 a plain
vault was chosen instead (PII in clear text, masked for analysts), with no per-person key. On
2026-12-04 the separate token was dropped too: `customer_id` is the pseudonym. So this project
does **not** do crypto-shredding.

ADRs 0011, 0013 and 0016 record how erasure works on each target. PLAN.md §6 asks for one
ADR that compares the ways to reconcile erasure with time travel, and says why these won. This
is that ADR, written after both targets were verified.

## Where a person's data stays after a `DELETE`

Measured on Databricks dev and prod and on the twin (ADRs 0011, 0013, 0016):

| Place | Still holds the person after `DELETE` | What removes it |
|---|---|---|
| Current files of a Delta table | Yes. `DELETE` writes a deletion vector, and the row stays in the Parquet file | `REORG TABLE … APPLY (PURGE)` |
| Earlier table versions (time travel) | Yes. Dev `bronze.readings VERSION AS OF 3` returned C000002's 2,991 readings 5.5 days after the erasure | `VACUUM`, once the retention window (168 h) has passed |
| Change Data Feed files (`bronze.meters`, `bronze.readings`) | Yes, as `delete` changes | `VACUUM`, the same way |
| Silver and Gold materialized views | Refuse `DELETE` and time travel | A pipeline update, then the pipeline's own maintenance |
| Landing files (one per day per dataset, everyone in it) | Yes | Rewriting the file |
| The twin's catalog-managed tables | Yes. UC OSS refuses `REORG` and `VACUUM` | Dropping and rebuilding the table |

Crypto-shredding would only cover the columns encrypted with the person's key. Here that would
be name, IBAN and address. The person's 15-minute readings, meters and bills are personal data
too, and the project decided to delete them all (ADR 0011).

## Options

- **A. Crypto-shredding.** Encrypt each person's PII with their own key before it reaches any
  table, keep the keys in one table, and delete the key on erasure. Every copy in history
  becomes unreadable at once. This project doesn't do it, for four reasons:
  - **The key table has history too.** A key deleted from a Delta table stays readable through
    time travel until `VACUUM`. It only works at once if the keys live outside Delta, in a KMS
    or a secret store. Free Edition gives no KMS with one key per person, and the twin has none.
  - **The PII arrives in clear text.** The landing files and `bronze.customers` (COPY INTO) hold
    names and IBANs as delivered. Encrypting at ingestion would change Bronze and the source,
    and the landing files would still need rewriting.
  - **It covers PII columns, not the readings.** The readings still have to be deleted, and their
    history vacuumed, so the 7-day wait stays anyway.
  - **Masks stop working on ciphertext.** The column masks (ADR 0010) and the masked tables on the
    twin (ADR 0004) would have to decrypt first, using a key the analyst must not see.
- **B. Delete, purge, recompute, verify, then `VACUUM` after the retention window.** Time travel
  keeps working for 7 days, for recovery and debugging. The person is gone from current data in
  minutes and from every file Unity Catalog lets us vacuum within 7 to 8 days.
- **C. B with a short retention** (`delta.deletedFileRetentionDuration` of 1 day on the PII
  tables). Gone in about a day, but almost no time travel is left, and a slow streaming reader
  can lose files it still needs (ADR 0016).
- **D. Rebuild.** Drop every table that held the person, delete its folders, and rebuild from the
  cleaned landing files. No history is left at all. This takes a full pipeline run.
- **E. Turn time travel off** (retention 0, `VACUUM` after every write). Erasure is immediate, but
  the table loses rollback, `RESTORE` and Change Data Feed. It doesn't fit streaming tables.

## Decision

- **Databricks: B** (ADRs 0011 and 0016). `erase` → `recompute` → `verify` within minutes. The
  ingest job's `erasure_vacuum` task runs `VACUUM` once the request is 168 hours old, checks with
  `VACUUM … DRY RUN` that no file is left, and writes a `vacuumed` audit row.
- **Twin: D** (ADR 0013), because UC OSS refuses `REORG` and `VACUUM` on catalog-managed tables.
  The twin uses the same `erase` and `verify` code as Databricks, with a rebuild in between.
- **No crypto-shredding.** Nothing in the README, the CV entry or the LinkedIn post may say this
  project does crypto-shredding. If per-person keys are added later, they go outside Delta, and
  this ADR is replaced.
- **The 7-day window is accepted.** It is well inside the one-month limit, and the person is
  already gone from every current table, file and query in minutes.

## Measured

| Target | Request → `verified` | Request → `vacuumed` |
|---|---|---|
| Databricks prod (C000002) | 7.0 min | 10,463.5 min, 7.3 days |
| Databricks dev (C000002) | 6.3–7.2 min | 11,324 min, 7.9 days |
| Twin (laptop, C000003) | 16.9 min | none needed: the rebuild leaves no history |

Both measured vacuums were started by hand (`--only erasure_vacuum`), after the window had
opened. After them, `VACUUM … DRY RUN` listed no file left in the 6 erased tables. The audit
went `erased` → `verified` → `vacuumed` (COST.md, `docs/results/measurements-2026-12.md`).

## Consequences

- **For 7 days, time travel on Bronze can reach the person.** Only the engineer and the owner
  have `SELECT` on Bronze. The vault and the bill refuse time travel for everyone, because they
  have a row filter or column masks (ADR 0016). So the exposure is the Bronze tables, for the
  two roles that loaded the data.
- **Databricks' retention guard is not proof.** After 168 hours, `VERSION AS OF` an older
  version fails with `DELTA_UNSUPPORTED_TIME_TRAVEL_BEYOND_DELETED_FILE_RETENTION_DURATION`
  before any file is read, even when the files are still there. The proof is the `VACUUM END`
  file counts and the empty `DRY RUN`.
- **The materialized views are the one gap we can't check.** Their old files belong to the
  pipeline. They can't be read with time travel, and only the pipeline's own maintenance
  deletes them.
- **Time travel stays useful.** Bronze can be rolled back for 7 days. The vault and the bill
  can't, so they are rebuilt instead: the vault from Bronze, the bill by dbt.
- **The twin pays for its guarantee in time.** Each erasure is a full rebuild, 16.9 min instead
  of about 7, but it leaves no history.
- **Bills are deleted too.** A real retailer must keep invoices for years (Art. 17(3)(b)) and
  would keep them under an ID with no vault row. That would be pseudonymisation, not erasure. It
  is left out here so that "found nowhere" can be tested.

## References

- [ADR 0004: masked objects on the twin](0004-masked-objects-on-the-twin.md)
- [ADR 0010: column masks on the vault](0010-column-masks-on-the-vault.md)
- [ADR 0011: GDPR erasure on Databricks](0011-gdpr-erasure-on-databricks.md)
- [ADR 0013: GDPR erasure on the twin](0013-gdpr-erasure-on-the-twin.md)
- [ADR 0016: VACUUM after erasure](0016-vacuum-after-erasure.md)
- [COST.md](../../COST.md)
- [GDPR and CCPA compliance with Delta Lake](https://docs.databricks.com/aws/en/security/privacy/gdpr-delta)
- [VACUUM](https://docs.databricks.com/aws/en/sql/language-manual/delta-vacuum)
- [GDPR Art. 12 and Art. 17](https://gdpr-info.eu/art-17-gdpr/)
