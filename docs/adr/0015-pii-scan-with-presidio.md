# 0015: A Presidio scan that fails CI on PII the contracts don't classify

- **Status:** Accepted
- **Date:** 2026-12-09 (Phase 4)

## Context

PLAN.md Phase 4 asks for PII classification in the ODCS contracts and a Presidio scan that fails
CI on unclassified PII. The column masks and `pii` tags (ADR 0010) protect the columns someone
already knows are PII. The scan catches the ones nobody listed, for example a new column in a
delivery.

Two facts shaped the design:

- **The contracts held no PII.** Gold and the bill carry `customer_id`, a pseudonym, and nothing
  that names a person. The PII lands in `bronze.customers`, which had no contract.
- **CI has no tables.** The twin doesn't run on the GitHub runner yet (Phase 5), and Databricks
  isn't reachable from PRs. What CI can produce is the generator's output, which is exactly what
  lands in Bronze.

## Spike (2026-12-09)

One day of `landing/`, through Presidio 2.2.366 with the multilingual spaCy model
`xx_ent_wiki_sm` 3.8.0 (the names and addresses are Spanish, Dutch and German):

- **`presidio-structured` 0.0.10 out of the box: unusable.** It labels a column by the most
  common entity among the values that match, and one match is enough. Every ID came back as
  `US_DRIVER_LICENSE`, every code as `ORGANIZATION`, numbers as `PHONE_NUMBER`, every date as
  `DATE_TIME`. It can't limit the entity types.
- **`presidio-analyzer`'s batch engine with a fixed entity list,** text columns only, score ≥ 0.4,
  phone numbers for ES, NL and DE. Share of sampled values with an entity:

  | Column | Share | Column | Share |
  |---|---|---|---|
  | `email` (EMAIL_ADDRESS) | 1.00 | `last_name` (PERSON) | 0.55 |
  | `iban` (IBAN_CODE) | 1.00 | `street_address` (LOCATION, PERSON) | 0.38 + 0.27 |
  | `phone_number` (PHONE_NUMBER) | 0.86 | `tariff_name` (PERSON) | 0.11 |
  | `city` (LOCATION) | 0.74 | `customer_id`, IDs, codes | ≤ 0.01 |
  | `first_name` (PERSON) | 0.71 | | |

  The worst non-PII column is 0.14 (`iban` also matching LOCATION), and the weakest PII column
  is 0.55, so a column threshold of 0.3 separates them.
- **Not found:** `date_of_birth` (Presidio can't tell it from any other date, so DATE_TIME is
  left out) and `postcode` (no recognizer for these countries).

## Decision

- **Classification on every contract property.** ODCS v3 has `classification` (free text) and
  `tags`, but no PII flag. Vocabulary:
  - `public`: anyone may see it;
  - `internal`: not personal;
  - `confidential`: a pseudonym (`customer_id`, `meter_id`), still personal data under GDPR;
  - `restricted`: identifies a person.

  A `restricted` property has a `pii:<category>` tag, and a tagged one is `restricted`. The
  categories are the `pii` column tag values on Databricks (`name`, `email`, `phone`,
  `date_of_birth`, `address`, `iban`).
- **A new contract, `contracts/bronze_customers.odcs.yaml`,** with the 9 PII columns
  `restricted`. `date_of_birth` and `postcode` are classified by hand, and their descriptions say
  so. Like the other contracts, it is tested with `datacontract test` on the twin, dev and prod.
- **`gridprice.governance.pii_scan`** (`make pii-scan`) fails when:
  1. a contract property has no valid classification, or its tag and classification disagree;
  2. Presidio finds PII (share ≥ 0.3 of 200 sampled values) in a column of the newest file of a
     landing dataset, and the column isn't `restricted` in the contract for `bronze.<dataset>`,
     or that table has no contract.
- **Built on `presidio-analyzer`, not `presidio-structured`:** the scan needs the entity list
  and the share per column, and `presidio-structured` exposes neither.
- **In CI:** the `test` job generates one day into `$RUNNER_TEMP` and runs the scan; the unit
  tests (`tests/test_pii_scan.py`) cover passing and failing cases. Presidio and the model are
  in the `dev` dependency group, since only CI and the scan use them. The model's wheel comes
  from spaCy's GitHub releases (it isn't on PyPI), with its hash in `uv.lock`.

## Consequences

- A new PII column in a delivery fails CI until its contract classifies it. Each new dataset with
  PII needs a contract.
- The scan reads the landing files, not the tables. A table built later can only hold PII that
  came from a landing column, unless a transformation makes new PII (for example by joining the
  vault). Phase 5 runs the whole twin pipeline in CI, and the scan can then read the Silver, Gold
  and mart tables too.
- The thresholds are measured on synthetic data. Real names are more varied, so a real
  deployment would need to measure them again.
- A date of birth or postcode that nobody classifies isn't caught. The contract review is the
  only guard for those.
