-- PII tags on the tables outside the vault that hold raw PII (the vault's own tags are in
-- vault.sql). Applied with the other governance SQL by the ingest job's governance task, every
-- run, after bronze_customers has loaded the table. Setting a tag adds no Delta version.
--
-- The tags are the contract's: every restricted column of contracts/bronze_customers.odcs.yaml
-- with its pii:<category> tag, and tests/test_governance_tags.py fails if the two disagree.
-- Bronze has no masks: only engineers read it, and they see PII in clear text anyway (ADR 0010).
-- Keep each statement's closing ";" at the end of its line, and no ";" inside comments.

ALTER TABLE ${catalog}.bronze.customers SET TAGS ('contains_pii' = 'true');
ALTER TABLE ${catalog}.bronze.customers ALTER COLUMN first_name SET TAGS ('pii' = 'name');
ALTER TABLE ${catalog}.bronze.customers ALTER COLUMN last_name SET TAGS ('pii' = 'name');
ALTER TABLE ${catalog}.bronze.customers ALTER COLUMN email SET TAGS ('pii' = 'email');
ALTER TABLE ${catalog}.bronze.customers ALTER COLUMN phone_number SET TAGS ('pii' = 'phone');
ALTER TABLE ${catalog}.bronze.customers ALTER COLUMN date_of_birth SET TAGS ('pii' = 'date_of_birth');
ALTER TABLE ${catalog}.bronze.customers ALTER COLUMN street_address SET TAGS ('pii' = 'address');
ALTER TABLE ${catalog}.bronze.customers ALTER COLUMN postcode SET TAGS ('pii' = 'address');
ALTER TABLE ${catalog}.bronze.customers ALTER COLUMN city SET TAGS ('pii' = 'address');
ALTER TABLE ${catalog}.bronze.customers ALTER COLUMN iban SET TAGS ('pii' = 'iban');
