-- Column masks and PII tags on the PII vault (ADR 0010). Applied by the ingest job's
-- governance task after pii_vault (gridprice.jobs.governance), so a rebuilt vault is masked
-- again on the next run. Safe to re-run: nothing here adds a Delta version to the vault.
-- ${catalog} and ${engineer} are filled in by the task. Keep each statement's closing ";" at
-- the end of its line, and no ";" inside comments.

-- Who sees PII. Free Edition has no account groups (ADR 0009), so a mask can't use
-- is_account_group_member(); it looks current_user() up here instead. Analysts and auditors
-- aren't listed: anyone missing from this table sees masked values.
CREATE TABLE IF NOT EXISTS ${catalog}.governance.role_members (
    principal STRING NOT NULL COMMENT 'What current_user() returns: an application ID or a user name',
    role STRING NOT NULL COMMENT 'The role this principal holds: engineer, analyst or auditor'
)
COMMENT 'Role membership for masks and row filters; written only by the governance task';

-- The engineer role, plus the identity this job runs as. A mask applies to every caller, the
-- table owner included, and MERGE reads its target through the mask: if the job saw masked
-- values, pii_vault would think every customer's PII had changed and rewrite all of them daily.
-- A MERGE that changes nothing writes no data files (at most an empty commit).
MERGE INTO ${catalog}.governance.role_members AS t
USING (
    SELECT * FROM VALUES ('${engineer}', 'engineer'), (current_user(), 'engineer') AS v (principal, role)
) AS s
ON t.principal = s.principal AND t.role = s.role
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE;

-- Masks and row filters run with their owner's rights, so callers need no grant on
-- role_members; current_user() still returns the caller.
CREATE OR REPLACE FUNCTION ${catalog}.governance.sees_pii()
RETURNS BOOLEAN
COMMENT 'True when the caller holds the engineer role in governance.role_members'
RETURN EXISTS (
    SELECT 1 FROM ${catalog}.governance.role_members
    WHERE principal = current_user() AND role = 'engineer'
);

CREATE OR REPLACE FUNCTION ${catalog}.governance.mask_text(value STRING)
RETURNS STRING
COMMENT 'Column mask: the value for engineers, *** for everyone else (NULL stays NULL)'
RETURN CASE WHEN ${catalog}.governance.sees_pii() OR value IS NULL THEN value ELSE '***' END;

CREATE OR REPLACE FUNCTION ${catalog}.governance.mask_email(value STRING)
RETURNS STRING
COMMENT 'Column mask: the address for engineers, the domain only (***@example.com) for everyone else'
RETURN CASE WHEN ${catalog}.governance.sees_pii() THEN value ELSE regexp_replace(value, '^[^@]+', '***') END;

CREATE OR REPLACE FUNCTION ${catalog}.governance.mask_iban(value STRING)
RETURNS STRING
COMMENT 'Column mask: the IBAN for engineers; country code and last 4 characters for everyone else'
RETURN CASE
    WHEN ${catalog}.governance.sees_pii() THEN value
    ELSE concat(left(value, 2), repeat('*', length(value) - 6), right(value, 4))
END;

CREATE OR REPLACE FUNCTION ${catalog}.governance.mask_date(value DATE)
RETURNS DATE
COMMENT 'Column mask: the date for engineers, NULL for everyone else'
RETURN CASE WHEN ${catalog}.governance.sees_pii() THEN value END;

-- customer_id and country_code stay readable: an auditor checks that a customer exists (or
-- was erased) without seeing who they are.
ALTER TABLE ${catalog}.pii.customer_vault ALTER COLUMN first_name SET MASK ${catalog}.governance.mask_text;
ALTER TABLE ${catalog}.pii.customer_vault ALTER COLUMN last_name SET MASK ${catalog}.governance.mask_text;
ALTER TABLE ${catalog}.pii.customer_vault ALTER COLUMN email SET MASK ${catalog}.governance.mask_email;
ALTER TABLE ${catalog}.pii.customer_vault ALTER COLUMN phone_number SET MASK ${catalog}.governance.mask_text;
ALTER TABLE ${catalog}.pii.customer_vault ALTER COLUMN date_of_birth SET MASK ${catalog}.governance.mask_date;
ALTER TABLE ${catalog}.pii.customer_vault ALTER COLUMN street_address SET MASK ${catalog}.governance.mask_text;
ALTER TABLE ${catalog}.pii.customer_vault ALTER COLUMN postcode SET MASK ${catalog}.governance.mask_text;
ALTER TABLE ${catalog}.pii.customer_vault ALTER COLUMN city SET MASK ${catalog}.governance.mask_text;
ALTER TABLE ${catalog}.pii.customer_vault ALTER COLUMN iban SET MASK ${catalog}.governance.mask_iban;

-- PII tags: what kind of personal data each column holds, searchable in
-- information_schema.column_tags and shown in Catalog Explorer.
ALTER TABLE ${catalog}.pii.customer_vault SET TAGS ('contains_pii' = 'true');
ALTER TABLE ${catalog}.pii.customer_vault ALTER COLUMN first_name SET TAGS ('pii' = 'name');
ALTER TABLE ${catalog}.pii.customer_vault ALTER COLUMN last_name SET TAGS ('pii' = 'name');
ALTER TABLE ${catalog}.pii.customer_vault ALTER COLUMN email SET TAGS ('pii' = 'email');
ALTER TABLE ${catalog}.pii.customer_vault ALTER COLUMN phone_number SET TAGS ('pii' = 'phone');
ALTER TABLE ${catalog}.pii.customer_vault ALTER COLUMN date_of_birth SET TAGS ('pii' = 'date_of_birth');
ALTER TABLE ${catalog}.pii.customer_vault ALTER COLUMN street_address SET TAGS ('pii' = 'address');
ALTER TABLE ${catalog}.pii.customer_vault ALTER COLUMN postcode SET TAGS ('pii' = 'address');
ALTER TABLE ${catalog}.pii.customer_vault ALTER COLUMN city SET TAGS ('pii' = 'address');
ALTER TABLE ${catalog}.pii.customer_vault ALTER COLUMN iban SET TAGS ('pii' = 'iban');
