-- Row filters by country (ADR 0014). Applied with the other governance SQL by the ingest job's
-- governance task, every run. The vault's filter is set here; the bill's filter is set by dbt in
-- its CREATE statement (dbt/models/marts/monthly_bill.sql), so a rebuilt bill is never readable
-- unfiltered. ${catalog} and the principals' application IDs are filled in by the task. Keep
-- each statement's closing ";" at the end of its line, and no ";" inside comments.

-- Which countries each principal sees. Default deny, like the masks: a caller missing from this
-- table sees no rows at all, so the identity this job runs as is listed too (the vault's MERGE
-- and the erasure job's DELETE read the vault through the filter, and dbt's tests read the bill).
CREATE TABLE IF NOT EXISTS ${catalog}.governance.country_access (
    principal STRING NOT NULL COMMENT 'What current_user() returns: an application ID or a user name',
    country_code STRING NOT NULL COMMENT 'A country the principal sees (ES, NL, DE), or * for every country'
)
COMMENT 'Countries each principal sees through the row filters; written only by the governance task';

MERGE INTO ${catalog}.governance.country_access AS t
USING (
    SELECT * FROM VALUES
        ('${engineer}', '*'),
        ('${analyst}', '*'),
        ('${auditor}', '*'),
        ('${analyst_es}', 'ES'),
        (current_user(), '*')
    AS v (principal, country_code)
) AS s
ON t.principal = s.principal AND t.country_code = s.country_code
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE;

-- Like the masks, a row filter runs with its owner's rights: callers need no grant on
-- country_access, and current_user() still returns the caller. A row whose country is NULL is
-- seen only by principals with *.
CREATE OR REPLACE FUNCTION ${catalog}.governance.filter_by_country(row_country STRING)
RETURNS BOOLEAN
COMMENT 'Row filter: true when the caller may see rows of this country (governance.country_access)'
RETURN EXISTS (
    SELECT 1 FROM ${catalog}.governance.country_access AS a
    WHERE a.principal = current_user() AND (a.country_code = '*' OR a.country_code = row_country)
);

ALTER TABLE ${catalog}.pii.customer_vault SET ROW FILTER ${catalog}.governance.filter_by_country ON (country_code);
