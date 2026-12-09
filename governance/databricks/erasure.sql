-- The erasure request queue and audit log (ADR 0011), in the pii schema: the auditor reads
-- both (bundle grant on pii), and they exist before the erasure job's table update trigger
-- watches erasure_requests. Applied with vault.sql by the ingest job's governance task.
-- Keep each statement's closing ";" at the end of its line, and no ";" inside comments.

-- One row per request. An INSERT starts the erasure job (make erasure-request).
CREATE TABLE IF NOT EXISTS ${catalog}.pii.erasure_requests (
    request_id STRING NOT NULL COMMENT 'Unique per request, for example uuid()',
    customer_id STRING NOT NULL COMMENT 'The customer to erase',
    requested_at TIMESTAMP NOT NULL COMMENT 'When the person asked; the erasure duration starts here',
    requested_by STRING COMMENT 'Who recorded the request'
)
COMMENT 'GDPR erasure requests; each insert starts the erasure job';

-- Append-only: one row per request and step (erased, verified, failed, vacuumed). It keeps the
-- customer_id, the minimum needed to show the request was carried out (GDPR Art. 5(2)).
CREATE TABLE IF NOT EXISTS ${catalog}.pii.erasure_audit (
    request_id STRING NOT NULL,
    customer_id STRING NOT NULL,
    step STRING NOT NULL COMMENT 'erased, verified, failed or vacuumed',
    at TIMESTAMP NOT NULL COMMENT 'When the step finished',
    run_by STRING COMMENT 'The identity the erasure job ran as',
    meter_ids ARRAY<STRING> COMMENT 'The customer meters, used to find their readings',
    row_counts MAP<STRING, BIGINT> COMMENT 'Rows deleted (erased), rows still found (verified, failed) or files deleted by VACUUM (vacuumed), per table or landing dataset'
)
COMMENT 'Audit log of GDPR erasures, written by the erasure job only';
