-- Every customer in the PII vault, masked as Databricks masks the vault for a non-engineer
-- (ADR 0010). customer_id and country_code stay readable, as there.
select
    customer_id,
    {{ mask_text('first_name') }} as first_name,
    {{ mask_text('last_name') }} as last_name,
    {{ mask_email('email') }} as email,
    {{ mask_text('phone_number') }} as phone_number,
    {{ mask_date('date_of_birth') }} as date_of_birth,
    {{ mask_text('street_address') }} as street_address,
    {{ mask_text('postcode') }} as postcode,
    {{ mask_text('city') }} as city,
    {{ mask_iban('iban') }} as iban,
    country_code,
    snapshot_date
from {{ source('pii', 'customer_vault') }}
