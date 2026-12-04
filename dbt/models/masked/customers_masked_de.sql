-- Masked customers in DE only: what a DE analyst is granted on the twin (UC OSS has no row
-- filters, so each country is its own table).
select * from {{ ref('customers_masked') }} where country_code = 'DE'
