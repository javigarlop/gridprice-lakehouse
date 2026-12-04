-- Masked customers in ES only: what a ES analyst is granted on the twin (UC OSS has no row
-- filters, so each country is its own table).
select * from {{ ref('customers_masked') }} where country_code = 'ES'
