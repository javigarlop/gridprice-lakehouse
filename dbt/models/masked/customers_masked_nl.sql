-- Masked customers in NL only: what a NL analyst is granted on the twin (UC OSS has no row
-- filters, so each country is its own table).
select * from {{ ref('customers_masked') }} where country_code = 'NL'
