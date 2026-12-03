-- The bill's grain: one row per customer and month. Returns the keys that appear more than once
-- (an SCD2 overlap in customers or tariffs would double a standing charge here).
select customer_id, billing_month, count(*) as rows_per_key
from {{ ref('monthly_bill') }}
group by customer_id, billing_month
having count(*) > 1
