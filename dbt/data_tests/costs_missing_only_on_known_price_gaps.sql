-- Completeness: every reading has a cost, except dynamic-tariff readings on a known price gap
-- (seed known_price_gaps). Returns one row per zone, day and status that breaks it.
--
-- An error on prod only. Dev and the twin get prices only for the days uploaded by hand, so a gap
-- there is expected: a warning, still listed in the output. Prod is told by its catalog, not by the
-- target name: the ingest job's dbt task runs with a profile Databricks generates, whose target
-- name isn't ours.
{{ config(severity='error' if target.get('catalog') == 'gridprice_prod' else 'warn') }}

select
    cost.bidding_zone,
    cost.local_date,
    cost.cost_status,
    count(*) as readings
from {{ source('gold', 'consumption_cost') }} as cost
left join {{ ref('known_price_gaps') }} as gap
    on cost.cost_status = 'price_missing'
    and cost.bidding_zone = gap.bidding_zone
    and cost.local_date = gap.delivery_date
where cost.cost_status <> 'ok'
    and gap.bidding_zone is null
group by cost.bidding_zone, cost.local_date, cost.cost_status
