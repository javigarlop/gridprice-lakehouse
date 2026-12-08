-- Monthly bill per customer: energy cost from Gold plus the monthly standing charge.
--
-- Grain: one row per customer and calendar month (local time, as Gold's local_date).
--
-- - Energy: Gold's readings summed per customer and month. Readings without a cost (cost_status
--   isn't ok) are counted, not priced, so a bill says when it's incomplete.
-- - Standing charge: charged per day, prorated by the month's length: the tariff version valid on
--   that day, standing_charge_eur_month / days in the month. A switch mid-month splits the charge
--   between the two tariffs. Only days the lakehouse has readings for are billed (the data window),
--   so the first and last month are partial: days_billed says how many.
-- - Money: summed exact (DECIMAL), rounded to cents once per bill, and the total is the sum of
--   the two rounded parts, so a bill always adds up.
-- - Country: the customer's, from Silver (customers move only within their country). On
--   Databricks a row filter on it shows each role its countries only (ADR 0014); dbt sets it in
--   the CREATE statement, so the rebuilt table is never readable unfiltered. The twin has no row
--   filters (UC OSS) and builds per-country tables instead (models/masked).

{{ config(
    row_filter=(
        {'function': target.database ~ '.governance.filter_by_country', 'columns': ['country_code']}
        if target.type == 'databricks' else none
    )
) }}

with readings as (
    select
        customer_id,
        cast(trunc(local_date, 'MM') as date) as billing_month,
        consumption_kwh,
        energy_cost_eur,
        cost_status
    from {{ source('gold', 'consumption_cost') }}
    -- meter_unknown readings have no customer to bill.
    where customer_id is not null
),

energy as (
    select
        customer_id,
        billing_month,
        count(*) as readings,
        sum(consumption_kwh) as consumption_kwh,
        sum(energy_cost_eur) as energy_cost_eur,
        count_if(cost_status <> 'ok') as readings_without_cost,
        coalesce(sum(case when cost_status <> 'ok' then consumption_kwh end), 0)
            as kwh_without_cost
    from readings
    group by customer_id, billing_month
),

-- The days the lakehouse has readings for, in any zone.
data_days as (
    select distinct local_date from {{ source('gold', 'consumption_cost') }}
),

-- One row per customer and day with a contract: the tariff version valid on that day.
contract_days as (
    select
        customer.customer_id,
        day.local_date,
        tariff.standing_charge_eur_month
    from data_days as day
    inner join {{ source('silver', 'customers') }} as customer
        on day.local_date >= customer.valid_from
        and (customer.valid_to is null or day.local_date < customer.valid_to)
    inner join {{ source('silver', 'tariffs') }} as tariff
        on customer.tariff_id = tariff.tariff_id
        and day.local_date >= tariff.valid_from
        and (tariff.valid_to is null or day.local_date < tariff.valid_to)
),

standing as (
    select
        customer_id,
        cast(trunc(local_date, 'MM') as date) as billing_month,
        count(*) as days_billed,
        sum(
            cast(standing_charge_eur_month as decimal(12, 6)) / day(last_day(local_date))
        ) as standing_charge_eur
    from contract_days
    group by customer_id, billing_month
),

country as (
    select customer_id, max(country_code) as country_code
    from {{ source('silver', 'customers') }}
    group by customer_id
),

bill as (
    select
        coalesce(energy.customer_id, standing.customer_id) as customer_id,
        coalesce(energy.billing_month, standing.billing_month) as billing_month,
        coalesce(standing.days_billed, 0) as days_billed,
        coalesce(energy.readings, 0) as readings,
        coalesce(energy.readings_without_cost, 0) as readings_without_cost,
        coalesce(energy.consumption_kwh, 0) as consumption_kwh,
        coalesce(energy.kwh_without_cost, 0) as kwh_without_cost,
        round(coalesce(energy.energy_cost_eur, 0), 2) as energy_cost_eur,
        round(coalesce(standing.standing_charge_eur, 0), 2) as standing_charge_eur
    from energy
    full outer join standing
        on energy.customer_id = standing.customer_id
        and energy.billing_month = standing.billing_month
)

select
    cast(bill.customer_id as string) as customer_id,
    cast(country.country_code as string) as country_code,
    cast(billing_month as date) as billing_month,
    cast(days_billed as int) as days_billed,
    cast(readings as bigint) as readings,
    cast(readings_without_cost as bigint) as readings_without_cost,
    cast(consumption_kwh as double) as consumption_kwh,
    cast(kwh_without_cost as double) as kwh_without_cost,
    cast(energy_cost_eur as decimal(12, 2)) as energy_cost_eur,
    cast(standing_charge_eur as decimal(12, 2)) as standing_charge_eur,
    cast(energy_cost_eur + standing_charge_eur as decimal(12, 2)) as total_eur,
    readings_without_cost = 0 as is_complete
from bill
left join country on bill.customer_id = country.customer_id
