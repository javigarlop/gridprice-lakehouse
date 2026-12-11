-- Gold has one row per Silver reading: none dropped by a join, none duplicated by an SCD2
-- interval overlap. Returns a row (and fails) when the counts differ.
with counts as (
    select
        (select count(*) from {{ source('silver', 'readings') }}) as silver_readings,
        (select count(*) from {{ source('gold', 'consumption_cost') }}) as gold_rows
)

select * from counts where silver_readings <> gold_rows
