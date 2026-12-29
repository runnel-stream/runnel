{{ config(materialized='table') }}

select
    day,
    count(*) as orders,
    sum(total) as revenue
from {{ ref('stg_orders') }}
where status = 'paid'
group by day
