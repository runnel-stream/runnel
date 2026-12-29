{{ config(materialized='view') }}

select
    id,
    customer,
    total,
    status,
    created_at,
    created_at::date as day
from {{ ref('raw_orders') }}
