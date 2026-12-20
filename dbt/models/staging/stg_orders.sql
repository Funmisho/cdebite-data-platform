with source as (
    select * from {{ source('raw', 'orders') }}
),

latest as (
    -- raw can hold several versions of one order (lookback reloads, later updates).
    -- Keep the newest; the extra sort keys only make ties deterministic.
    select * from source
    qualify row_number() over (
        partition by order_id
        order by updated_at desc, _sf_loaded_at desc, _sf_source_file desc
    ) = 1
)

select
    order_id,
    user_id,
    restaurant_id,
    courier_id,
    nullif(upper(trim(promo_code)), '')  as promo_code,   -- mixed casing, blanks become null
    lower(trim(order_status))            as order_status,
    subtotal_amount,
    delivery_fee,
    discount_amount,
    total_amount,
    delivery_latitude,
    delivery_longitude,
    placed_at,
    preparing_at,
    picked_up_at,
    delivered_at,
    cancelled_at,
    updated_at
from latest