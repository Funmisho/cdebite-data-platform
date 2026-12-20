with src as (
    select *, try_parse_json(event_properties) as props
    from {{ source('raw', 'app_events') }}
    qualify row_number() over (
        partition by event_id order by ingested_at, _sf_source_file) = 1
)
select event_id, session_id, user_id,
       nullif(trim(order_id), '')      as order_id,
       restaurant_id,
       lower(trim(event_name))         as event_name,
       event_timestamp, ingested_at,
       nullif(upper(trim(promo_code)), '') as promo_code,
       lower(trim(device_platform))    as device_platform,
       app_version, city,
       props is not null               as has_valid_properties,
       round(props:cart_value::float, 2) as cart_value,   -- removes float noise like 63.510000000000005
       props:item_count::int           as item_count
from src