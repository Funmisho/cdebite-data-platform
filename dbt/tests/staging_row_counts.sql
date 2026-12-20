with checks as (
    select 'users' as t, (select count(distinct user_id) from {{ source('raw','users') }}) as raw_n, (select count(*) from {{ ref('stg_users') }}) as stg_n
    union all select 'restaurants', (select count(distinct restaurant_id) from {{ source('raw','restaurants') }}), (select count(*) from {{ ref('stg_restaurants') }})
    union all select 'order_items', (select count(distinct order_item_id) from {{ source('raw','order_items') }}), (select count(*) from {{ ref('stg_order_items') }})
    union all select 'payments', (select count(distinct payment_id) from {{ source('raw','payments') }}), (select count(*) from {{ ref('stg_payments') }})
    union all select 'couriers', (select count(distinct courier_id) from {{ source('raw','couriers') }}), (select count(*) from {{ ref('stg_couriers') }})
    union all select 'app_events', (select count(distinct event_id) from {{ source('raw','app_events') }}), (select count(*) from {{ ref('stg_app_events') }})
    union all select 'gps_pings', (select count(distinct ping_id) from {{ source('raw','driver_gps_pings') }}), (select count(*) from {{ ref('stg_driver_gps_pings') }})
    union all select 'refunds', (select count(*) from {{ source('raw','support_refunds_disputes') }}), (select count(*) from {{ ref('stg_support_refunds') }})
    union all select 'contracts', (select count(*) from {{ source('raw','restuarant_commission_contracts') }}), (select count(*) from {{ ref('stg_commission_contracts') }})
    union all select 'promos', (select count(*) from {{ source('raw','marketing_campaigns_promos') }}), (select count(*) from {{ ref('stg_marketing_promos') }})
    union all select 'shifts', (select count(*) from {{ source('raw','courier_shifts_incentives') }}), (select count(*) from {{ ref('stg_courier_shifts') }})
)
select * from checks where raw_n != stg_n