select campaign_promo_id, campaign_name, upper(trim(promo_code)) as promo_code,
       lower(trim(discount_type)) as discount_type, discount_value, min_order_subtotal,
       dateadd(day, start_date::int, '1899-12-30'::date) as start_date,
       dateadd(day, end_date::int,   '1899-12-30'::date) as end_date,
       target_city
from {{ source('raw', 'marketing_campaigns_promos') }}
qualify _ds = max(_ds) over ()