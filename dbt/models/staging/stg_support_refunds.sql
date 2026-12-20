select ticket_id,
       lower(trim(ltrim(trim(order_id), '#'))) as order_id,
       reason, refund_amount, lower(trim(status)) as status,
       dateadd(second, round(created_at * 86400)::int, '1899-12-30'::timestamp_ntz) as created_at_local
from {{ source('raw', 'support_refunds_disputes') }}
qualify _ds = max(_ds) over ()