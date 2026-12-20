with pay as (
    select order_id, count_if(payment_status = 'succeeded') as n_succeeded
    from {{ ref('stg_payments') }}
    group by 1
)
select o.order_id, o.order_status, coalesce(p.n_succeeded, 0) as n_succeeded
from {{ ref('stg_orders') }} o
left join pay p on p.order_id = o.order_id
where (o.order_status = 'delivered' and coalesce(p.n_succeeded, 0) != 1)
   or (o.order_status = 'cancelled' and coalesce(p.n_succeeded, 0) != 0)