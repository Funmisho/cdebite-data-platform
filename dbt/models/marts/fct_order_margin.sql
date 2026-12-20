with orders as (
    select * from {{ ref('stg_orders') }}
),

contracts as (
    select * from {{ ref('stg_commission_contracts') }}
),

refunds as (
    select order_id,
           sum(iff(status = 'approved', refund_amount, 0)) as approved_refunds,
           sum(iff(status = 'pending',  refund_amount, 0)) as pending_refunds
    from {{ ref('stg_support_refunds') }}
    group by 1
),

courier_cost as (
    select s.courier_id,
           s.shift_cost / nullif(d.delivered_orders, 0) as cost_per_delivered_order
    from (
        select courier_id,
               sum(datediff('minute', shift_start_local, shift_end_local) / 60.0 * base_hourly_rate) as shift_cost
        from {{ ref('stg_courier_shifts') }}
        group by 1
    ) s
    left join (
        select courier_id, count(*) as delivered_orders
        from orders
        where order_status = 'delivered'
        group by 1
    ) d on d.courier_id = s.courier_id
),

joined as (
    select o.*,
           c.contract_id,
           c.commission_rate,
           coalesce(r.approved_refunds, 0) as approved_refunds,
           coalesce(r.pending_refunds, 0)  as pending_refunds,
           cc.cost_per_delivered_order,
           (o.order_status = 'delivered')  as is_delivered
    from orders o
    left join contracts c
           on c.restaurant_id = o.restaurant_id
          and o.placed_at >= c.effective_from_date
          and o.placed_at <  dateadd(day, 1, c.effective_to_date)   -- effective_to is a whole day
    left join refunds r       on r.order_id = o.order_id
    left join courier_cost cc on cc.courier_id = o.courier_id
)

select
    order_id, user_id, restaurant_id, courier_id, promo_code, order_status, placed_at,
    subtotal_amount, delivery_fee, discount_amount, total_amount,
    contract_id, commission_rate,
    case when is_delivered then 'calculated'
         when order_status = 'cancelled' then 'excluded_cancelled'
         else 'pending_in_flight' end                                         as margin_status,
    iff(is_delivered, commission_rate * subtotal_amount + delivery_fee - discount_amount, null)
                                                                              as platform_revenue,
    iff(is_delivered, approved_refunds, null)                                 as approved_refunds,
    pending_refunds,
    iff(is_delivered, cost_per_delivered_order, null)                         as courier_cost_allocated,
    iff(is_delivered,
        commission_rate * subtotal_amount + delivery_fee - discount_amount
          - approved_refunds - coalesce(cost_per_delivered_order, 0),
        null)                                                                 as net_margin
from joined