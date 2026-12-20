select * from (
    select sum(t.cost) as total_cost, sum(coalesce(a.allocated, 0)) as allocated
    from (select courier_id,
                 sum(datediff('minute', shift_start_local, shift_end_local) / 60.0 * base_hourly_rate) as cost
          from {{ ref('stg_courier_shifts') }} group by 1) t
    left join (select courier_id, sum(courier_cost_allocated) as allocated
               from {{ ref('fct_order_margin') }} group by 1) a
           on a.courier_id = t.courier_id
) where abs(total_cost - allocated) > 0.01