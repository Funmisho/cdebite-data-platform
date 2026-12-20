select * from (
    select (select count(*) from {{ ref('fct_order_margin') }}) as fct_n,
           (select count(*) from {{ ref('stg_orders') }})        as stg_n
) where fct_n != stg_n