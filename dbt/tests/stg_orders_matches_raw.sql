select r.n_raw, s.n_stg
from (select count(distinct order_id) as n_raw from {{ source('raw', 'orders') }}) r
cross join (select count(*) as n_stg from {{ ref('stg_orders') }}) s
where r.n_raw != s.n_stg