select contract_id, restaurant_id, restaurant_name,
       commission_pct,                          -- percentage points, e.g. 15 means 15%
       commission_pct / 100                     as commission_rate,
       onboarding_fee,
       dateadd(day, effective_from::int, '1899-12-30'::date) as effective_from_date,
       dateadd(day, effective_to::int,   '1899-12-30'::date) as effective_to_date   -- whole day, inclusive
from {{ source('raw', 'restuarant_commission_contracts') }}
qualify _ds = max(_ds) over ()