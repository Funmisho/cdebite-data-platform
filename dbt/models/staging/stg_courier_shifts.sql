select shift_id, courier_id, city, lower(trim(vehicle_type)) as vehicle_type,
       dateadd(second, round(shift_start_ts * 86400)::int, '1899-12-30'::timestamp_ntz) as shift_start_local,
       dateadd(second, round(shift_end_ts   * 86400)::int, '1899-12-30'::timestamp_ntz) as shift_end_local,
       base_hourly_rate, peak_bonus_per_order
from {{ source('raw', 'courier_shifts_incentives') }}
qualify _ds = max(_ds) over ()