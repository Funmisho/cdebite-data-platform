select ping_id, courier_id, order_id, ping_timestamp, received_at, latitude, longitude,
       speed_kmh, heading_deg, accuracy_m, lower(trim(courier_status)) as courier_status, battery_pct
from {{ source('raw', 'driver_gps_pings') }}
qualify row_number() over (partition by ping_id order by received_at, _sf_source_file) = 1