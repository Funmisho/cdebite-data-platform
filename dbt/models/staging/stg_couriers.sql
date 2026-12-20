select courier_id, full_name, phone_number, city, lower(trim(vehicle_type)) as vehicle_type, created_at
from {{ source('raw', 'couriers') }}
qualify row_number() over (
    partition by courier_id order by _ds desc, _sf_loaded_at desc, _sf_source_file desc) = 1