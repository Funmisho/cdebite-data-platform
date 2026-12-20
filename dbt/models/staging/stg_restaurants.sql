select restaurant_id, restaurant_name, lower(trim(cuisine_type)) as cuisine_type, city,
       street_address, latitude, longitude, avg_prep_time_mins, is_active, created_at, updated_at
from {{ source('raw', 'restaurants') }}
qualify row_number() over (
    partition by restaurant_id order by updated_at desc, _sf_loaded_at desc, _sf_source_file desc) = 1