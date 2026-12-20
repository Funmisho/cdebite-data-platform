select user_id, full_name, email, phone_number, city, signup_at,
       lower(trim(account_status)) as account_status, updated_at
from {{ source('raw', 'users') }}
qualify row_number() over (
    partition by user_id order by updated_at desc, _sf_loaded_at desc, _sf_source_file desc) = 1