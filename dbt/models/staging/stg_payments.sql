select payment_id, order_id, lower(trim(payment_method)) as payment_method,
       lower(trim(payment_status)) as payment_status, amount, upper(trim(currency)) as currency,
       provider_txn_ref, attempt_number, created_at, updated_at
from {{ source('raw', 'payments') }}
qualify row_number() over (
    partition by payment_id order by updated_at desc, _sf_loaded_at desc, _sf_source_file desc) = 1