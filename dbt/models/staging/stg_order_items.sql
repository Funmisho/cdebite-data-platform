select order_item_id, order_id, item_name, item_category, quantity, unit_price, line_total, created_at
from {{ source('raw', 'order_items') }}
qualify row_number() over (
    partition by order_item_id order by _sf_loaded_at desc, _sf_source_file desc) = 1