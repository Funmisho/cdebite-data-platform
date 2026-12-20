select order_id, subtotal_amount, delivery_fee, discount_amount, total_amount
from {{ ref('stg_orders') }}
where abs(total_amount - (subtotal_amount + delivery_fee - discount_amount)) > 0.005