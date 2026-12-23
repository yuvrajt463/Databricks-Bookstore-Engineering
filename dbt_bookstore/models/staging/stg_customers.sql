select
    cast(customer_id as string) as customer_id,
    cast(country as string) as country,
    cast(_loaded_at as timestamp) as loaded_at
from {{ source('bookstore_silver', 'customers_silver') }}
