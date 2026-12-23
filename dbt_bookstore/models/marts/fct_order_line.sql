{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='order_line_id',
        file_format='delta',
        on_schema_change='fail'
    )
}}

with enriched as (
    select
        priced.order_line_id,
        priced.order_id,
        priced.order_timestamp,
        priced.order_date,
        priced.order_line_position,
        priced.customer_id,
        priced.book_id,
        priced.author,
        priced.quantity,
        priced.unit_price,
        priced.source_subtotal,
        priced.calculated_subtotal,
        customers.country,
        greatest(
            priced.order_loaded_at,
            priced.book_loaded_at,
            customers.loaded_at
        ) as loaded_at
    from {{ ref('int_order_lines_priced') }} as priced
    left join {{ ref('stg_customers') }} as customers
        on priced.customer_id = customers.customer_id
)
select *
from enriched
{% if is_incremental() %}
where loaded_at >= (
        select timestampadd(
            HOUR,
            -{{ var('incremental_reprocess_hours', 24) }},
            coalesce(max(loaded_at), timestamp('1900-01-01'))
        )
        from {{ this }}
    )
    or order_timestamp >= timestampadd(
        DAY,
        -{{ var('late_arriving_lookback_days', 7) }},
        current_timestamp()
    )
{% endif %}
