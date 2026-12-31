{{
    config(
        materialized='incremental',
        file_format='delta',
        incremental_strategy='merge',
        unique_key=['customer_id', 'currency'],
        on_schema_change='sync_all_columns'
    )
}}

SELECT
    customer_id,
    currency,
    transaction_count,
    total_transaction_amount,
    transaction_types
FROM {{ ref('stg_customer_summary') }}
