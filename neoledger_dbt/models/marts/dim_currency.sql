SELECT DISTINCT
    currency
FROM {{ ref('stg_customer_summary') }}