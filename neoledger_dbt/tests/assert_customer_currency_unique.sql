SELECT
    customer_id,
    currency,
    COUNT(*) AS row_count
FROM {{ ref('stg_customer_summary') }}
GROUP BY
    customer_id,
    currency
HAVING COUNT(*) > 1