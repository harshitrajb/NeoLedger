SELECT
    customer_id,
    currency,
    COUNT(*) AS record_count
FROM {{ ref('fact_customer_currency') }}
GROUP BY customer_id, currency
HAVING COUNT(*) > 1
