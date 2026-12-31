SELECT *
FROM {{ ref('fact_customer_currency') }}
WHERE total_transaction_amount < 0
