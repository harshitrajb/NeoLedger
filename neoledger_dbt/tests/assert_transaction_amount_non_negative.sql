SELECT *
FROM {{ ref('stg_customer_summary') }}
WHERE total_transaction_amount < 0