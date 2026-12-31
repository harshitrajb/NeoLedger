SELECT DISTINCT
    customer_id,
    country,
    signup_date,
    account_type,
    account_status
FROM {{ ref('stg_customer_summary') }}