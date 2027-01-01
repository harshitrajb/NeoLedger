{% if target.type == 'databricks' %}

SELECT
    customer_id,
    currency,
    transaction_count,
    total_transaction_amount,
    transaction_types,
    country,
    signup_date,
    account_type,
    account_status
FROM workspace.neoledger.gold_customer_summary

{% elif target.type == 'snowflake' %}

SELECT
    customer_id,
    currency,
    transaction_count,
    total_transaction_amount,
    transaction_types,
    country,
    signup_date,
    account_type,
    account_status
FROM {{ source('neoledger', 'gold_customer_summary') }}

{% endif %}
