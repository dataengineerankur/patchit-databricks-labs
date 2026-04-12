-- Gold: analytic-ready dimension
{{ config(materialized='table', schema='GOLD') }}

SELECT
    customer_id,
    customer_code,
    full_name,
    email,
    country,
    created_at,
    CURRENT_TIMESTAMP() AS dbt_refreshed_at
FROM {{ ref('silver_customers') }}
