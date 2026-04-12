-- Silver: dedupe / quality rules (example: latest load wins)
{{ config(materialized='view', schema='SILVER') }}

WITH ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY customer_id
            ORDER BY landed_at DESC NULLS LAST
        ) AS rn
    FROM {{ ref('bronze_customers') }}
    WHERE customer_id IS NOT NULL
)
SELECT
    customer_id,
    customer_code,
    full_name,
    email,
    country,
    created_at,
    landed_at
FROM ranked
WHERE rn = 1
