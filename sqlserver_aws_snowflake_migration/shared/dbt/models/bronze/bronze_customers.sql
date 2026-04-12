-- Bronze: typed view over RAW (handle DMS metadata columns if present)
{{ config(materialized='view', schema='BRONZE') }}

SELECT
    TRY_TO_NUMBER(NULLIF(TRIM(CUSTOMERID::VARCHAR), '')) AS customer_id,
    NULLIF(TRIM(CUSTOMERCODE::VARCHAR), '')          AS customer_code,
    NULLIF(TRIM(FULLNAME::VARCHAR), '')               AS full_name,
    NULLIF(TRIM(EMAIL::VARCHAR), '')                  AS email,
    NULLIF(TRIM(COUNTRY::VARCHAR), '')                AS country,
    TRY_TO_TIMESTAMP_NTZ(CREATEDAT::VARCHAR)          AS created_at,
    LOAD_TIMESTAMP                                     AS landed_at
FROM {{ source('raw_mssql', 'DMS_CUSTOMERS') }}
