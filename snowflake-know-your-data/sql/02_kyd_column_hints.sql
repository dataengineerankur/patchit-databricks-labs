-- Optional: column names + comments to enrich "know your data" search
-- Run in a database where you have USAGE on schemas.

SELECT
  c.table_catalog,
  c.table_schema,
  c.table_name,
  c.column_name,
  c.data_type,
  c.comment AS column_description
FROM information_schema.columns c
WHERE c.table_schema NOT IN ('INFORMATION_SCHEMA')
  -- AND c.table_catalog = 'MY_DB'
  AND (
    c.column_name ILIKE '%keyword%'
    OR c.comment ILIKE '%keyword%'
  )
ORDER BY c.table_catalog, c.table_schema, c.table_name, c.ordinal_position;
