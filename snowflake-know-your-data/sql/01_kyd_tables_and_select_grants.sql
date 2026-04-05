-- Know Your Data — metadata + RBAC template
-- Prerequisites: role can read INFORMATION_SCHEMA in target databases and
--                typically ACCOUNTADMIN (or import) for SNOWFLAKE.ACCOUNT_USAGE.
-- Latency: ACCOUNT_USAGE can be up to ~2 hours behind.

WITH tables AS (
  SELECT
    t.table_catalog,
    t.table_schema,
    t.table_name,
    t.table_type,
    t.comment AS table_description,
    t.table_owner
  FROM information_schema.tables t
  WHERE t.table_type IN ('BASE TABLE', 'VIEW')
    AND t.table_schema NOT IN ('INFORMATION_SCHEMA')
),
grants AS (
  SELECT
    table_catalog,
    table_schema,
    name AS object_name,
    grantee_name
  FROM snowflake.account_usage.grants_to_roles
  WHERE granted_on = 'TABLE'
    AND privilege = 'SELECT'
    AND deleted_on IS NULL
)
SELECT
  t.table_catalog,
  t.table_schema,
  t.table_name,
  t.table_type,
  t.table_description,
  t.table_owner,
  g.grantee_name AS role_with_select,
  IS_ROLE_IN_SESSION(g.grantee_name) AS i_have_access_via_this_role
FROM tables t
LEFT JOIN grants g
  ON COALESCE(g.table_catalog, '') = COALESCE(t.table_catalog, '')
  AND COALESCE(g.table_schema, '') = COALESCE(t.table_schema, '')
  AND g.object_name = t.table_name
WHERE 1 = 1
  -- Example keyword prefilter (edit or remove):
  -- AND (
  --   t.table_name ILIKE '%customer%'
  --   OR t.table_description ILIKE '%customer%'
  -- )
ORDER BY
  i_have_access_via_this_role DESC NULLS LAST,
  t.table_catalog,
  t.table_schema,
  t.table_name;
