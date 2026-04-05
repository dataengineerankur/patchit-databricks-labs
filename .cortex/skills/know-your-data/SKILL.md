---
name: know-your-data
description: Semantic data discovery with RBAC awareness — map natural-language questions to tables/views and show which session roles grant SELECT.
tools:
- snowflake_sql_execute
- snowflake_object_search
---

# When to use this skill

- The user asks where data lives in plain language (for example customer churn, NPS, orders, invoices).
- They want to know **which tables or views** might hold that data and **whether their current Snowflake session can SELECT** them.
- They need **next steps** when they lack access (which roles hold the grant, who likely owns the object).

# What you must deliver

1. A **short interpretation** of the user’s intent (1–2 sentences).
2. A **ranked list of candidate objects** (`database.schema.object`) with:
   - Table or view type
   - `COMMENT` / description when present
   - **Access:** for each candidate, state clearly if **any role in the current session** can `SELECT` it, using the SQL pattern below.
3. If nothing matches, widen search (synonyms, related domains) and say what you tried.
4. **Safe SQL only:** read-only queries; no DDL/DML unless the user explicitly asks for something else.

# Core SQL pattern (run via Snowflake tool)

Join catalog metadata with **account-level grant history**. `ACCOUNT_USAGE` can lag by **up to ~2 hours**.

Use `INFORMATION_SCHEMA.TABLES` (and optionally `INFORMATION_SCHEMA.COLUMNS` for column-level hints). Join grants like this:

```sql
-- Template: discover tables + SELECT grants; session-aware access flags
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
    grantee_name,
    privilege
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
WHERE 1=1
  -- Add narrow filters here first (catalog/schema/keywords) to keep result sets small:
  -- AND (t.table_name ILIKE '%keyword%' OR t.table_description ILIKE '%keyword%')
ORDER BY
  i_have_access_via_this_role DESC NULLS LAST,
  t.table_catalog, t.table_schema, t.table_name;
```

### Optional: column-level hints

When the user cares about **specific measures or dimensions**, also query `information_schema.columns` for matching `column_name` or `comment`, then merge mentally with table results.

### Semantic ranking (Cortex Search)

If the account has **Cortex Search** over a metadata table or view, prefer it to filter or rank by meaning. If not available:

1. Pull a **bounded** candidate set (filter by schema, database, or `ILIKE` on name/comment).
2. **Rank semantically in your reasoning** from the user’s question (do not fabricate objects).

# Access the user does not have

When `SELECT` exists for other roles but **no `IS_ROLE_IN_SESSION` is true**:

- List **grantee roles** that have `SELECT` (from `grants_to_roles`) so the user knows what to request.
- Mention **object owner** (`table_owner`) when present as a starting point for data governance / access requests.
- Recommend they use their org’s access process (ticket, group, etc.); do not suggest bypassing controls.

# Examples

## Example 1

**User:** `$know-your-data I need customer churn data`

**You:** Run the template with filters for `customer`, `churn`, `subscription`, `cancel`, `attrition` on `table_name`, `table_description`, and relevant columns. Present top matches with access flags and a suggested `SELECT` only for objects the session can read.

## Example 2

**User:** `$know-your-data Where is revenue reported?`

**You:** Search fact/revenue/orders/ledger patterns; prefer `VIEW` objects that look like marts; explain tradeoffs if multiple layers exist (raw vs curated).

# Guardrails

- Never print secrets, tokens, or private keys.
- Do not assume the user is `ACCOUNTADMIN`; behavior must make sense for least-privilege roles.
- If `snowflake.account_usage` is not visible, say so and fall back to `information_schema` + explain that RBAC analysis is incomplete.
