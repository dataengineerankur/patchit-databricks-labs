# Know Your Data — Cortex Code skill + Snowflake setup

This folder adds a **Cortex Code** skill (`know-your-data`) that implements the flow from the Snowflake builder posts: **natural-language data discovery** combined with **SELECT privilege awareness** using `INFORMATION_SCHEMA` and `SNOWFLAKE.ACCOUNT_USAGE.GRANTS_TO_ROLES`.

Your **secondary account** connection values from Snowsight (example fields) map like this:

| Snowsight field | Use in `connections.toml` |
|-----------------|---------------------------|
| Account identifier | `account = "WBZTWSY-KH99814"` |
| Login name | `user = "PATCHIT"` |
| Warehouse | `warehouse = "COMPUTE_WH"` (or your default) |
| Role | `role = "ACCOUNTADMIN"` (use a least-privilege role in production) |

**Security:** Do not commit `~/.snowflake/connections.toml`, passwords, or PATs. Use `connections.secondary.example.toml` as a template only.

---

## 1. Install Cortex Code CLI

Follow Snowflake’s guide: [Get Started with Cortex Code CLI](https://docs.snowflake.com/en/developer-guide/snowflake-cli/cortex-code/getting-started) (or current install path for `cortex` on your OS).

Verify:

```bash
cortex --version
```

The interactive CLI uses the command **`cortex`**. Some older posts mention `coco`; if your install still aliases it, that may work the same way.

---

## 2. Add the Snowflake connection

1. Create or edit `~/.snowflake/connections.toml`.
2. Merge in the block from `connections.secondary.example.toml` (adjust `account`, `user`, `warehouse`, `role`, auth).
3. Lock down permissions:

```bash
chmod 600 ~/.snowflake/connections.toml
```

Use **external browser** SSO or a **Programmatic Access Token (PAT)** as described in Snowflake docs.

---

## 3. Install the skill in this project

The skill lives at:

```text
.cortex/skills/know-your-data/SKILL.md
```

Cortex Code loads project skills from **`.cortex/skills/`** when you start the CLI in this repository (or pass `-w` to this path).

Optional copy for all projects (user scope):

```bash
mkdir -p ~/.snowflake/cortex/skills/know-your-data
cp .cortex/skills/know-your-data/SKILL.md ~/.snowflake/cortex/skills/know-your-data/SKILL.md
```

---

## 4. Run Cortex Code against the secondary connection

From the **repository root** (`nws`):

```bash
cd /path/to/this/repo
cortex -w . -c secondary_lab
```

(In the example file the connection is named `secondary_lab` inside `[connections.secondary_lab]` — if you rename it, use your name after `-c`.)

Inside the session:

1. List skills: `/skill list`
2. Invoke: `$know-your-data I need customer churn data`

Or one-shot (non-interactive):

```bash
cortex -w . -c secondary_lab -p '$know-your-data I need customer churn data'
```

Approve SQL execution when prompted so the agent can run the discovery queries.

---

## 5. Validate SQL directly in Snowsight (optional)

Run `sql/01_kyd_tables_and_select_grants.sql` and `sql/02_kyd_column_hints.sql` in a Worksheet to confirm:

- You can read `SNOWFLAKE.ACCOUNT_USAGE.GRANTS_TO_ROLES`.
- `IS_ROLE_IN_SESSION` behaves as expected for your roles.

---

## 6. Push to git (this repo)

From the repo root:

```bash
git add .cortex snowflake-know-your-data
git status
git commit -m "Add Cortex Code know-your-data skill and secondary Snowflake connection template"
git push origin <your-branch>
```

Use your real remote and branch. Nothing in this commit should contain secrets.

---

## 7. Cortex Search (optional, for stronger “semantic” matching)

The skill explains how to **rank** results when Cortex Search is not present. To mirror the diagrams that show “Cortex Search semantic filter”:

1. Materialize a metadata table or view (tables + comments + optional column text).
2. Create a **Cortex Search Service** on that object (Snowflake documentation for `CREATE CORTEX SEARCH SERVICE`).
3. Extend the skill instructions or add a tool/MCP hook if your team standardizes on a specific search service name.

---

## Troubleshooting

| Issue | What to check |
|--------|----------------|
| Skill not listed | Path is `.cortex/skills/know-your-data/SKILL.md`, restart `cortex`, run `/skill list` |
| `ACCOUNT_USAGE` access denied | Use a role allowed to read account views, or narrow skill to `INFORMATION_SCHEMA` only |
| Stale grants | `GRANTS_TO_ROLES` can lag; mention that in answers |
| No rows | User may lack `USAGE` on databases — metadata is visibility-scoped |

---

## Files

| Path | Purpose |
|------|---------|
| `.cortex/skills/know-your-data/SKILL.md` | Cortex Code skill |
| `snowflake-know-your-data/connections.secondary.example.toml` | Connection template |
| `snowflake-know-your-data/sql/*.sql` | Worksheet-ready queries |
