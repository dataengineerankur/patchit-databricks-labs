# Security

## Never commit secrets

- Do **not** put AWS access keys, Snowflake passwords, or connection strings in Git.
- Use **environment variables**, **AWS Secrets Manager**, or **SSM Parameter Store** (encrypted).

## If credentials were exposed

If keys or passwords appeared in chat, logs, or tickets:

1. **AWS:** IAM → Users/keys → **Deactivate and delete** the access key; create a new one.
2. **Snowflake:** Users → **PATCHIT** → reset password; review **query history** for misuse.
3. Rotate any **Snowflake RSA key** or **programmatic tokens** if applicable.

This repository contains **only placeholders** (`YOUR_*`, `changeme`).
