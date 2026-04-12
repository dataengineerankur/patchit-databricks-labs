# SQL Server → AWS → Snowflake (dual landing) + dbt + Airflow

Reference implementation for migrating **multiple SQL Server databases** (see `sqlserver_migration_test/`) to **Snowflake** with two alternative **S3 landing** paths:

| Path | S3 prefix / bucket role | Best when |
|------|-------------------------|-----------|
| **A — DMS** | Dedicated bucket `*-mssql-dms-*` | Ongoing **CDC**, minimal code, managed replication |
| **B — Glue** | Separate bucket `*-mssql-glue-*` | Heavy **ETL/transform** before lake, custom partitioning |

**Shared downstream (same for both):** Snowflake **external stage** (per bucket) → **Snowpipe** → **RAW** → **dbt** (bronze → silver → gold) → **Airflow** orchestration.

## Repository layout

```
sqlserver_aws_snowflake_migration/
├── README.md                          ← this file
├── docs/
│   └── Migration_Architecture_Design.html   ← visual design (open in browser)
├── infra/
│   ├── aws-cdk/                       ← CDK: dual S3 buckets, SNS, DMS CDC (optional), S3 Terraform state bucket
│   └── terraform/snowflake/           ← Snowflake warehouse, integration, stages, pipes
├── approach_dms/
│   ├── README.md                      ← DMS endpoints, task settings, IAM
│   └── terraform/                     ← S3 + optional DMS scaffolding
├── approach_glue/
│   ├── README.md
│   ├── scripts/
│   │   └── glue_sqlserver_to_s3.py    ← PySpark JDBC extract → Parquet (+ incremental)
│   └── terraform/                     ← Glue job + IAM + glue bucket
├── shared/
│   ├── snowflake/                     ← stages, file formats, RAW tables, pipes
│   ├── dbt/                           ← bronze / silver / gold models
│   └── airflow/
│       └── dags/
│           └── mssql_migration_pipeline.py
```

## Related projects

- **SQL Server lab (source):** `../sqlserver_migration_test/` — four databases, tables, procedures, triggers.
- **Prior art (Postgres path):** `../dms-snowpipe-dbt-airflow/` — same Snowpipe + dbt + Airflow shape; swap source engine and keep S3 layout conventions.

## Quick start (conceptual)

1. **AWS (CDK):** from `infra/aws-cdk`, `npm install && cdk deploy patchit-mssql-migration-DataLanding` (adjust context `projectName` in `cdk.json` or `-c projectName=...`). Note **DmsBucketName** and **GlueBucketName** outputs. For DMS+CDC: `-c deployDmsCore=true -c vpcId=vpc-xxx -c dmsSubnetIds=subnet-a,subnet-b -c dmsSecurityGroupIds=sg-xxx`.
2. **Snowflake creds secret:** create Secrets Manager secret `<projectName>/snowflake/creds` (JSON): `account`, `user`, `role`, `password`, `dms_bucket`, `glue_bucket`, `storage_iam_role_arn`, optional `snowflake_region`. Never commit this file.
3. **IAM for storage integration:** create an IAM role Snowflake can assume; allow S3 read on both buckets; after first Terraform apply, run `DESC STORAGE INTEGRATION S3_MSSQL_MIGRATION_INT` and set the role trust to `STORAGE_AWS_IAM_USER_ARN` + external id (see `infra/terraform/snowflake/README.md`).
4. **CI/CD:** use **GitHub Actions** (see below). `cdk deploy …-Cicd` only creates the **Terraform state S3 bucket** (stack name kept for backward compatibility).
5. Configure **DMS** (path A) **or** schedule **Glue** (path B); never share buckets between paths.
6. Optionally run **shared/snowflake/*.sql** for hand-crafted objects; Terraform already creates stages/pipes/tables under `infra/terraform/snowflake/`.
7. Point **dbt** `profiles.yml` at Snowflake; run `dbt run` from `shared/dbt`.
8. Install **Airflow** DAG from `shared/airflow/dags/` (adjust connections); use it to **refresh pipes** or orchestrate Glue/DMS.

#### What is the Terraform state bucket?

Terraform records **what it created** (Snowflake objects, etc.) in a **state file**. Storing that file in **S3** (versioned, encrypted) lets CI (GitHub Actions) and your laptop share one source of truth and avoid duplicate creates. The CDK stack `*-Cicd` now provisions **only** that bucket; set GitHub secret `TF_STATE_BUCKET` to the stack output **TfStateBucketName**.

### GitHub Actions (push/merge → deploy)

Workflow: [`.github/workflows/mssql-migration-infra.yml`](../../.github/workflows/mssql-migration-infra.yml) at the **repo root** (this monorepo).

**Why no CodeBuild?** The workflow uses **GitHub-hosted runners** (`ubuntu-latest`). Each step runs in that environment: `npm ci`, `npx cdk deploy`, `terraform init/apply`. That is the same *kind* of work CodeBuild would do, but the **compute is GitHub’s**, not AWS CodeBuild. You can later swap to CodeBuild + GitHub source if you want builds inside your VPC.

| Event | What runs |
|--------|-----------|
| **PR** to `main` / `master` | `cdk synth`, `terraform fmt -check`, `terraform validate` (no AWS changes) |
| **Push** to `main` / `master` | `cdk deploy --all`, then `terraform apply` for Snowflake (reads `<project>/snowflake/creds` from **Secrets Manager**) |

**GitHub secrets:** `AWS_ROLE_ARN` (OIDC role), `AWS_REGION`, `TF_STATE_BUCKET` (name from CloudFormation output **TfStateBucketName** on stack `<project>-Cicd`), optional `MSSQL_PROJECT_NAME` (defaults to `patchit-mssql-migration`).

**IAM for the OIDC role:** allow CDK/CloudFormation deploy and `secretsmanager:GetSecretValue` on `arn:...:secret:<project>/snowflake/creds*`, plus S3 access to the Terraform state bucket.

**Adding a new S3 bucket for another Glue job:** change CDK (see question below), update Secrets Manager JSON / Terraform variables if Snowflake must read that bucket, then merge to `main` so this workflow redeploys.

## Important notes

- **Procedures / triggers** do not migrate as executable logic via DMS/Glue — only **data** (and optionally **DDL** via separate tools). This repo documents **data plane** replication; translate logic in **dbt/Snowflake** or application layers.
- Replace all `YOUR_*` placeholders in SQL/Terraform before apply.
