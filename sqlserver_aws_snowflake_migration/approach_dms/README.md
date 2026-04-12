# Approach A — AWS DMS → S3 (dedicated bucket) → Snowpipe → Snowflake

## When to choose DMS

- **Change Data Capture (CDC)** with minimal custom code.
- **Near real-time** replication after initial full load.
- Team already operates DMS for other RDBMS sources.

## SQL Server source (lab)

| Setting | Example |
|---------|---------|
| Engine | Microsoft SQL Server (on-prem / EC2 / RDS SQL Server) |
| Server | `your-sql-host` or NLB DNS |
| Port | `1433` |
| Databases | `SnowConvertStressDB`, `LabERP_DB`, `LabCRM_DB`, `LabInventory_DB` |
| Auth | SQL auth user with `db_datareader` + `VIEW DEFINITION` (CDC needs more — see below) |

### CDC requirements (SQL Server)

- Enable **CDC** per database: `EXEC sys.sp_cdc_enable_db;` then `sp_cdc_enable_table` for tables to capture.
- DMS uses **MS-CDC** or **backup log** mode depending on edition; for **SQL Server Standard**, prefer **full load + CDC** with MS-CDC where supported.
- Azure SQL Edge in Docker **is not** a supported DMS source for production; use **RDS SQL Server** or **EC2 SQL Server** for real DMS testing.

## S3 layout (match Snowpipe)

```
s3://<DMS_BUCKET_ONLY>/
  dms/
    SnowConvertStressDB/dbo/Customers/LOAD/0001.parquet
    LabERP_DB/dbo/Employees/...
```

Align `prefix` in DMS **S3 target** with `shared/snowflake/04_pipes_dms.sql`.

## IAM

- DMS **target endpoint** role: `s3:PutObject`, `s3:DeleteObject` (optional), KMS if bucket encrypted.
- **Source endpoint**: SQL login stored in Secrets Manager recommended.

## Terraform

See `terraform/` for an **isolated** S3 bucket used **only** by DMS (never share with Glue).

## Task settings (high level)

- **Migration type:** Full load + CDC (or full load only for PoC).
- **Target:** S3, Parquet, **cdcInsertsOnly** / **cdc** as needed.
- **Table mappings:** include schemas `dbo` for each database (separate tasks per DB or combined with transformation rules).
