# Approach B — AWS Glue → S3 (separate bucket) → Snowpipe → Snowflake

## When to choose Glue

- Need **Python/SQL transforms**, joins, or **data quality** before landing files.
- **Burst** ETL cheaper than always-on DMS for low-frequency loads.
- Prefer **Spark** ecosystem and **Glue Data Catalog** integration.

## Isolation rule

Use **only** the bucket created in `approach_glue/terraform/`. **Do not** point DMS at this bucket.

## JDBC driver for SQL Server

1. Upload **mssql-jdbc** JAR to S3 (e.g. `s3://<libs>/jars/mssql-jdbc-12.x.jar`).
2. Glue job **Dependent JARs path** → that S3 URI.
3. Connection **URL** example: `jdbc:sqlserver://host:1433;databaseName=SnowConvertStressDB`

## Job pattern

`scripts/glue_sqlserver_to_s3.py` reads tables with **parallel JDBC** (partition column), writes **Snappy Parquet** with hive-style keys:

`s3://<GLUE_BUCKET>/glue/mssql/<database>/<table>/ingest_date=YYYY-MM-DD/`

**Incremental load:** pass optional Glue argument `--INCREMENTAL_COLUMN` (e.g. primary key or `updated_at`). The job keeps `glue/mssql/_watermarks/...json` in the **same bucket** and uses **append** writes instead of overwrite. Grant the job role `s3:GetObject` / `s3:PutObject` on `glue/mssql/_watermarks/*`.

Adjust `shared/snowflake/06_pipes_glue.sql` `PATTERN` to match (or use Terraform pipes under `infra/terraform/snowflake/`).

## Cost notes

- **Glue** charges DPU × minutes; use **G.1X** workers and **job bookmarks** for incremental.
- For **many small tables**, batch or use **parallel jobs** with autoscaling max cap.
