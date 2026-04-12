-- Snowflake storage integration for BOTH buckets (DMS + Glue).
-- Run once; replace placeholders. Requires ACCOUNTADMIN (or equivalent).

CREATE OR REPLACE STORAGE INTEGRATION S3_MSSQL_MIGRATION_INT
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = S3
  ENABLED = TRUE
  STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::YOUR_ACCOUNT_ID:role/snowflake-s3-reader'
  STORAGE_ALLOWED_LOCATIONS = (
    's3://YOUR_DMS_BUCKET_ONLY/',
    's3://YOUR_GLUE_BUCKET_ONLY/'
  );

DESC STORAGE INTEGRATION S3_MSSQL_MIGRATION_INT;
-- Use AWS_IAM_USER_ARN + EXTERNAL_ID from DESC to configure trust on the IAM role.
