-- Snowpipe for Glue-written Parquet (partitioned by ingest_date).
USE ROLE SYSADMIN;
USE SCHEMA RAW_MSSQL;

CREATE OR REPLACE PIPE PIPE_GLUE_SNOWCONVERT_CUSTOMERS
  AUTO_INGEST = TRUE
  AWS_SNS_TOPIC_ARN = 'arn:aws:sns:REGION:ACCOUNT:snowpipe-glue-mssql'
AS
COPY INTO RAW_MSSQL.DMS_CUSTOMERS
FROM @STG_MSSQL_GLUE/SnowConvertStressDB/dbo_Customers/
FILE_FORMAT = (TYPE = PARQUET)
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
ON_ERROR = CONTINUE;

-- Use a different RAW table if both paths load in parallel (e.g. GLUE_CUSTOMERS_RAW).
