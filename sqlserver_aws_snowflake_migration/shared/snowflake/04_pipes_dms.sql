-- Snowpipe for DMS Parquet landing (tune path + column list to match DMS output).
USE ROLE SYSADMIN;
USE SCHEMA RAW_MSSQL;

CREATE OR REPLACE PIPE PIPE_DMS_SNOWCONVERT_CUSTOMERS
  AUTO_INGEST = TRUE
  AWS_SNS_TOPIC_ARN = 'arn:aws:sns:REGION:ACCOUNT:snowpipe-dms-mssql'
AS
COPY INTO RAW_MSSQL.DMS_CUSTOMERS
FROM @STG_MSSQL_DMS/SnowConvertStressDB/dbo/Customers/
FILE_FORMAT = (TYPE = PARQUET)
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
ON_ERROR = CONTINUE;

-- Create SNS → SQS → Snowflake notifications on the DMS bucket (separate from Glue bucket).
