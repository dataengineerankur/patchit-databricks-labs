"""
Airflow DAG: after S3 landing (DMS or Glue), refresh Snowflake pipes (optional) and run dbt layers.

Pattern aligned with dms-snowpipe-dbt-airflow/airflow/dags/dbt_pipeline.py.
Requires:
  - Airflow Connection snowflake_default (or custom) for SnowflakeOperator if used
  - dbt in Docker/K8s or BashOperator with venv
  - For event-driven: S3KeySensor on prefix in DMS bucket OR Glue JobSensor, then trigger dbt
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

# Optional: from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor

DEFAULT_ARGS = {
    "owner": "data-platform",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="mssql_s3_snowflake_dbt_bronze_silver_gold",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2024, 1, 1),
    schedule_interval="@hourly",
    catchup=False,
    tags=["sqlserver", "snowflake", "dbt", "mssql-migration"],
) as dag:
    # Example: wait for a Glue partition marker (Path B). Swap prefix for DMS Path A.
    # wait_s3 = S3KeySensor(
    #     task_id="wait_glue_customers_parquet",
    #     bucket_key="glue/mssql/SnowConvertStressDB/dbo_Customers/ingest_date={{ ds }}/_SUCCESS",
    #     bucket_name="YOUR_GLUE_BUCKET_ONLY",
    #     aws_conn_id="aws_default",
    #     timeout=3600,
    # )

    dbt_deps = BashOperator(
        task_id="dbt_deps",
        bash_command="cd /opt/dbt/mssql_migration && dbt deps",
    )

    dbt_run_bronze = BashOperator(
        task_id="dbt_run_bronze",
        bash_command="cd /opt/dbt/mssql_migration && dbt run --select bronze",
    )

    dbt_run_silver = BashOperator(
        task_id="dbt_run_silver",
        bash_command="cd /opt/dbt/mssql_migration && dbt run --select silver",
    )

    dbt_run_gold = BashOperator(
        task_id="dbt_run_gold",
        bash_command="cd /opt/dbt/mssql_migration && dbt run --select gold",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command="cd /opt/dbt/mssql_migration && dbt test --select gold",
    )

    dbt_deps >> dbt_run_bronze >> dbt_run_silver >> dbt_run_gold >> dbt_test
