# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # Churn Risk Scorer
# MAGIC
# MAGIC Computes churn probability score per customer using RFM + behavioural features.
# MAGIC Writes results to `analytics.customer_churn_scores` Delta table.
# MAGIC
# MAGIC **Owner:** Data Science — Customer Analytics
# MAGIC **Schedule:** Nightly at 02:00 UTC
# MAGIC **Job:** patchit-churn-risk-scorer (id=410429142386960)

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType
from datetime import datetime, timedelta
import mlflow

# COMMAND ----------

try:
    run_date = dbutils.widgets.get("run_date")  # type: ignore[name-defined]
except Exception:
    run_date = (datetime.utcnow() - timedelta(days=1)).strftime("%Y-%m-%d")

print(f"[churn_risk_scorer] run_date={run_date}")

# COMMAND ----------

spark = SparkSession.builder.getOrCreate()

# COMMAND ----------

# ---------- LOAD CUSTOMER DATA ----------

customers_df = spark.sql("""
    SELECT
        customer_id,
        signup_date,
        total_orders,
        avg_order_value,
        last_purchase_date
    FROM analytics.customer_profile
    WHERE is_active = true
""")

# COMMAND ----------

# ---------- FEATURE ENGINEERING ----------
# BUG: References 'customer_tenure_days' which does not exist in source data.
# The column was renamed to 'days_since_signup' in the Jan 2026 schema migration.
# Fix: Replace customer_tenure_days with DATEDIFF(current_date(), signup_date)

features_df = customers_df.select(
    "customer_id",
    "total_orders",
    "avg_order_value",
    F.datediff(F.current_date(), F.col("signup_date")).alias("customer_tenure_days"),
    F.datediff(F.current_date(), F.col("last_purchase_date")).alias("days_since_last_purchase"),
    (F.col("total_orders") / F.datediff(F.current_date(), F.col("signup_date"))).alias("order_frequency"),
)

# COMMAND ----------

# ---------- SCORE COMPUTATION ----------

scored_df = features_df.withColumn(
    "churn_score",
    (
        F.lit(0.4) * (F.col("days_since_last_purchase") / 365.0)
        - F.lit(0.3) * (F.col("order_frequency"))
        - F.lit(0.2) * (F.col("avg_order_value") / 1000.0)
        + F.lit(0.1) * (F.lit(1.0) / (F.col("customer_tenure_days") + F.lit(1)))
    ).cast(DoubleType())
)

# COMMAND ----------

# ---------- WRITE OUTPUT ----------

scored_df.write.format("delta").mode("overwrite").saveAsTable("analytics.customer_churn_scores")
print(f"[churn_risk_scorer] wrote {scored_df.count()} rows to analytics.customer_churn_scores")
