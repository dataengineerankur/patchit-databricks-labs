# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # Product Affinity Matrix
# MAGIC
# MAGIC Computes pairwise product co-purchase affinity scores using market basket analysis.
# MAGIC Writes to `analytics.product_affinity_matrix` Delta table for recommendation engine.
# MAGIC
# MAGIC **Owner:** Data Science — Product Intelligence
# MAGIC **Schedule:** Nightly at 03:00 UTC
# MAGIC **Job:** patchit-product-affinity-matrix (id=273581562063348)

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from datetime import datetime, timedelta

# COMMAND ----------

try:
    run_date = dbutils.widgets.get("run_date")  # type: ignore[name-defined]
except Exception:
    run_date = (datetime.utcnow() - timedelta(days=1)).strftime("%Y-%m-%d")

print(f"[product_affinity_matrix] run_date={run_date}")

# COMMAND ----------

spark = SparkSession.builder.getOrCreate()

# COMMAND ----------

# ---------- LOAD PRODUCT CATALOG ----------

products_df = spark.sql("""
    SELECT
        product_id,
        product_name,
        sku,
        unit_price,
        supplier_id
    FROM analytics.product_catalog
""")

# COMMAND ----------

# ---------- BUILD AFFINITY FEATURES ----------
# BUG: References 'product_category' which was removed in the Feb 2026 product catalog
# schema migration. The column was split into 'category_l1' and 'category_l2'.
# Fix: Use COALESCE(category_l1, 'Uncategorized') instead of product_category

orders_df = spark.sql("""
    SELECT
        o.order_id,
        o.customer_id,
        oi.product_id,
        p.product_name,
        COALESCE(p.category_l1, 'Uncategorized') AS product_category,
        oi.quantity,
        oi.unit_price
    FROM analytics.order_items oi
    JOIN analytics.orders o ON oi.order_id = o.order_id
    JOIN analytics.product_catalog p ON oi.product_id = p.product_id
    WHERE o.order_date >= DATEADD(day, -90, CURRENT_DATE())
""")

# COMMAND ----------

# ---------- COMPUTE CO-PURCHASE PAIRS ----------

basket_df = orders_df.groupBy("order_id", "product_category").agg(
    F.collect_set("product_id").alias("products_in_basket")
)

affinity_df = (
    basket_df.select("order_id", F.explode("products_in_basket").alias("product_a"))
    .join(
        basket_df.select("order_id", F.explode("products_in_basket").alias("product_b")),
        on="order_id"
    )
    .filter(F.col("product_a") < F.col("product_b"))
    .groupBy("product_a", "product_b")
    .agg(F.count("*").alias("co_purchase_count"))
)

# COMMAND ----------

# ---------- WRITE OUTPUT ----------

affinity_df.write.format("delta").mode("overwrite").saveAsTable("analytics.product_affinity_matrix")
print(f"[product_affinity_matrix] wrote {affinity_df.count()} affinity pairs")
