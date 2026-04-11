"""
Product Affinity Matrix — Databricks PySpark Job
=================================================
Builds a product-to-product affinity matrix and per-user recommendations
using ALS (Alternating Least Squares) collaborative filtering.

Widget / CLI params
-------------------
catalog          : Catalog name                        (default: hive_metastore)
schema           : Target schema                       (default: patchit_labs)
output_table     : Recommendations table               (default: product_recommendations)
min_support      : Min co-purchase count to retain     (default: 2)
als_rank         : ALS rank (latent factors)           (default: 20)
als_reg_param    : ALS regularisation                  (default: 0.1)
als_alpha        : ALS confidence scaling factor       (default: 1.0)
top_n_products   : Top-N similar products per product  (default: 5)
top_n_users      : Top-N recommendations per user      (default: 10)
"""

import logging
import sys
import math
import itertools
from typing import List, Optional, Tuple

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType,
    TimestampType, LongType, FloatType
)
from pyspark.sql.window import Window
from pyspark.ml.recommendation import ALS, ALSModel
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.ml.feature import StringIndexer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
logger = logging.getLogger("product_affinity_matrix")


# ---------------------------------------------------------------------------
# Spark session
# ---------------------------------------------------------------------------

def get_spark() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName("patchit_product_affinity_matrix")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.shuffle.partitions", "200")
        .config("spark.ml.als.intermediateStorageLevel", "MEMORY_AND_DISK")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


# ---------------------------------------------------------------------------
# Widget / arg parsing
# ---------------------------------------------------------------------------

def resolve_params(spark: SparkSession) -> dict:
    try:
        from pyspark.dbutils import DBUtils
        dbutils = DBUtils(spark)
        dbutils.widgets.text("catalog",        "hive_metastore", "Catalog")
        dbutils.widgets.text("schema",         "patchit_labs",   "Schema")
        dbutils.widgets.text("output_table",   "product_recommendations", "Output Table")
        dbutils.widgets.text("min_support",    "2",   "Min Co-purchase Support")
        dbutils.widgets.text("als_rank",       "20",  "ALS Rank")
        dbutils.widgets.text("als_reg_param",  "0.1", "ALS RegParam")
        dbutils.widgets.text("als_alpha",      "1.0", "ALS Alpha")
        dbutils.widgets.text("top_n_products", "5",   "Top-N Similar Products")
        dbutils.widgets.text("top_n_users",    "10",  "Top-N Recommendations per User")
        params = {
            "catalog":        dbutils.widgets.get("catalog"),
            "schema":         dbutils.widgets.get("schema"),
            "output_table":   dbutils.widgets.get("output_table"),
            "min_support":    int(dbutils.widgets.get("min_support")),
            "als_rank":       int(dbutils.widgets.get("als_rank")),
            "als_reg_param":  float(dbutils.widgets.get("als_reg_param")),
            "als_alpha":      float(dbutils.widgets.get("als_alpha")),
            "top_n_products": int(dbutils.widgets.get("top_n_products")),
            "top_n_users":    int(dbutils.widgets.get("top_n_users")),
        }
        logger.info("Params from widgets: %s", params)
        return params
    except Exception:
        logger.info("dbutils unavailable — falling back to sys.argv")

    defaults = {
        "catalog":        "hive_metastore",
        "schema":         "patchit_labs",
        "output_table":   "product_recommendations",
        "min_support":    2,
        "als_rank":       20,
        "als_reg_param":  0.1,
        "als_alpha":      1.0,
        "top_n_products": 5,
        "top_n_users":    10,
    }
    for arg in sys.argv[1:]:
        if "=" in arg:
            key, val = arg.split("=", 1)
            key = key.lstrip("-")
            if key in ("min_support", "als_rank", "top_n_products", "top_n_users"):
                defaults[key] = int(val)
            elif key in ("als_reg_param", "als_alpha"):
                defaults[key] = float(val)
            elif key in defaults:
                defaults[key] = val
    logger.info("Params from argv: %s", defaults)
    return defaults


# ---------------------------------------------------------------------------
# Sample data generation
# ---------------------------------------------------------------------------

def build_sample_purchase_history(spark: SparkSession) -> DataFrame:
    """
    Generates a realistic purchase history.
    Each record: (user_id, product_id, quantity, purchase_ts)
    """
    data = [
        # User U001 — electronics + books
        ("U001", "P_LAPTOP_PRO",    2, "2024-01-05 10:00:00"),
        ("U001", "P_MOUSE_ERGO",    1, "2024-01-05 10:00:00"),
        ("U001", "P_USB_HUB",       3, "2024-01-20 14:30:00"),
        ("U001", "P_PYTHON_BOOK",   1, "2024-02-10 09:00:00"),
        ("U001", "P_HDMI_CABLE",    2, "2024-02-10 09:00:00"),
        # User U002 — kitchen + home
        ("U002", "P_COFFEE_MAKER",  1, "2024-01-08 08:00:00"),
        ("U002", "P_GRINDER",       1, "2024-01-08 08:00:00"),
        ("U002", "P_KETTLE",        1, "2024-01-22 11:00:00"),
        ("U002", "P_TOASTER",       1, "2024-02-15 10:00:00"),
        # User U003 — electronics + home
        ("U003", "P_LAPTOP_PRO",    1, "2024-01-12 13:00:00"),
        ("U003", "P_HDMI_CABLE",    1, "2024-01-12 13:00:00"),
        ("U003", "P_USB_HUB",       2, "2024-01-30 15:00:00"),
        ("U003", "P_COFFEE_MAKER",  1, "2024-02-20 08:30:00"),
        ("U003", "P_MOUSE_ERGO",    1, "2024-03-01 10:00:00"),
        # User U004 — books + stationery
        ("U004", "P_PYTHON_BOOK",   2, "2024-01-15 16:00:00"),
        ("U004", "P_ML_BOOK",       1, "2024-01-15 16:00:00"),
        ("U004", "P_NOTEBOOK_A5",   3, "2024-02-05 12:00:00"),
        ("U004", "P_PEN_SET",       2, "2024-02-05 12:00:00"),
        # User U005 — electronics + books
        ("U005", "P_LAPTOP_PRO",    1, "2024-01-18 09:00:00"),
        ("U005", "P_MOUSE_ERGO",    1, "2024-01-18 09:00:00"),
        ("U005", "P_ML_BOOK",       1, "2024-02-08 14:00:00"),
        ("U005", "P_PYTHON_BOOK",   1, "2024-02-08 14:00:00"),
        ("U005", "P_USB_HUB",       1, "2024-03-05 11:00:00"),
        # User U006 — kitchen
        ("U006", "P_COFFEE_MAKER",  1, "2024-01-25 07:30:00"),
        ("U006", "P_GRINDER",       1, "2024-01-25 07:30:00"),
        ("U006", "P_KETTLE",        1, "2024-02-12 10:00:00"),
        # User U007 — electronics + stationery
        ("U007", "P_HDMI_CABLE",    2, "2024-01-07 10:00:00"),
        ("U007", "P_USB_HUB",       1, "2024-01-07 10:00:00"),
        ("U007", "P_NOTEBOOK_A5",   2, "2024-01-28 13:00:00"),
        ("U007", "P_PEN_SET",       1, "2024-01-28 13:00:00"),
        ("U007", "P_LAPTOP_PRO",    1, "2024-03-10 09:00:00"),
        # User U008 — home + books
        ("U008", "P_TOASTER",       1, "2024-02-01 08:00:00"),
        ("U008", "P_KETTLE",        1, "2024-02-01 08:00:00"),
        ("U008", "P_ML_BOOK",       1, "2024-02-18 17:00:00"),
        ("U008", "P_PYTHON_BOOK",   1, "2024-03-02 11:00:00"),
        # User U009 — stationery + books
        ("U009", "P_PEN_SET",       3, "2024-01-10 10:00:00"),
        ("U009", "P_NOTEBOOK_A5",   4, "2024-01-10 10:00:00"),
        ("U009", "P_ML_BOOK",       2, "2024-02-20 15:00:00"),
        ("U009", "P_PYTHON_BOOK",   1, "2024-02-20 15:00:00"),
        # User U010 — all categories
        ("U010", "P_LAPTOP_PRO",    1, "2024-01-02 09:00:00"),
        ("U010", "P_COFFEE_MAKER",  1, "2024-01-02 09:00:00"),
        ("U010", "P_PYTHON_BOOK",   1, "2024-01-15 14:00:00"),
        ("U010", "P_USB_HUB",       2, "2024-02-03 10:00:00"),
        ("U010", "P_GRINDER",       1, "2024-02-03 10:00:00"),
        ("U010", "P_NOTEBOOK_A5",   2, "2024-02-25 16:00:00"),
        ("U010", "P_MOUSE_ERGO",    1, "2024-03-08 11:00:00"),
        ("U010", "P_ML_BOOK",       1, "2024-03-15 10:00:00"),
    ]
    schema = StructType([
        StructField("user_id",     StringType(),  False),
        StructField("product_id",  StringType(),  False),
        StructField("quantity",    IntegerType(), True),
        StructField("purchase_ts", StringType(),  True),
    ])
    df = spark.createDataFrame(data, schema=schema)
    df = df.withColumn("purchase_ts", F.to_timestamp(F.col("purchase_ts"), "yyyy-MM-dd HH:mm:ss"))
    return df


def build_sample_product_catalog(spark: SparkSession) -> DataFrame:
    data = [
        ("P_LAPTOP_PRO",   "Laptop Pro 15",        "Electronics",  1299.99),
        ("P_MOUSE_ERGO",   "Ergonomic Mouse",       "Electronics",  49.99),
        ("P_USB_HUB",      "USB-C Hub 7-port",      "Electronics",  39.99),
        ("P_HDMI_CABLE",   "HDMI 2.1 Cable 2m",     "Electronics",  19.99),
        ("P_COFFEE_MAKER", "Espresso Maker Pro",    "Kitchen",      199.99),
        ("P_GRINDER",      "Burr Coffee Grinder",   "Kitchen",      89.99),
        ("P_KETTLE",       "Gooseneck Kettle",      "Kitchen",      59.99),
        ("P_TOASTER",      "2-Slice Toaster",       "Kitchen",      34.99),
        ("P_PYTHON_BOOK",  "Python Cookbook 4e",    "Books",        49.99),
        ("P_ML_BOOK",      "Hands-On ML 3e",        "Books",        55.99),
        ("P_NOTEBOOK_A5",  "Dotted Notebook A5",    "Stationery",   14.99),
        ("P_PEN_SET",      "Fineliner Pen Set 12",  "Stationery",   12.99),
    ]
    schema = StructType([
        StructField("product_id",   StringType(), False),
        StructField("product_name", StringType(), True),
        StructField("category",     StringType(), True),
        StructField("price",        DoubleType(), True),
    ])
    return spark.createDataFrame(data, schema=schema)


# ---------------------------------------------------------------------------
# Data preparation helpers
# ---------------------------------------------------------------------------

def aggregate_purchase_frequency(purchases: DataFrame) -> DataFrame:
    """
    Collapse purchase history to (user_id, product_id, total_quantity).
    Serves as the implicit feedback signal.
    """
    return (
        purchases
        .groupBy("user_id", "product_id")
        .agg(
            F.sum("quantity").alias("purchase_count"),
            F.count("*").alias("transaction_count"),
            F.max("purchase_ts").alias("last_purchase_ts"),
        )
        .withColumn(
            "implicit_rating",
            F.log1p(F.col("purchase_count").cast(DoubleType()))
        )
    )


def filter_by_minimum_support(
    agg_df: DataFrame,
    min_support: int,
) -> DataFrame:
    """
    Retain only products that appear in at least min_support distinct user sessions.
    """
    product_user_counts = (
        agg_df
        .groupBy("product_id")
        .agg(F.countDistinct("user_id").alias("user_count"))
        .filter(F.col("user_count") >= min_support)
    )
    logger.info(
        "Products passing min_support=%d: %d",
        min_support,
        product_user_counts.count(),
    )
    return agg_df.join(product_user_counts.select("product_id"), "product_id", "inner")


def encode_ids(agg_df: DataFrame) -> Tuple[DataFrame, DataFrame, DataFrame]:
    """
    StringIndexer encodes user_id and product_id to integer indices required by ALS.
    Returns (encoded_df, user_index_model, product_index_model).
    """
    user_indexer = StringIndexer(
        inputCol="user_id",
        outputCol="user_id_encoded",
        handleInvalid="skip",
    ).fit(agg_df)

    product_indexer = StringIndexer(
        inputCol="product_id",
        outputCol="product_id_encoded",
        handleInvalid="skip",
    ).fit(agg_df)

    encoded = user_indexer.transform(agg_df)
    encoded = product_indexer.transform(encoded)

    encoded = encoded.withColumn("user_id_encoded",    F.col("user_id_encoded").cast(IntegerType()))
    encoded = encoded.withColumn("product_id_encoded", F.col("product_id_encoded").cast(IntegerType()))

    return encoded, user_indexer, product_indexer


def build_co_purchase_matrix(encoded_df: DataFrame) -> DataFrame:
    """
    Computes a product × product co-purchase frequency matrix.
    Two products are co-purchased if they appear in the same user's history.
    """
    product_pairs = (
        encoded_df.select("user_id", "product_id")
        .alias("a")
        .join(
            encoded_df.select("user_id", "product_id").alias("b"),
            on="user_id",
        )
        .filter(F.col("a.product_id") < F.col("b.product_id"))
        .groupBy(
            F.col("a.product_id").alias("product_a"),
            F.col("b.product_id").alias("product_b"),
        )
        .agg(F.countDistinct("user_id").alias("co_purchase_count"))
    )
    return product_pairs


# ---------------------------------------------------------------------------
# ALS model helpers
# ---------------------------------------------------------------------------

def prepare_als_input(encoded_df: DataFrame) -> Tuple[DataFrame, DataFrame]:
    als_input = encoded_df.select(
        F.col("user_id_encoded").alias("user"),
        F.col("product_id_encoded").alias("item"),
        F.col("implicit_rating").alias("rating"),
    )
    train_df, test_df = als_input.randomSplit([0.85, 0.15], seed=42)
    return train_df, test_df


def train_als_model(
    train_df: DataFrame,
    als_rank: int,
    als_reg_param: float,
    als_alpha: float,
) -> ALSModel:
    als = ALS(
        rank=als_rank,
        regParam=als_reg_param,
        alpha=als_alpha,
        userCol="user",
        itemCol="item",
        ratingCol="rating",
        implicitPrefs=True,
        coldStartStrategy="drop",
        nonnegative=True,
        seed=42,
        maxIter=20,
    )

    param_grid = (
        ParamGridBuilder()
        .addGrid(als.rank, [als_rank, max(als_rank // 2, 5)])
        .addGrid(als.regParam, [als_reg_param, als_reg_param * 2])
        .build()
    )

    evaluator = RegressionEvaluator(
        metricName="rmse",
        labelCol="rating",
        predictionCol="prediction",
    )

    cv = CrossValidator(
        estimator=als,
        estimatorParamMaps=param_grid,
        evaluator=evaluator,
        numFolds=3,
        seed=42,
    )

    logger.info("Fitting ALS model with cross-validation …")
    cv_model = cv.fit(train_df)
    best_model = cv_model.bestModel

    logger.info(
        "Best ALS params — rank=%d, regParam=%.4f",
        best_model.rank,
        best_model._java_obj.parent().getRegParam(),
    )
    return best_model


# ---------------------------------------------------------------------------
# Recommendation generation
# ---------------------------------------------------------------------------

def generate_user_recommendations(
    model: ALSModel,
    encoded_df: DataFrame,
    user_indexer,
    product_indexer,
    top_n: int,
) -> DataFrame:
    """
    Generates top-N product recommendations for every user.
    Joins back to original string IDs via the index metadata.
    """
    logger.info("Generating top-%d recommendations per user …", top_n)
    raw_recs = model.recommendForAllUsers(top_n)

    # Explode the array of (item, rating) structs
    exploded = raw_recs.select(
        F.col("user"),
        F.explode(F.col("recommendations")).alias("rec"),
    ).select(
        F.col("user"),
        F.col("rec.item").alias("item"),
        F.col("rec.rating").alias("als_score"),
    )

    # Reverse-map integer indices to original string IDs
    user_labels = spark_global().createDataFrame(
        [(i, label) for i, label in enumerate(user_indexer.labels)],
        schema=StructType([
            StructField("user",    IntegerType(), False),
            StructField("user_id", StringType(),  False),
        ]),
    )
    product_labels = spark_global().createDataFrame(
        [(i, label) for i, label in enumerate(product_indexer.labels)],
        schema=StructType([
            StructField("item",       IntegerType(), False),
            StructField("product_id", StringType(),  False),
        ]),
    )

    recs = (
        exploded
        .join(user_labels,    "user",  "left")
        .join(product_labels, "item",  "left")
        .select("user_id", "product_id", "als_score")
        .withColumn("rank", F.row_number().over(
            Window.partitionBy("user_id").orderBy(F.desc("als_score"))
        ))
        .withColumn("rec_type", F.lit("user_based"))
        .withColumn("generated_at", F.current_timestamp())
    )
    return recs


def generate_product_similarity(
    model: ALSModel,
    encoded_df: DataFrame,
    product_indexer,
    top_n: int,
) -> DataFrame:
    """
    Derives top-N similar products per product from ALS item factors
    via dot-product similarity.
    """
    logger.info("Computing top-%d similar products per product …", top_n)
    raw_item_recs = model.recommendForAllItems(top_n)

    exploded = raw_item_recs.select(
        F.col("item").alias("source_item"),
        F.explode(F.col("recommendations")).alias("rec"),
    ).select(
        F.col("source_item"),
        F.col("rec.user").alias("target_item"),
        F.col("rec.rating").alias("similarity_score"),
    )

    product_labels = spark_global().createDataFrame(
        [(i, label) for i, label in enumerate(product_indexer.labels)],
        schema=StructType([
            StructField("item",       IntegerType(), False),
            StructField("product_id", StringType(),  False),
        ]),
    )

    source_labels = product_labels.withColumnRenamed("item", "source_item").withColumnRenamed("product_id", "source_product_id")
    target_labels = product_labels.withColumnRenamed("item", "target_item").withColumnRenamed("product_id", "similar_product_id")

    sim_df = (
        exploded
        .join(source_labels, "source_item", "left")
        .join(target_labels, "target_item", "left")
        .filter(F.col("source_product_id") != F.col("similar_product_id"))
        .select("source_product_id", "similar_product_id", "similarity_score")
        .withColumn("rec_type", F.lit("item_similarity"))
        .withColumn("generated_at", F.current_timestamp())
    )
    return sim_df


# ---------------------------------------------------------------------------
# Affinity matrix computation
# ---------------------------------------------------------------------------

def compute_affinity_scores(
    encoded_df: DataFrame,
    product_indexer,
    min_support: int,
) -> DataFrame:
    """
    Computes Jaccard-based affinity between all product pairs that share
    at least min_support co-purchasing users.
    """
    logger.info("Computing Jaccard affinity matrix …")

    # Per-product user sets
    product_users = (
        encoded_df
        .select("product_id", "user_id")
        .groupBy("product_id")
        .agg(F.collect_set("user_id").alias("user_set"),
             F.countDistinct("user_id").alias("user_count"))
    )

    # Rename for self-join
    left  = product_users.withColumnRenamed("product_id", "product_a") \
                         .withColumnRenamed("user_set",   "user_set_a") \
                         .withColumnRenamed("user_count", "count_a")
    right = product_users.withColumnRenamed("product_id", "product_b") \
                         .withColumnRenamed("user_set",   "user_set_b") \
                         .withColumnRenamed("user_count", "count_b")

    pairs = left.crossJoin(right).filter(F.col("product_a") < F.col("product_b"))

    # Jaccard = |A ∩ B| / |A ∪ B|
    pairs = pairs.withColumn(
        "intersection_size",
        F.size(F.array_intersect(F.col("user_set_a"), F.col("user_set_b"))).cast(DoubleType())
    ).withColumn(
        "union_size",
        (F.col("count_a") + F.col("count_b") -
         F.size(F.array_intersect(F.col("user_set_a"), F.col("user_set_b")))).cast(DoubleType())
    ).withColumn(
        "jaccard_affinity",
        F.when(F.col("union_size") > 0, F.col("intersection_size") / F.col("union_size"))
         .otherwise(F.lit(0.0))
    ).filter(F.col("intersection_size") >= min_support)

    return pairs.select(
        "product_a", "product_b",
        "intersection_size", "union_size", "jaccard_affinity"
    )


# ---------------------------------------------------------------------------
# Globals (Spark handle for label DataFrames)
# ---------------------------------------------------------------------------
_spark_ref: Optional[SparkSession] = None

def spark_global() -> SparkSession:
    return _spark_ref


# ---------------------------------------------------------------------------
# Persist outputs
# ---------------------------------------------------------------------------

def write_recommendations(
    spark: SparkSession,
    user_recs: DataFrame,
    product_sim: DataFrame,
    affinity: DataFrame,
    catalog: str,
    schema: str,
    output_table: str,
) -> None:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")

    # ---- user-based recommendations ----
    user_table = f"{catalog}.{schema}.{output_table}_user"
    logger.info("Writing user recommendations → %s", user_table)
    (
        user_recs.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(user_table)
    )
    spark.sql(f"OPTIMIZE {user_table}")

    # ---- item-similarity table ----
    item_table = f"{catalog}.{schema}.{output_table}_item_similarity"
    logger.info("Writing item similarity → %s", item_table)
    (
        product_sim.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(item_table)
    )
    spark.sql(f"OPTIMIZE {item_table}")

    # ---- affinity matrix ----
    affinity_table = f"{catalog}.{schema}.{output_table}_affinity"
    logger.info("Writing affinity matrix → %s", affinity_table)
    (
        affinity.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(affinity_table)
    )
    spark.sql(f"OPTIMIZE {affinity_table}")

    logger.info(
        "Output summary — user_recs: %d rows | item_sim: %d rows | affinity: %d rows",
        spark.table(user_table).count(),
        spark.table(item_table).count(),
        spark.table(affinity_table).count(),
    )


# ---------------------------------------------------------------------------
# Encoded ID helper — called after encode_ids() to prepare ALS-ready view
# ---------------------------------------------------------------------------

def prepare_als_ready_view(encoded_df: DataFrame) -> DataFrame:
    """
    Renames the encoded product column to 'item' for ALS compatibility
    and returns the cleaned DataFrame.
    """
    renamed = encoded_df.withColumnRenamed("product_id_encoded", "item")
    return renamed.select(
        F.col("user_id_encoded").alias("user"),
        F.col("product_id_encoded"),            # still references pre-rename name
        F.col("implicit_rating").alias("rating"),
    )


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main() -> None:
    global _spark_ref

    spark = get_spark()
    _spark_ref = spark
    params = resolve_params(spark)

    catalog        = params["catalog"]
    schema         = params["schema"]
    output_table   = params["output_table"]
    min_support    = params["min_support"]
    als_rank       = params["als_rank"]
    als_reg_param  = params["als_reg_param"]
    als_alpha      = params["als_alpha"]
    top_n_products = params["top_n_products"]
    top_n_users    = params["top_n_users"]

    # Load or generate purchase data
    try:
        purchases = spark.table(f"{catalog}.{schema}.orders")
        logger.info("Loaded orders table from catalog.")
    except Exception as e:
        logger.warning("Could not load orders table (%s) — using inline sample data.", e)
        purchases = build_sample_purchase_history(spark)

    product_catalog = build_sample_product_catalog(spark)

    # Aggregate
    agg_df = aggregate_purchase_frequency(purchases)
    logger.info("Aggregated purchase frequency: %d user-product pairs", agg_df.count())

    # Filter by support
    agg_df = filter_by_minimum_support(agg_df, min_support)

    # Encode string IDs to integers
    encoded_df, user_indexer, product_indexer = encode_ids(agg_df)
    encoded_df.cache()
    logger.info("Encoded schema: %s", encoded_df.schema.simpleString())

    # Affinity matrix (Jaccard)
    affinity_df = compute_affinity_scores(encoded_df, product_indexer, min_support)
    logger.info("Affinity pairs computed: %d", affinity_df.count())
    affinity_df.show(10, truncate=False)

    # ALS training — prepare train/test
    als_input, test_df = prepare_als_input(encoded_df)
    als_model = train_als_model(als_input, als_rank, als_reg_param, als_alpha)

    # Evaluate on held-out set
    test_predictions = als_model.transform(test_df)
    evaluator = RegressionEvaluator(
        metricName="rmse",
        labelCol="rating",
        predictionCol="prediction",
    )
    rmse = evaluator.evaluate(test_predictions.filter(F.col("prediction").isNotNull()))
    logger.info("ALS hold-out RMSE: %.4f", rmse)

    # Generate recommendations
    user_recs = generate_user_recommendations(
        als_model, encoded_df, user_indexer, product_indexer, top_n_users
    )
    product_sim = generate_product_similarity(
        als_model, encoded_df, product_indexer, top_n_products
    )

    logger.info("User recs sample:")
    user_recs.orderBy("user_id", "rank").show(10, truncate=False)

    logger.info("Product similarity sample:")
    product_sim.orderBy("source_product_id", "similarity_score").show(10, truncate=False)

    # Persist all outputs
    write_recommendations(
        spark, user_recs, product_sim, affinity_df,
        catalog, schema, output_table,
    )

    logger.info("Product affinity matrix job completed successfully.")
    spark.stop()


if __name__ == "__main__":
    main()
