"""
Churn Risk Scorer — Databricks PySpark Job
==========================================
Computes per-customer churn risk scores using a full MLlib Pipeline
(VectorAssembler → StandardScaler → RandomForestClassifier).

Widget / CLI params
-------------------
catalog       : Unity Catalog or hive_metastore name  (default: hive_metastore)
schema        : Target schema                          (default: patchit_labs)
output_table  : Target table name                     (default: churn_predictions)
lookback_days : Feature window in days                (default: 90)
min_orders    : Minimum order count to include        (default: 1)
"""

import logging
import sys
import math
from datetime import datetime
from typing import Optional, Tuple

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType,
    TimestampType, DateType, LongType, BooleanType
)
from pyspark.sql.window import Window
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler, StandardScaler, StringIndexer, Imputer
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.ml.functions import vector_to_array
from pyspark.sql.functions import udf

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
logger = logging.getLogger("churn_risk_scorer")


# ---------------------------------------------------------------------------
# Spark session
# ---------------------------------------------------------------------------

def get_spark() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName("patchit_churn_risk_scorer")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.shuffle.partitions", "200")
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
        dbutils.widgets.text("catalog", "hive_metastore", "Catalog")
        dbutils.widgets.text("schema", "patchit_labs", "Schema")
        dbutils.widgets.text("output_table", "churn_predictions", "Output Table")
        dbutils.widgets.text("lookback_days", "90", "Lookback Days")
        dbutils.widgets.text("min_orders", "1", "Min Orders")
        params = {
            "catalog": dbutils.widgets.get("catalog"),
            "schema": dbutils.widgets.get("schema"),
            "output_table": dbutils.widgets.get("output_table"),
            "lookback_days": int(dbutils.widgets.get("lookback_days")),
            "min_orders": int(dbutils.widgets.get("min_orders")),
        }
        logger.info("Params resolved from dbutils.widgets: %s", params)
        return params
    except Exception:
        logger.info("dbutils not available — falling back to sys.argv")

    defaults = {
        "catalog": "hive_metastore",
        "schema": "patchit_labs",
        "output_table": "churn_predictions",
        "lookback_days": 90,
        "min_orders": 1,
    }
    for arg in sys.argv[1:]:
        if "=" in arg:
            key, val = arg.split("=", 1)
            key = key.lstrip("-")
            if key in ("lookback_days", "min_orders"):
                defaults[key] = int(val)
            elif key in defaults:
                defaults[key] = val
    logger.info("Params resolved from sys.argv: %s", defaults)
    return defaults


# ---------------------------------------------------------------------------
# Sample data generation
# ---------------------------------------------------------------------------

def build_sample_customers(spark: SparkSession) -> DataFrame:
    """
    Generates a realistic customers DataFrame with signup_date intentionally
    null for a small subset to simulate incomplete onboarding records.
    """
    data = [
        ("C001", "Alice Nguyen",    "alice@example.com",  "2020-03-15", "US", "premium"),
        ("C002", "Bob Martinez",    "bob@example.com",    "2019-11-02", "CA", "standard"),
        ("C003", "Carol Smith",     "carol@example.com",  "2021-06-20", "UK", "premium"),
        ("C004", "David Lee",       "david@example.com",  "2018-08-30", "US", "standard"),
        ("C005", "Eva Johansson",   "eva@example.com",    "2022-01-10", "SE", "trial"),
        ("C006", "Frank Okafor",    "frank@example.com",  None,         "NG", "standard"),
        ("C007", "Grace Kim",       "grace@example.com",  "2020-09-05", "KR", "premium"),
        ("C008", "Hiro Tanaka",     "hiro@example.com",   "2017-04-18", "JP", "standard"),
        ("C009", "Isabella Rossi",  "isa@example.com",    "2023-02-28", "IT", "trial"),
        ("C010", "Jack O'Brien",    "jack@example.com",   "2021-12-01", "IE", "premium"),
        ("C011", "Kavya Reddy",     "kavya@example.com",  None,         "IN", "standard"),
        ("C012", "Luca Ferrari",    "luca@example.com",   "2019-07-14", "IT", "standard"),
        ("C013", "Mia Dupont",      "mia@example.com",    "2020-05-22", "FR", "premium"),
        ("C014", "Noah Andersen",   "noah@example.com",   "2018-02-09", "DK", "standard"),
        ("C015", "Olivia Brown",    "olivia@example.com", "2022-10-17", "AU", "trial"),
        ("C016", "Pedro Alvarez",   "pedro@example.com",  "2021-03-03", "BR", "premium"),
        ("C017", "Quinn Patel",     "quinn@example.com",  None,         "IN", "standard"),
        ("C018", "Rita Hoffmann",   "rita@example.com",   "2019-06-28", "DE", "standard"),
        ("C019", "Samuel Osei",     "samuel@example.com", "2020-11-11", "GH", "trial"),
        ("C020", "Tina Volkova",    "tina@example.com",   "2017-09-30", "RU", "premium"),
    ]
    schema = StructType([
        StructField("customer_id",  StringType(),    False),
        StructField("full_name",    StringType(),    True),
        StructField("email",        StringType(),    True),
        StructField("signup_date",  StringType(),    True),   # nullable intentional
        StructField("country",      StringType(),    True),
        StructField("tier",         StringType(),    True),
    ])
    df = spark.createDataFrame(data, schema=schema)
    df = df.withColumn(
        "signup_date",
        F.when(F.col("signup_date").isNotNull(), F.to_date(F.col("signup_date"), "yyyy-MM-dd"))
         .otherwise(F.lit(None).cast(DateType()))
    )
    return df


def build_sample_orders(spark: SparkSession) -> DataFrame:
    data = [
        ("O001","C001","2024-01-05 10:22:00","completed", 142.50, "electronics"),
        ("O002","C001","2024-02-18 14:33:00","completed", 89.99,  "clothing"),
        ("O003","C001","2024-03-01 09:10:00","returned",  55.00,  "clothing"),
        ("O004","C002","2024-01-20 11:00:00","completed", 220.00, "electronics"),
        ("O005","C002","2024-02-14 16:45:00","completed", 15.00,  "books"),
        ("O006","C003","2023-11-10 08:55:00","completed", 310.00, "furniture"),
        ("O007","C003","2024-01-28 13:20:00","completed", 45.00,  "books"),
        ("O008","C003","2024-03-10 18:05:00","returned",  310.00, "furniture"),
        ("O009","C004","2023-09-05 07:30:00","completed", 78.00,  "clothing"),
        ("O010","C004","2023-12-20 12:00:00","completed", 99.99,  "electronics"),
        ("O011","C004","2024-02-02 10:15:00","completed", 130.00, "electronics"),
        ("O012","C005","2024-03-15 20:00:00","completed", 19.99,  "books"),
        ("O013","C006","2023-08-22 09:30:00","completed", 500.00, "furniture"),
        ("O014","C006","2023-10-04 14:00:00","returned",  500.00, "furniture"),
        ("O015","C007","2024-01-07 11:11:00","completed", 75.50,  "clothing"),
        ("O016","C007","2024-02-20 15:30:00","completed", 200.00, "electronics"),
        ("O017","C007","2024-03-05 08:00:00","completed", 55.00,  "books"),
        ("O018","C008","2023-06-18 10:00:00","completed", 89.00,  "clothing"),
        ("O019","C008","2023-10-30 13:45:00","completed", 140.00, "electronics"),
        ("O020","C009","2024-03-18 17:00:00","completed", 22.00,  "books"),
        ("O021","C010","2023-12-05 09:00:00","completed", 450.00, "furniture"),
        ("O022","C010","2024-01-15 14:30:00","completed", 90.00,  "clothing"),
        ("O023","C011","2024-02-10 11:00:00","completed", 34.00,  "books"),
        ("O024","C012","2023-07-22 10:30:00","completed", 199.00, "electronics"),
        ("O025","C012","2023-11-18 16:00:00","completed", 89.00,  "clothing"),
        ("O026","C013","2024-01-03 08:30:00","completed", 275.00, "furniture"),
        ("O027","C013","2024-02-28 12:00:00","returned",  275.00, "furniture"),
        ("O028","C014","2023-05-15 09:15:00","completed", 110.00, "electronics"),
        ("O029","C015","2024-03-20 19:00:00","completed", 44.99,  "books"),
        ("O030","C016","2023-09-12 14:00:00","completed", 320.00, "electronics"),
        ("O031","C016","2024-01-25 10:00:00","completed", 175.00, "furniture"),
        ("O032","C017","2024-02-05 13:00:00","completed", 55.00,  "clothing"),
        ("O033","C018","2023-08-08 11:30:00","completed", 88.00,  "clothing"),
        ("O034","C018","2023-12-12 15:00:00","completed", 210.00, "electronics"),
        ("O035","C019","2024-03-01 10:45:00","completed", 17.50,  "books"),
        ("O036","C020","2022-11-05 09:00:00","completed", 890.00, "furniture"),
        ("O037","C020","2023-03-20 14:00:00","completed", 410.00, "electronics"),
        ("O038","C020","2023-09-14 12:30:00","completed", 220.00, "clothing"),
        ("O039","C020","2024-01-10 08:00:00","completed", 150.00, "electronics"),
        ("O040","C020","2024-03-08 16:00:00","returned",  220.00, "clothing"),
    ]
    schema = StructType([
        StructField("order_id",      StringType(), False),
        StructField("customer_id",   StringType(), False),
        StructField("order_ts",      StringType(), True),
        StructField("status",        StringType(), True),
        StructField("order_value",   DoubleType(), True),
        StructField("category",      StringType(), True),
    ])
    df = spark.createDataFrame(data, schema=schema)
    df = df.withColumn("order_ts", F.to_timestamp(F.col("order_ts"), "yyyy-MM-dd HH:mm:ss"))
    return df


# ---------------------------------------------------------------------------
# UDF — customer lifetime (days_active)
# ---------------------------------------------------------------------------

@udf(returnType=DoubleType())
def compute_days_active(signup_date) -> Optional[float]:
    """
    Returns the number of days between signup and today.
    Used downstream for the 'customer_lifetime' feature.
    """
    if signup_date is None:
        return None
    return float((datetime.now() - signup_date).days)


# ---------------------------------------------------------------------------
# Feature engineering
# ---------------------------------------------------------------------------

def engineer_features(
    customers: DataFrame,
    orders: DataFrame,
    lookback_days: int,
    min_orders: int,
    ref_date: datetime,
) -> DataFrame:
    logger.info(
        "Starting feature engineering — lookback=%d days, min_orders=%d",
        lookback_days,
        min_orders,
    )

    ref_ts = F.lit(ref_date.strftime("%Y-%m-%d %H:%M:%S")).cast(TimestampType())
    lookback_cutoff = F.date_sub(F.lit(ref_date.strftime("%Y-%m-%d")).cast(DateType()), lookback_days)

    # ---- recency: days since last purchase ----
    last_purchase = (
        orders
        .filter(F.col("status") != "returned")
        .groupBy("customer_id")
        .agg(F.max("order_ts").alias("last_order_ts"))
    )
    last_purchase = last_purchase.withColumn(
        "days_since_last_purchase",
        F.datediff(ref_ts.cast(DateType()), F.to_date("last_order_ts")).cast(DoubleType())
    )

    # ---- frequency: orders per 30 days in lookback window ----
    orders_in_window = orders.filter(F.to_date("order_ts") >= lookback_cutoff)
    frequency = (
        orders_in_window
        .filter(F.col("status") != "returned")
        .groupBy("customer_id")
        .agg(F.count("order_id").alias("orders_in_window"))
        .withColumn(
            "purchase_freq_30d",
            (F.col("orders_in_window") / (lookback_days / 30.0)).cast(DoubleType())
        )
    )

    # ---- monetary: average basket size ----
    avg_basket = (
        orders
        .filter(F.col("status") != "returned")
        .groupBy("customer_id")
        .agg(F.avg("order_value").alias("avg_basket_size"))
    )

    # ---- breadth: distinct product categories purchased ----
    category_breadth = (
        orders
        .filter(F.col("status") != "returned")
        .groupBy("customer_id")
        .agg(F.countDistinct("category").alias("distinct_categories").cast(DoubleType()))
    )

    # ---- return rate ----
    return_stats = (
        orders
        .groupBy("customer_id")
        .agg(
            F.count("order_id").alias("total_orders"),
            F.sum(F.when(F.col("status") == "returned", 1).otherwise(0)).alias("returned_orders"),
        )
        .withColumn(
            "return_rate",
            (F.col("returned_orders") / F.col("total_orders")).cast(DoubleType())
        )
    )

    # ---- recency-weighted purchase velocity ----
    # Velocity = (orders_in_last_30d * 2 + orders_in_last_60d) / 3
    orders_30d = orders.filter(
        (F.col("status") != "returned") &
        (F.to_date("order_ts") >= F.date_sub(F.lit(ref_date.strftime("%Y-%m-%d")).cast(DateType()), 30))
    ).groupBy("customer_id").agg(F.count("order_id").alias("orders_30d"))

    orders_60d = orders.filter(
        (F.col("status") != "returned") &
        (F.to_date("order_ts") >= F.date_sub(F.lit(ref_date.strftime("%Y-%m-%d")).cast(DateType()), 60))
    ).groupBy("customer_id").agg(F.count("order_id").alias("orders_60d"))

    velocity = (
        orders_30d
        .join(orders_60d, "customer_id", "full")
        .withColumn("orders_30d", F.coalesce(F.col("orders_30d"), F.lit(0)))
        .withColumn("orders_60d", F.coalesce(F.col("orders_60d"), F.lit(0)))
        .withColumn(
            "recency_weighted_velocity",
            ((F.col("orders_30d") * 2.0 + F.col("orders_60d")) / 3.0).cast(DoubleType())
        )
        .select("customer_id", "recency_weighted_velocity")
    )

    # ---- assemble all features onto the customer base ----
    features = (
        customers
        .join(last_purchase,   "customer_id", "left")
        .join(frequency,       "customer_id", "left")
        .join(avg_basket,      "customer_id", "left")
        .join(category_breadth,"customer_id", "left")
        .join(return_stats,    "customer_id", "left")
        .join(velocity,        "customer_id", "left")
    )

    # ---- customer lifetime via UDF (days since signup) ----
    features = features.withColumn(
        "customer_lifetime",
        compute_days_active(F.col("signup_date"))
    )

    # ---- fill nulls for optional numeric features ----
    fill_map = {
        "days_since_last_purchase": 9999.0,
        "purchase_freq_30d":        0.0,
        "avg_basket_size":          0.0,
        "distinct_categories":      0.0,
        "return_rate":              0.0,
        "recency_weighted_velocity":0.0,
        "total_orders":             0,
    }
    features = features.fillna(fill_map)

    # ---- minimum order filter ----
    features = features.filter(F.col("total_orders") >= min_orders)

    # ---- synthetic churn label (for demonstration / training) ----
    # A customer is considered churned if:
    # days_since_last_purchase > 60 AND purchase_freq_30d < 0.5
    features = features.withColumn(
        "churned",
        F.when(
            (F.col("days_since_last_purchase") > 60) & (F.col("purchase_freq_30d") < 0.5),
            1.0
        ).otherwise(0.0)
    )

    logger.info("Feature engineering complete. Schema:")
    features.printSchema()
    logger.info("Feature row count: %d", features.count())
    return features


# ---------------------------------------------------------------------------
# Model training
# ---------------------------------------------------------------------------

FEATURE_COLS = [
    "days_since_last_purchase",
    "purchase_freq_30d",
    "avg_basket_size",
    "distinct_categories",
    "customer_lifetime",
    "return_rate",
    "recency_weighted_velocity",
]


def build_pipeline() -> Pipeline:
    imputer = Imputer(
        inputCols=FEATURE_COLS,
        outputCols=[f"{c}_imp" for c in FEATURE_COLS],
        strategy="median",
    )
    assembler = VectorAssembler(
        inputCols=[f"{c}_imp" for c in FEATURE_COLS],
        outputCol="raw_features",
        handleInvalid="skip",
    )
    scaler = StandardScaler(
        inputCol="raw_features",
        outputCol="features",
        withStd=True,
        withMean=True,
    )
    rf = RandomForestClassifier(
        featuresCol="features",
        labelCol="churned",
        predictionCol="predicted_churn",
        probabilityCol="churn_probability_vec",
        numTrees=100,
        maxDepth=6,
        minInstancesPerNode=2,
        seed=42,
    )
    return Pipeline(stages=[imputer, assembler, scaler, rf])


def train_and_evaluate(
    features_df: DataFrame,
    spark: SparkSession,
) -> Tuple:
    logger.info("Splitting data into train/test (80/20)")
    train_df, test_df = features_df.randomSplit([0.8, 0.2], seed=42)
    train_df.cache()
    test_df.cache()

    logger.info("Train size: %d, Test size: %d", train_df.count(), test_df.count())

    pipeline = build_pipeline()

    param_grid = (
        ParamGridBuilder()
        .addGrid(pipeline.getStages()[-1].numTrees, [50, 100])
        .addGrid(pipeline.getStages()[-1].maxDepth, [4, 6])
        .build()
    )

    auc_evaluator = BinaryClassificationEvaluator(
        labelCol="churned",
        rawPredictionCol="churn_probability_vec",
        metricName="areaUnderROC",
    )

    cv = CrossValidator(
        estimator=pipeline,
        estimatorParamMaps=param_grid,
        evaluator=auc_evaluator,
        numFolds=3,
        seed=42,
        parallelism=2,
    )

    logger.info("Starting cross-validated training …")
    cv_model = cv.fit(train_df)
    best_model = cv_model.bestModel

    logger.info("Best model params: numTrees=%d, maxDepth=%d",
                best_model.stages[-1].getNumTrees,
                best_model.stages[-1].getOrDefault("maxDepth"))

    predictions = best_model.transform(test_df)

    auc = auc_evaluator.evaluate(predictions)
    acc_evaluator = MulticlassClassificationEvaluator(
        labelCol="churned",
        predictionCol="predicted_churn",
        metricName="accuracy",
    )
    accuracy = acc_evaluator.evaluate(predictions)

    f1_evaluator = MulticlassClassificationEvaluator(
        labelCol="churned",
        predictionCol="predicted_churn",
        metricName="f1",
    )
    f1 = f1_evaluator.evaluate(predictions)

    logger.info("Model Evaluation — AUC-ROC: %.4f | Accuracy: %.4f | F1: %.4f", auc, accuracy, f1)

    return best_model, predictions, {"auc_roc": auc, "accuracy": accuracy, "f1": f1}


# ---------------------------------------------------------------------------
# Score full dataset
# ---------------------------------------------------------------------------

def score_all_customers(model, features_df: DataFrame) -> DataFrame:
    logger.info("Scoring all customers for churn risk …")
    scored = model.transform(features_df)

    # Extract the churn probability from the probability vector (index 1 = positive class)
    scored = scored.withColumn(
        "churn_score",
        vector_to_array(F.col("churn_probability_vec")).getItem(1)
    )

    scored = scored.withColumn(
        "risk_tier",
        F.when(F.col("churn_score") >= 0.75, "HIGH")
         .when(F.col("churn_score") >= 0.45, "MEDIUM")
         .otherwise("LOW")
    )

    scored = scored.withColumn("scored_at", F.current_timestamp())

    output_cols = [
        "customer_id", "full_name", "email", "country", "tier",
        "days_since_last_purchase", "purchase_freq_30d", "avg_basket_size",
        "distinct_categories", "customer_lifetime", "return_rate",
        "recency_weighted_velocity", "churned",
        "churn_score", "risk_tier", "scored_at",
    ]
    return scored.select(*output_cols)


# ---------------------------------------------------------------------------
# Persist results
# ---------------------------------------------------------------------------

def write_predictions(
    spark: SparkSession,
    df: DataFrame,
    catalog: str,
    schema: str,
    table: str,
) -> None:
    fqn = f"{catalog}.{schema}.{table}"
    logger.info("Writing predictions to %s (Delta, OVERWRITE)", fqn)

    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .option("delta.autoOptimize.optimizeWrite", "true")
        .option("delta.autoOptimize.autoCompact", "true")
        .saveAsTable(fqn)
    )

    spark.sql(f"OPTIMIZE {fqn}")
    logger.info("Predictions persisted. Row count: %d", spark.table(fqn).count())


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main() -> None:
    spark = get_spark()
    params = resolve_params(spark)

    catalog       = params["catalog"]
    schema        = params["schema"]
    output_table  = params["output_table"]
    lookback_days = params["lookback_days"]
    min_orders    = params["min_orders"]

    ref_date = datetime.now()
    logger.info("Reference date for feature computation: %s", ref_date.isoformat())

    # Load or generate data
    try:
        customers = spark.table(f"{catalog}.{schema}.customers")
        orders    = spark.table(f"{catalog}.{schema}.retail_transactions")
        logger.info("Loaded source tables from catalog.")
    except Exception as e:
        logger.warning("Could not load catalog tables (%s) — using inline sample data.", e)
        customers = build_sample_customers(spark)
        orders    = build_sample_orders(spark)

    # Feature engineering
    features_df = engineer_features(
        customers=customers,
        orders=orders,
        lookback_days=lookback_days,
        min_orders=min_orders,
        ref_date=ref_date,
    )
    features_df.cache()

    # Train / evaluate
    best_model, test_predictions, metrics = train_and_evaluate(features_df, spark)

    logger.info("Final metrics: %s", metrics)

    if metrics["auc_roc"] < 0.55:
        logger.warning(
            "AUC-ROC of %.4f is below acceptable threshold of 0.55 — "
            "scoring will proceed but model quality should be reviewed.",
            metrics["auc_roc"],
        )

    # Score entire customer base
    scored_df = score_all_customers(best_model, features_df)
    scored_df.show(5, truncate=False)

    # Persist
    write_predictions(spark, scored_df, catalog, schema, output_table)

    logger.info("Churn risk scoring job completed successfully.")
    spark.stop()


if __name__ == "__main__":
    main()
