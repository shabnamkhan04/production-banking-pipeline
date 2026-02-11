# ============================================
# Production-Style Banking Data Engineering Pipeline
# Includes:
# - Structured Streaming Fraud Detection
# - SCD Type 2 Customer Dimension
# - Data Quality Validation
# - Delta Partitioning & Optimization
# - Monitoring & Logging
# - Basic Unit-Testable Functions
# ============================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, to_date, sum, current_timestamp, when, count
)
from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
import time
import os

# --------------------------------------------
# 1. Spark Session with Delta
# --------------------------------------------
builder = SparkSession.builder \
    .appName("ProductionBankingPipeline") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")

spark = configure_spark_with_delta_pip(builder).getOrCreate()

# --------------------------------------------
# Paths
# --------------------------------------------
BRONZE_PATH = "delta/bronze_transactions"
SILVER_PATH = "delta/silver_transactions"
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
GOLD_FRAUD_PATH = os.path.join(BASE_DIR, "delta", "gold_fraud")
CUSTOMER_DIM_PATH = "delta/dim_customer_scd2"
LOG_PATH = "delta/pipeline_logs"

# --------------------------------------------
# Logging helper
# --------------------------------------------

def log_metrics(stage, record_count, failed_count, start_time):
    duration = time.time() - start_time

    log_df = spark.createDataFrame([
        (stage, record_count, failed_count, duration)
    ], ["stage", "record_count", "failed_count", "duration_sec"])

    log_df.withColumn("timestamp", current_timestamp()) \
        .write.format("delta").mode("append").save(LOG_PATH)


# --------------------------------------------
# 2. Data Quality Checks
# --------------------------------------------

def apply_data_quality(df):
    """Returns clean_df, bad_df"""

    bad_df = df.filter(
        col("transaction_id").isNull() |
        col("transaction_amount").isNull() |
        (col("transaction_amount") < 0) |
        col("transaction_time").isNull()
    )

    clean_df = df.subtract(bad_df)

    return clean_df, bad_df


# --------------------------------------------
# 3. SCD Type 2 Customer Merge
# --------------------------------------------

def scd2_customer_merge(customer_df):

    if DeltaTable.isDeltaTable(spark, CUSTOMER_DIM_PATH):
        dim_table = DeltaTable.forPath(spark, CUSTOMER_DIM_PATH)

        (
            dim_table.alias("target")
            .merge(
                customer_df.alias("source"),
                "target.customer_id = source.customer_id AND target.is_current = true"
            )
            .whenMatchedUpdate(condition="target.address <> source.address", set={
                "is_current": "false",
                "end_date": "current_timestamp()"
            })
            .whenNotMatchedInsert(values={
                "customer_id": "source.customer_id",
                "address": "source.address",
                "effective_date": "current_timestamp()",
                "end_date": "null",
                "is_current": "true"
            })
            .execute()
        )
    else:
        customer_df.withColumn("effective_date", current_timestamp()) \
            .withColumn("end_date", col("customer_id").cast("timestamp")) \
            .withColumn("is_current", when(col("customer_id").isNotNull(), True)) \
            .write.format("delta").mode("overwrite").save(CUSTOMER_DIM_PATH)


# --------------------------------------------
# 4. Batch Processing Function
# --------------------------------------------

def process_batch(df):

    start = time.time()

    # Data quality
    clean_df, bad_df = apply_data_quality(df)

    record_count = clean_df.count()
    failed_count = bad_df.count()

    log_metrics("data_quality", record_count, failed_count, start)

    # Write Bronze
    clean_df.write.format("delta").mode("append").save(BRONZE_PATH)

    # Daily aggregation
    daily_df = clean_df.withColumn("date", to_date("transaction_time")) \
        .groupBy("customer_id", "date") \
        .agg(sum("transaction_amount").alias("daily_total"))

    # Silver write partitioned
    daily_df.write.format("delta").mode("overwrite") \
        .partitionBy("date").save(SILVER_PATH)

    # Fraud detection
    fraud_df = clean_df.filter(col("transaction_amount") > 10000)

    fraud_df.write.format("delta").mode("append").save(GOLD_FRAUD_PATH)

    log_metrics("batch_complete", fraud_df.count(), failed_count, start)


# --------------------------------------------
# 5. Structured Streaming Fraud Detection
# --------------------------------------------

def start_streaming():

    stream_df = spark.readStream.format("json") \
        .schema("transaction_id STRING, customer_id STRING, transaction_amount DOUBLE, transaction_time TIMESTAMP") \
        .load("stream_data/")

    clean_df, bad_df = apply_data_quality(stream_df)

    fraud_df = clean_df.filter(col("transaction_amount") > 10000)

    query = fraud_df.writeStream \
        .format("delta") \
        .outputMode("append") \
        .option("checkpointLocation", "checkpoint/fraud") \
        .start(GOLD_FRAUD_PATH)

    return query


# --------------------------------------------
# 6. Delta Optimization
# --------------------------------------------

def optimize_tables():
    print("Running table optimization...")

    try:
        # Only check Delta table existence
        if DeltaTable.isDeltaTable(spark, GOLD_FRAUD_PATH):
            print("Gold fraud Delta table found — running VACUUM")
            spark.sql(f"VACUUM delta.`{GOLD_FRAUD_PATH}` RETAIN 168 HOURS")
        else:
            print("Gold fraud Delta table NOT found — skipping VACUUM")

    except Exception as e:
        print("Optimization step skipped due to error:", e)

# --------------------------------------------
# 7. Unit-Testable Sample Function
# --------------------------------------------

def calculate_daily_total(df):
    return df.groupBy("customer_id").agg(sum("transaction_amount").alias("total"))


# --------------------------------------------
# Main Execution
# --------------------------------------------
if __name__ == "__main__":

    # Example batch CSV load
    df = spark.read.csv("data/transactions.csv", header=True, inferSchema=True)

    process_batch(df)

    # Start streaming (optional)
    # query = start_streaming()
    # query.awaitTermination()

    optimize_tables()

    print("✅ Production banking pipeline completed.")
