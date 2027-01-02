# Databricks notebook source
# Generates the orders table, one folder per day, the same on every run.

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.getOrCreate()

ORDERS = "/opt/spark/data/partition-pruning/orders"
ROWS = int(spark.conf.get("spark.lab.rows"))  # from rows.conf

# COMMAND ----------

# Hashing the id gives values that look random but never change.
orders = spark.range(ROWS, numPartitions=16).select(
    F.col("id").alias("order_id"),
    F.date_add(
        F.lit("2025-01-01").cast("date"),
        F.pmod(F.xxhash64("id", F.lit("day")), F.lit(365)).cast("int"),
    ).alias("order_date"),
    (F.pmod(F.xxhash64("id", F.lit("amount")), F.lit(100_000)) / 100).alias("amount"),
)

spark.sparkContext.setJobDescription("Generate orders")
(
    orders.repartition(16, "order_date")
    .write.partitionBy("order_date")
    .mode("overwrite")
    .parquet(ORDERS)
)
