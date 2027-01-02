# Databricks notebook source
# Generates the payments table, with a unique payment_id, the same on every run.

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.getOrCreate()

PAYMENTS = "/opt/spark/data/useless-distinct/payments"
ROWS = int(spark.conf.get("spark.lab.rows"))  # from rows.conf

# COMMAND ----------

# Hashing the id gives values that look random but never change.
payments = spark.range(ROWS, numPartitions=16).select(
    F.col("id").alias("payment_id"),
    F.pmod(F.xxhash64("id", F.lit("customer")), F.lit(500_000)).alias("customer_id"),
    (F.pmod(F.xxhash64("id", F.lit("amount")), F.lit(100_000)) / 100).alias("amount"),
    F.sha2(F.col("id").cast("string"), 256).alias("receipt"),
)

spark.sparkContext.setJobDescription("Generate payments")
payments.write.mode("overwrite").parquet(PAYMENTS)
