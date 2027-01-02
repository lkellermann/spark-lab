# Databricks notebook source
# Generates the events table, the same on every run.

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.getOrCreate()

EVENTS = "/opt/spark/data/cache-memory/events"
ROWS = int(spark.conf.get("spark.lab.rows"))  # from rows.conf

# COMMAND ----------

# Hashing the id gives values that look random but never change.
events = spark.range(ROWS, numPartitions=64).select(
    F.col("id").alias("event_id"),
    F.pmod(F.xxhash64("id", F.lit("customer")), F.lit(5_000)).alias("customer_id"),
    F.pmod(F.xxhash64("id", F.lit("type")), F.lit(20)).cast("int").alias("event_type"),
    (F.pmod(F.xxhash64("id", F.lit("amount")), F.lit(100_000)) / 100).alias("amount"),
    *[
        F.md5(F.concat(F.lit(name), F.col("id"))).alias(name)
        for name in ("session", "device", "request", "response")
    ],
)

spark.sparkContext.setJobDescription("Generate events")
events.write.mode("overwrite").parquet(EVENTS)
