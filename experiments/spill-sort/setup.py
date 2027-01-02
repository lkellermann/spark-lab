# Databricks notebook source
# Generates the events table, the same on every run.

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.getOrCreate()

EVENTS = "/opt/spark/data/spill-sort/events"
ROWS = int(spark.conf.get("spark.lab.rows"))  # from rows.conf

# COMMAND ----------

# Hashing the id gives values that look random but never change.
events = spark.range(ROWS, numPartitions=16).select(
    F.col("id").alias("event_id"),
    F.pmod(F.xxhash64("id", F.lit("customer")), F.lit(500_000)).alias("customer_id"),
    F.timestamp_seconds(
        F.lit(1_735_689_600) + F.pmod(F.xxhash64("id", F.lit("time")), F.lit(31_536_000))
    ).alias("event_time"),
    F.sha2(F.col("id").cast("string"), 256).alias("payload"),
)

spark.sparkContext.setJobDescription("Generate events")
events.write.mode("overwrite").parquet(EVENTS)
