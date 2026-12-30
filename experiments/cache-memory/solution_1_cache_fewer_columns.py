# Databricks notebook source
# Three reports on the same events.

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.getOrCreate()

EVENTS = "/opt/spark/data/cache-memory/events"

# MEMORY_ONLY as Scala defines it. The PySpark constant with that name also serializes the data.
MEMORY_ONLY = StorageLevel(useDisk=False, useMemory=True, useOffHeap=False, deserialized=True)

# COMMAND ----------

# Only the columns that the reports use, so all of it fits in memory.
events = (
    spark.read.parquet(EVENTS)
    .select("event_type", "customer_id", "amount")
    .persist(MEMORY_ONLY)
)

# COMMAND ----------

spark.sparkContext.setJobDescription("Report 1: revenue per event type")
events.groupBy("event_type").agg(F.sum("amount")).write.format("noop").mode("overwrite").save()

# COMMAND ----------

spark.sparkContext.setJobDescription("Report 2: revenue per customer")
events.groupBy("customer_id").agg(F.sum("amount")).write.format("noop").mode("overwrite").save()

# COMMAND ----------

spark.sparkContext.setJobDescription("Report 3: largest sale per customer")
events.groupBy("customer_id").agg(F.max("amount")).write.format("noop").mode("overwrite").save()
