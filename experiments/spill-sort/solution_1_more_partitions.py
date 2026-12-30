# Databricks notebook source
# Daily export: every event, ordered by customer and time.

from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

EVENTS = "/opt/spark/data/spill-sort/events"

# COMMAND ----------

# Smaller partitions, so each one fits in the memory of its task.
spark.conf.set("spark.sql.shuffle.partitions", 64)

# AQE merges small partitions up to this size. The default, 64 MB, would undo the line above.
spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "32m")

# COMMAND ----------

events = spark.read.parquet(EVENTS)

spark.sparkContext.setJobDescription("Export events by customer and time")
events.orderBy("customer_id", "event_time").write.format("noop").mode("overwrite").save()
