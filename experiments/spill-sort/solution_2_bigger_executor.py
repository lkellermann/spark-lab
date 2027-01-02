# Databricks notebook source
# Daily export: every event, ordered by customer and time.

from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

EVENTS = "/opt/spark/data/spill-sort/events"

# COMMAND ----------

# "One partition per core."
spark.conf.set("spark.sql.shuffle.partitions", spark.sparkContext.defaultParallelism)

# COMMAND ----------

events = spark.read.parquet(EVENTS)

spark.sparkContext.setJobDescription("Export events by customer and time")
events.orderBy("customer_id", "event_time").write.format("noop").mode("overwrite").save()
