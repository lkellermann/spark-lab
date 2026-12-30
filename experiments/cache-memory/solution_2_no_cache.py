# Databricks notebook source
# Three reports on the same events.

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.getOrCreate()

EVENTS = "/opt/spark/data/cache-memory/events"

# COMMAND ----------

# No cache: Parquet already reads only the columns that each report needs.
events = spark.read.parquet(EVENTS)

# COMMAND ----------

spark.sparkContext.setJobDescription("Report 1: revenue per event type")
events.groupBy("event_type").agg(F.sum("amount")).write.format("noop").mode("overwrite").save()

# COMMAND ----------

spark.sparkContext.setJobDescription("Report 2: revenue per customer")
events.groupBy("customer_id").agg(F.sum("amount")).write.format("noop").mode("overwrite").save()

# COMMAND ----------

spark.sparkContext.setJobDescription("Report 3: largest sale per customer")
events.groupBy("customer_id").agg(F.max("amount")).write.format("noop").mode("overwrite").save()
