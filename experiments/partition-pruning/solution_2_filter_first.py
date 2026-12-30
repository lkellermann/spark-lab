# Databricks notebook source
# February report: revenue per day.

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.getOrCreate()

ORDERS = "/opt/spark/data/partition-pruning/orders"

# COMMAND ----------

# A plain date range, applied before the aggregation.
february = spark.read.parquet(ORDERS).where("order_date BETWEEN '2025-02-01' AND '2025-02-28'")
revenue = february.groupBy("order_date").agg(F.sum("amount").alias("revenue"))

spark.sparkContext.setJobDescription("Revenue per day in February")
revenue.write.format("noop").mode("overwrite").save()
