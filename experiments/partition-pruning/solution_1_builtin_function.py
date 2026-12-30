# Databricks notebook source
# February report: revenue per day.

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.getOrCreate()

ORDERS = "/opt/spark/data/partition-pruning/orders"

# COMMAND ----------


# Same rule with a built-in function, which Spark can evaluate while it plans the query.
def is_in_month(day, month):
    return F.date_format(day, "yyyy-MM") == month


# COMMAND ----------

orders = spark.read.parquet(ORDERS)
revenue = orders.groupBy("order_date").agg(F.sum("amount").alias("revenue"))

spark.sparkContext.setJobDescription("Revenue per day in February")
(
    revenue.where(is_in_month("order_date", F.lit("2025-02")))
    .write.format("noop")
    .mode("overwrite")
    .save()
)
