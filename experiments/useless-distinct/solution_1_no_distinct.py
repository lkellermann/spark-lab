# Databricks notebook source
# Copies the payments table to another system.

from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

PAYMENTS = "/opt/spark/data/useless-distinct/payments"

# COMMAND ----------

# payment_id is unique (see check_duplicates.py), so there is nothing to remove.
payments = spark.read.parquet(PAYMENTS)

spark.sparkContext.setJobDescription("Copy payments")
payments.write.format("noop").mode("overwrite").save()
