# Databricks notebook source
# Copies the payments table to another system.

from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

PAYMENTS = "/opt/spark/data/useless-distinct/payments"

# COMMAND ----------

payments = spark.read.parquet(PAYMENTS)

spark.sparkContext.setJobDescription("Copy payments")
# "Just in case there are duplicates."
payments.distinct().write.format("noop").mode("overwrite").save()
