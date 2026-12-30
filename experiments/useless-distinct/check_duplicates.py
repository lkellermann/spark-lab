# Databricks notebook source
# Counts the payments that appear more than once. It only reads the key.

from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

PAYMENTS = "/opt/spark/data/useless-distinct/payments"

# COMMAND ----------

payments = spark.read.parquet(PAYMENTS)

spark.sparkContext.setJobDescription("Look for duplicated payment_id")
duplicates = payments.groupBy("payment_id").count().where("count > 1").count()
print(f"Duplicated payment_id values: {duplicates}")
