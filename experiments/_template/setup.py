# Databricks notebook source
# Generates the data. Keep it small, and the same on every run: derive values
# from the row id with xxhash64 instead of rand().

from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

TABLE = "/opt/spark/data/<folder-name>/<table>"

# COMMAND ----------

spark.sparkContext.setJobDescription("Generate <table>")
spark.range(1_000).write.mode("overwrite").parquet(TABLE)
