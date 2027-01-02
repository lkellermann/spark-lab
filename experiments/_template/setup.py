# Databricks notebook source
# Generates the data. Keep it small, and the same on every run: derive values
# from the row id with xxhash64 instead of rand().

from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

TABLE = "/opt/spark/data/<folder-name>/<table>"
ROWS = int(spark.conf.get("spark.lab.rows"))  # from rows.conf

# COMMAND ----------

spark.sparkContext.setJobDescription("Generate <table>")
spark.range(ROWS).write.mode("overwrite").parquet(TABLE)
