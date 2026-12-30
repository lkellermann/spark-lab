# Databricks notebook source
# What this job does, in business terms.

from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

TABLE = "/opt/spark/data/<folder-name>/<table>"

# COMMAND ----------

# The description identifies the job in the Spark UI.
spark.sparkContext.setJobDescription("...")
spark.read.parquet(TABLE).write.format("noop").mode("overwrite").save()
