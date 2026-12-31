# Databricks notebook source
# Nightly report: averages per sensor.

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.getOrCreate()

READINGS = "/opt/spark/data/vectored-reads/readings"

# COMMAND ----------

readings = spark.read.parquet(READINGS)

spark.sparkContext.setJobDescription("Averages per sensor")
(
    readings.groupBy("sensor_id")
    .agg(F.avg("temperature"), F.avg("humidity"), F.avg("pressure"))
    .write.format("noop")
    .mode("overwrite")
    .save()
)
