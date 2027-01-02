# Databricks notebook source
# Generates the readings table, the same on every run.

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.getOrCreate()

READINGS = "/opt/spark/data/vectored-reads/readings"
ROWS = int(spark.conf.get("spark.lab.rows"))  # from rows.conf

# COMMAND ----------


# Hashing the id gives values that look random but never change.
def measurement(name):
    return (F.pmod(F.xxhash64("id", F.lit(name)), F.lit(1_000_000_000)) / 10_000_000).alias(name)


def text(name):
    return F.md5(F.concat(F.lit(name), F.col("id"))).alias(name)


# COMMAND ----------

# Parquet stores the columns in this order, so there is always another one between two measurements.
readings = spark.range(ROWS, numPartitions=16).select(
    F.col("id").alias("reading_id"),
    F.pmod(F.xxhash64("id", F.lit("sensor")), F.lit(1_000)).cast("int").alias("sensor_id"),
    text("device"),
    measurement("temperature"),
    text("location"),
    measurement("humidity"),
    text("firmware"),
    measurement("pressure"),
)

spark.sparkContext.setJobDescription("Generate readings")
readings.write.mode("overwrite").parquet(READINGS)
