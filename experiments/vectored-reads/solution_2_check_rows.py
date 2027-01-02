# Databricks notebook source
# Nightly report: averages per sensor. It checks by itself that the readings are there.

from pyspark.sql import Observation, SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.getOrCreate()

READINGS = "/opt/spark/data/vectored-reads/readings"
EXPECTED_ROWS = int(spark.conf.get("spark.lab.rows"))  # from rows.conf

# COMMAND ----------

# Counts the rows while the report reads them, without another job.
source = Observation("source")
readings = spark.read.parquet(READINGS).observe(source, F.count(F.lit(1)).alias("rows"))

spark.sparkContext.setJobDescription("Averages per sensor")
(
    readings.groupBy("sensor_id")
    .agg(F.avg("temperature"), F.avg("humidity"), F.avg("pressure"))
    .write.format("noop")
    .mode("overwrite")
    .save()
)

# COMMAND ----------

rows = source.get["rows"]
print(f"Readings: {rows:,}")
if rows < EXPECTED_ROWS:
    raise ValueError(f"Expected at least {EXPECTED_ROWS:,} readings")
