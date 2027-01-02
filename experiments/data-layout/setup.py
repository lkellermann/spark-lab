# Databricks notebook source
# Generates the incidents table, partitioned by day, the same on every run.

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.getOrCreate()

INCIDENTS = "/opt/spark/data/data-layout/incidents"
ROWS = int(spark.conf.get("spark.lab.rows"))  # from rows.conf
STATES = (
    "AL AK AZ AR CA CO CT DE FL GA HI ID IL IN IA KS KY LA ME MD MA MI MN MS MO "
    "MT NE NV NH NJ NM NY NC ND OH OK OR PA RI SC SD TN TX UT VT VA WA WV WI WY"
).split()

# COMMAND ----------

# Hashing the id gives values that look random but never change.
states = F.array(*[F.lit(state) for state in STATES])
incidents = spark.range(ROWS, numPartitions=16).select(
    F.col("id").alias("incident_id"),
    states[F.pmod(F.xxhash64("id", F.lit("state")), F.lit(len(STATES))).cast("int")].alias("state"),
    F.date_add(
        F.lit("2025-01-01").cast("date"),
        F.pmod(F.xxhash64("id", F.lit("day")), F.lit(365)).cast("int"),
    ).alias("incident_date"),
    F.sha2(F.col("id").cast("string"), 256).alias("report"),
)

spark.sparkContext.setJobDescription("Generate incidents")
(
    incidents.repartition(16, "incident_date")
    .write.format("delta")
    .partitionBy("incident_date")
    .mode("overwrite")
    .save(INCIDENTS)
)
