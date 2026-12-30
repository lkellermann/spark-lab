# Databricks notebook source
# The same two dashboards, on a copy of the table sorted with Z-order instead of partitioned.

from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

SOURCE = "/opt/spark/data/data-layout/incidents"
INCIDENTS = "/opt/spark/data/data-layout/incidents_zorder"

# COMMAND ----------

# Rewriting the table is the cost of this solution.
spark.sparkContext.setJobDescription("Copy the table without partitions")
spark.read.format("delta").load(SOURCE).write.format("delta").mode("overwrite").save(INCIDENTS)

spark.sparkContext.setJobDescription("OPTIMIZE ... ZORDER BY")
spark.sql(f"OPTIMIZE delta.`{INCIDENTS}` ZORDER BY (state, incident_date)")

# COMMAND ----------

incidents = spark.read.format("delta").load(INCIDENTS)

spark.sparkContext.setJobDescription("Daily dashboard: one day, every state")
incidents.where("incident_date = '2025-07-15'").write.format("noop").mode("overwrite").save()

# COMMAND ----------

spark.sparkContext.setJobDescription("State dashboard: one state, the whole year")
incidents.where("state = 'CA'").write.format("noop").mode("overwrite").save()
