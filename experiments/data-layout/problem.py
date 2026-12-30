# Databricks notebook source
# Two dashboards that read the incidents table, which is partitioned by day.

from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

INCIDENTS = "/opt/spark/data/data-layout/incidents"

# COMMAND ----------

incidents = spark.read.format("delta").load(INCIDENTS)

spark.sparkContext.setJobDescription("Daily dashboard: one day, every state")
incidents.where("incident_date = '2025-07-15'").write.format("noop").mode("overwrite").save()

# COMMAND ----------

spark.sparkContext.setJobDescription("State dashboard: one state, the whole year")
incidents.where("state = 'CA'").write.format("noop").mode("overwrite").save()
