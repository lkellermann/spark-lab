# Databricks notebook source
# The same two dashboards, on a copy of the table that uses liquid clustering.

from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

SOURCE = "/opt/spark/data/data-layout/incidents"
INCIDENTS = "/opt/spark/data/data-layout/incidents_clustered"

# COMMAND ----------

# The table remembers its clustering columns, so OPTIMIZE does not need them.
spark.sql(f"""
    CREATE OR REPLACE TABLE delta.`{INCIDENTS}`
        (incident_id BIGINT, state STRING, incident_date DATE, report STRING)
    USING DELTA
    CLUSTER BY (state, incident_date)
""")

spark.sparkContext.setJobDescription("Copy the table into the clustered one")
spark.read.format("delta").load(SOURCE).write.format("delta").mode("append").save(INCIDENTS)

# Writing does not cluster the data here. OPTIMIZE does.
spark.sparkContext.setJobDescription("OPTIMIZE")
spark.sql(f"OPTIMIZE delta.`{INCIDENTS}`")

# COMMAND ----------

incidents = spark.read.format("delta").load(INCIDENTS)

spark.sparkContext.setJobDescription("Daily dashboard: one day, every state")
incidents.where("incident_date = '2025-07-15'").write.format("noop").mode("overwrite").save()

# COMMAND ----------

spark.sparkContext.setJobDescription("State dashboard: one state, the whole year")
incidents.where("state = 'CA'").write.format("noop").mode("overwrite").save()
