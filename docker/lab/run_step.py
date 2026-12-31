"""Runs a step file on a ready-made Spark session, the way a Databricks notebook gets one."""

import os
import runpy
import sys

from pyspark.sql import SparkSession


def hold():
    """Keeps the application alive until the user presses Enter."""
    print("\nThe application is still running. Press Enter to stop it.", flush=True)
    try:
        # Not input(): spark-submit does not pass its own stdin to this process.
        with open("/dev/tty") as terminal:
            terminal.readline()
    except OSError:
        print("There is no terminal to read from, so it stops now.", flush=True)


step_file = sys.argv[1]

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("WARN")
app_id = spark.sparkContext.applicationId

# Lets the monitoring find the logs of the executors, see submit.sh.
if logs := os.environ.get("RUN_LOGS"):
    os.symlink(f"/opt/spark/work/{app_id}", f"{logs}/app")

print(f"\n{spark.sparkContext.appName}")
print(f"  Spark UI while it runs:  http://localhost:9090/proxy/{app_id}/jobs/")
print(f"  Spark UI afterwards:     http://localhost:18080/history/{app_id}/jobs/\n", flush=True)

try:
    sys.argv = [step_file]
    runpy.run_path(step_file, run_name="__main__")
finally:
    if os.environ.get("HOLD"):
        hold()
    spark.stop()
