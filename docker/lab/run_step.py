"""Runs a step file on a ready-made Spark session, the way a Databricks notebook gets one."""

import json
import os
import runpy
import sys
import time
from urllib.request import urlopen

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


def check_executor_size(spark):
    """Stops a run that would wait forever, because its executors do not fit in any worker."""
    asked = spark.sparkContext.getConf().get("spark.executor.memory", "1g")
    try:
        with urlopen("http://localhost:8080/json/", timeout=5) as response:
            workers = json.load(response)["workers"]
    except OSError:
        return  # Spark still says that the application is waiting
    alive = [worker["memory"] for worker in workers if worker["state"] == "ALIVE"]
    needed = spark._jvm.org.apache.spark.util.Utils.memoryStringToMb(asked)
    if alive and needed > max(alive):
        spark.stop()
        sys.exit(
            f"This run cannot start: spark.executor.memory is {asked}, "
            f"but each worker has {max(alive) / 1024:g}g.\n"
            "Use a smaller value in compute.conf, or in the .conf file of this step."
        )


step_file = sys.argv[1]

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("WARN")
app_id = spark.sparkContext.applicationId
app_name = spark.sparkContext.appName
history_url = f"http://localhost:18080/history/{app_id}/jobs/"

# Lets the monitoring find the logs of the executors, see submit.sh.
if logs := os.environ.get("RUN_LOGS"):
    os.symlink(f"/opt/spark/work/{app_id}", f"{logs}/app")

check_executor_size(spark)

print(f"\n{app_name}")
print(f"  Spark UI while it runs:  http://localhost:9090/proxy/{app_id}/jobs/")
print(f"  Spark UI afterwards:     {history_url}\n", flush=True)

start = time.monotonic()
outcome = "failed"
try:
    sys.argv = [step_file]
    runpy.run_path(step_file, run_name="__main__")
    outcome = "finished"
finally:
    seconds = time.monotonic() - start
    if os.environ.get("HOLD"):
        hold()
    spark.stop()
    print(f"{app_name} {outcome} after {seconds:.1f} seconds.")
    print(f"  In a moment, its Spark UI will be at {history_url}\n", flush=True)
