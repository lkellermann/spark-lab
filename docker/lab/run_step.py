"""Runs a step file on a ready-made Spark session, the way a Databricks notebook gets one."""

import ast
import json
import os
import sys
import time
import traceback
from urllib.request import urlopen

from pyspark.sql import SparkSession


def hold():
    """Keeps the application alive until the user presses Enter."""
    print("The application stays open, so you can use its Spark UI.", end=" ")
    print("Press Enter to close it.", flush=True)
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
        with urlopen("http://spark-master:8080/json/", timeout=5) as response:
            workers = json.load(response)["workers"]  # what the master knows about them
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


def run(step_file):
    """Runs a step, with the number of rows that docker/config has for this size of the cluster.

    The steps have the one for medium, so their code is the same on every size.
    """
    with open(step_file) as file:
        step = ast.parse(file.read(), step_file)
    if rows := os.environ.get("ROWS"):
        for line in step.body:
            if not isinstance(line, ast.Assign):
                continue
            name = ast.unparse(line.targets[0])
            if name in ("ROWS", "EXPECTED_ROWS"):
                line.value = ast.copy_location(ast.Constant(int(rows)), line.value)
                print(f"{name} = {int(rows):,}, the load for {os.environ['SIZE']}.", flush=True)
    code = compile(step, step_file, "exec")
    exec(code, {"__name__": "__main__", "__file__": step_file})  # noqa: S102


def show(error):
    """Prints the error of a step, as Python does when it ends with one. Returns the exit status."""
    sys.stdout.flush()  # what the step printed comes first
    if not isinstance(error, SystemExit):
        traceback.print_exception(error)
        return 1
    if error.code is None or isinstance(error.code, int):
        return error.code or 0
    print(error.code, file=sys.stderr)
    return 1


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
status = 1
try:
    sys.argv = [step_file]
    run(step_file)
    status = 0
except (Exception, SystemExit) as error:
    status = show(error)  # now, and not at the end, to see it before the pause
finally:
    seconds = time.monotonic() - start
    outcome = "failed" if status else "finished"
    print(f"{app_name} {outcome} after {seconds:.1f} seconds.", flush=True)
    if os.environ.get("HOLD"):
        hold()
    spark.stop()
    print(f"  In a moment, its Spark UI will be at {history_url}\n", flush=True)
sys.exit(status)
