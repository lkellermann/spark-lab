# Spark Lab

**The provided Docker Images are now being maintained in a different [repository](https://github.com/leandroasaservice/spark-compose). Refer to it for new updates**

This repository provides a small environment for `Spark 3.5.7` experiments with `Delta Lake 3.3.2` support.

## Objectives

The objective of this project is to provide files to a developer run experiments in a pseudo `Spark 3.5.7` cluster in client mode with Delta Lake support. This environment is suitable for running small experiments as the ones in [experiments](experiments), including Delta Lake features like liquid clustering and Z-Order optimization.

## What not to expect?

This repository is **not** about a data analytics project. It's about analyzing Spark applications. Do not expect to find complex transformations or examples of data enrichment.

## Dependencies

- [Docker Engine](https://docs.docker.com/engine/install/)
- [Docker Compose](https://docs.docker.com/compose/)
- [Task](https://taskfile.dev/) - Task runner (alternative to Make)

Unix-like environments are highly recommended.

## Simulations

Each folder in [experiments](experiments) is a self-contained simulation of a pipeline problem. It has the code that generates the data, the code with the problem, and the solutions. You run the problem, find the cause in the Spark UI, and then compare it with the solutions.

```sh
task up                    # start the cluster (builds the image the first time)
task list                  # see the experiments
task run EXP=spill-sort    # run the problem, generating its data if needed
```

Every run prints its Spark UI links. Start with the `README.md` of the experiment. `SOLUTION.md` has the answers, so leave it for last.

| Command | What it does |
|---|---|
| `task run EXP=<name> STEP=<file without .py>` | Runs another step, such as a solution |
| `task run EXP=<name> HOLD=true` | Keeps the application alive until you press Enter |
| `task up WORKERS=3` | Starts the cluster with more workers |
| `task up MONITORING=false` | Starts the cluster without Grafana, see [below](#how-to-monitor-cpu-memory-and-the-jvm) |
| `task clean EXP=<name>` | Deletes the data of an experiment |
| `task down` | Stops the cluster, keeping data, logs and metrics |

The default cluster has 2 workers with 4 cores and 4 GB each. Docker needs about 8 CPUs and 14 GB of memory for it.

### If you know Databricks

| Databricks | Here |
|---|---|
| Compute page | Spark Master UI, <http://localhost:9090> |
| Spark UI of a running cluster | The first link printed by `task run` |
| Spark UI of a finished job | History Server, <http://localhost:18080> |
| Notebook | `problem.py` and the other steps, in the Databricks notebook source format |
| Spark config of the cluster | `compute.conf`, or `<step>.conf` for a single step |

To add an experiment, copy [experiments/_template](experiments/_template).

The first experiments of this project used a 24 GB dataset and a different cluster. They are in the [`spark-apps-archive`](https://github.com/lkellermann/spark-lab/tree/spark-apps-archive/spark-apps) tag.

## How to monitor an application execution?

To monitor the application execution, the developer can access the `Spark Master UI` at `localhost:9090`

![Spark Master UI](images/spark-master.png "Spark Master UI")

## How to access the Spark UI for previously executed applications?

To access the Spark UI for previously executed application, just access the `Spark History Server UI`at `localhost:18080`.

![Spark History Server UI](images/spark-history.png "Spark History Server UI")

## How to monitor CPU, memory and the JVM?

`task up` also starts Grafana, at <http://localhost:3000>. The Spark Lab dashboard has the CPU, memory, disk writes and network of every container, the heap and garbage collections of the driver and the executors, and their logs. It also has the running, succeeded and failed tasks of each run, the time and size of every task, the spill and shuffle, and the free disk space. Click a run in the table to zoom in on it. To see only some of the containers, choose them in `Container` at the top. The charts and logs of the driver and the executors follow it. The table of runs and the finished tasks do not change. Each container has the same colour in every chart, and an executor has the colour of its worker.

- A run can succeed with failed tasks, because Spark tries each task up to 4 times. Tasks that Spark stops itself, for example because their stage failed, are not counted as succeeded or failed.
- To find skewed data, look for dots far above the others in `Task time` and `Task size`, or for a stage with a max far above its 75th percentile in the table next to the runs. The size of a task is what it read, from files or the cache and from the shuffle.
- Spill and shuffle come from Spark, with the same values as the Spark UI. Spark only counts a task when it ends, so they go up in steps.
- To see spill and shuffle files grow while the tasks run, look at the free disk space. All containers share one disk, so there is one line for all of them.
- Use the disk writes to see when the disk is busy, not to measure spill. Linux writes files some time after Spark does, and never writes the ones deleted before that.
- Metrics are kept for a year, or until they use 2 GB. Logs have no limit. Both survive `task down`. To delete them, run `docker volume rm spark-lab_monitoring-data` with the cluster stopped.
- It adds about 2 seconds to each run and uses about 600 MB of memory. Only compare the times of runs that both had it on, or both had it off.
- The first `task up` downloads its image, which is about 1 GB.
- The monitoring container can control Docker through its socket, which it needs to read the metrics of the containers.

To run without it, use `task up MONITORING=false`. The history is kept, but it will not have the runs you make in the meantime.

## Where are the driver and executor logs?

In `executor-logs/<application>`, with or without the monitoring. `driver` has the logs of the driver, and `0`, `1` and so on have the ones of each executor:

| File | What it has |
| --- | --- |
| `stdout` | On the driver, everything the Python code prints, including its errors |
| `stderr` | The Spark logs, written by Log4j. On the executors, also what Python code prints inside a task |
| `gc.log` | The garbage collection log of the JVM |

The driver logs are in `executor-logs/running` until the run ends. If the driver fails before it has an application, they go to `executor-logs/not-started-<run>`. Nothing deletes the logs, not even `task down`.

With the monitoring on, `stdout`, `stderr` and `log4j` also have a panel each at the bottom of the dashboard. There, `stderr` does not repeat the Log4j lines. Use the filters at the top to choose the driver or an executor, the Log4j level, or a text. The download button on the right of each panel saves the lines that pass the filters as text, JSON or CSV, up to the last 5000. For the complete logs, use the files above.

## References

- [Setting up a Spark standalone cluster on Docker in layman terms](https://medium.com/@MarinAgli1/setting-up-a-spark-standalone-cluster-on-docker-in-layman-terms-8cbdc9fdd14b)
