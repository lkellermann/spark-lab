# Monitoring and logs

*[Leia em português](monitoring.pt-br.md)*

How to read the charts of Grafana, and where to find the logs of each run.

## Monitor with Grafana

`task up` also starts Grafana, at <http://localhost:3000>. On the `xsmall` [size](../README.md#choose-a-size) it is off, because it takes memory that the cluster may need. To use it there, run `task up SIZE=xsmall MONITORING=true`. The Spark Lab dashboard has:

- **Containers:** the CPU, memory, disk writes and network of each one, and the free disk space.
- **JVM:** the heap and garbage collections of the driver and the executors.
- **Tasks:** the running, succeeded and failed tasks of each run, the time and size of every task, and the spill and shuffle.
- **Logs:** a panel each for `stdout`, `stderr` and `log4j`, at the bottom.

Click a run in the table to zoom in on it, or click its `App ID` to open it in the History Server. You can also choose one or more applications in `App ID` at the top, where you can search by the ID or by the name of the experiment. To see only some of the containers, choose them in `Container` at the top. The charts and logs of the driver and the executors follow it, but the table of runs and the finished tasks do not change. Each container has the same colour in every chart, and an executor has the colour of its worker.

The table shows the latest 350 runs of the time range, and the charts of the driver and the executors follow it. To see more, choose 1000 or all of them in `Show` at the top. `App ID` always lists every run, so you can also choose an older one there.

Each session of `task sql` is a run too, named `spark-sql/<date>-<time>`. This does not work if you start `spark-sql` yourself inside the container.

### Read the charts

- **Skewed data:** look for dots far above the others in `Task time` and `Task size`, or for a stage with a max far above its 75th percentile in the table next to the runs. The size of a task is what it read, from files or the cache and from the shuffle.
- **Spill and shuffle:** they come from Spark, with the same values as the Spark UI. Spark only counts a task when it ends, so they go up in steps. To see the files grow while the tasks run, look at the free disk space. All containers share one disk, so there is one line for all of them.
- **Disk writes:** use them to see when the disk is busy, not to measure spill. Linux writes files some time after Spark does, and never writes the ones deleted before that.
- **Failed tasks:** a run can succeed with some, because Spark tries each task up to 4 times. Tasks that Spark stops itself, for example because their stage failed, are not counted as succeeded or failed.

### What it costs

- **Time and memory:** it adds about 2 seconds to each run and uses about 400 MB of memory. Only compare the times of runs that both had it on, or both had it off.
- **Long time ranges are slow:** it can only use 1 CPU, to leave the others to Spark. The last hour loads in about 1 second, but 7 days with hundreds of runs take 2 minutes or more, and the heap and garbage collection charts may not load. To make it faster, choose a run in `App ID`: with only one, 7 days take about 10 seconds. The charts also refresh less often when the range is longer.
- **Disk:** its image is about 1 GB to download. Metrics are kept for a year, or until they use 2 GB. Logs have no limit. Both survive `task down`. To delete them, run `docker volume rm spark-lab_monitoring-data` with the cluster stopped.
- **Access:** the monitoring container can control Docker through its socket, which it needs to read the metrics of the containers.

To run without it, use `task up MONITORING=false`. The history is kept, but it will not have the runs you make in the meantime.

## Read the logs

Every run writes its logs to `executor-logs/<application>`, with or without the monitoring. `driver` has the logs of the driver, and `0`, `1` and so on have the ones of each executor:

| File | What it has |
|---|---|
| `stdout` | On the driver, everything the Python code prints, including its errors |
| `stderr` | The Spark logs, written by Log4j. On the executors, also what Python code prints inside a task |
| `gc.log` | The garbage collection log of the JVM |

- **In the terminal:** `task run` leaves out the `INFO` lines and a few warnings that every run has. The files have everything.
- **While it runs:** the driver logs are in `executor-logs/running` until the run ends.
- **If the driver fails** before it has an application, they go to `executor-logs/not-started-<run>`.
- **With `task sql`:** there is no `driver` folder, because the driver only writes to your terminal. In Grafana, the `stdout` and `stderr` panels are empty, but `log4j` has the tasks that failed. If Spark rejects a query before running it, for example because of a wrong column name, the error is only in your terminal.
- **Cleaning up:** nothing deletes the logs, not even `task down`.

In Grafana, use the filters at the top to choose the driver or an executor, the Log4j level, or a text. The `stderr` panel does not repeat the Log4j lines. The download button on the right of each panel saves the lines that pass the filters as text, JSON or CSV, up to the last 5000. For the complete logs, use the files above.
