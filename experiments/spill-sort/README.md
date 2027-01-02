# The daily export gets slower every week

## The incident

Every night a job exports all events, ordered by customer and time. Nobody has touched the code in months, but it takes longer every week. The cluster is the same size it has always been, there are no errors, and no task has failed.

The last change on record is a commit called "tune shuffle partitions".

## Run it

```sh
task run EXP=spill-sort
```

The first run also generates the data. When it ends, open the Spark UI from the `Spark UI afterwards` link, which can need a few seconds to work. The code is in `problem.py`, and the cluster settings are in `compute.conf`.

## Investigate

1. **Jobs:** the code writes once. How many jobs did it start, and what is each one for?
2. **Stages:** which stage takes most of the time? How many tasks does it have?
3. **Stages > the slowest stage:** compare the tasks in Summary Metrics. Is one much slower than the rest, or are they all alike?
4. **Same page:** some rows in Summary Metrics only appear when something goes wrong. Which ones are here, and what do they mean?
5. **SQL / DataFrame:** open the query and find the operator that reports the same symptom.
6. **Executors:** look at *Storage Memory* and *Cores*. How much memory does each executor have, and how many tasks share it at once?

Write down your diagnosis before you go on.

## Fix it

Two different changes solve this: one in the code, one in the cluster. Try your own in `problem.py` or `compute.conf`, run it again, and compare both runs in the [History Server](http://localhost:18080).

It is fixed when the rows from question 4 are gone. If you changed the number of partitions and the rows are still there, compare the number you chose with the number of tasks in the stage.

Then run the solutions, and read `SOLUTION.md`:

```sh
task run EXP=spill-sort STEP=solution_1_more_partitions
task run EXP=spill-sort STEP=solution_2_bigger_executor
```
