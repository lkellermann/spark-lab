# Solution: spill-sort

## Diagnosis

The sort spills to disk. The job sets `spark.sql.shuffle.partitions` to the number of cores, 6 on `medium`, and the data kept growing while that number stayed the same. Each partition is now too big for the memory of the task that sorts it.

**The memory each task gets.** Spark reserves 300 MB of the executor heap and uses 60% of the rest (`spark.memory.fraction`) for execution and storage:

```text
(1024 MB - 300 MB) x 0.6 = 434 MB per executor
434 MB / 3 tasks at once = about 145 MB per task
```

**The memory each task needs.** The shuffle writes 925 MB, so each of the 6 partitions is about 154 MB. That is the compressed size. In memory, sorting one takes about 310 MB.

## What the Spark UI shows

1. **Jobs:** there are 4 jobs for one write. Spark reads the Parquet schema, samples the data to choose the sort ranges, writes the shuffle, and then sorts.
2. **Stages:** the slowest tasks are in the last stage, which has 6 tasks.
3. **Summary Metrics:** all 6 tasks take about the same time, so this is not skew. With skew, a few tasks get most of the data, so the maximum would be far above the median.
4. **Summary Metrics:** the *Spill (memory)* and *Spill (disk)* rows only appear when a stage spills. They measure the same data: its size in memory, and its size once written to disk.
5. **SQL / DataFrame:** the *Sort* operator reports a spill size.
6. **Executors:** each one has 434 MB of memory, shared by 3 cores.

## Fixes

| Step | Change | What it costs |
|---|---|---|
| `solution_1_more_partitions` | 64 shuffle partitions, and a 32 MB target size for AQE | Nothing here. Far too many partitions would add scheduling overhead |
| `solution_2_bigger_executor` | Executors with all the memory of their worker, 6 GB on `medium`, and the same code | Six times the memory, and it spills again once the data grows enough |

Prefer the first one: it fixes the cause without paying for a bigger cluster.

### Why solution 1 has two settings

With only `spark.sql.shuffle.partitions` at 64, the job does not spill either, but it has little room left. Adaptive Query Execution (AQE) merges small partitions until they reach `spark.sql.adaptive.advisoryPartitionSizeInBytes`, which is 64 MB by default. It turned the 64 partitions into 17, and sorting each one took 106 of the 145 MB that a task has. With the second setting there are 34, and each one takes 54 MB, so the data can double before it spills again.

The target size alone is not enough. AQE merges these partitions but does not split them, so 6 partitions would stay 6.

To see it, remove the second setting and look for *AQEShuffleRead* in the SQL tab.

## Expected numbers

### On each size

Measured on the [reference machine](../README.md#reference-machine), in the virtual machine of each size. **Load** is what the experiment uses on it.

|  | Measure | `xsmall` | `small` | `medium` | `large` |
|---|---|---|---|---|---|
| **Load** | Rows | 6,000,000 | 8,000,000 | 12,000,000 | 18,000,000 |
|  | Size of the data | 483 MB | 643 MB | 963 MB | 1,443 MB |
|  | Memory of each executor | 1 GB | 1 GB | 1 GB | 1 GB |
| `setup` | Time | 21 s | 21 s | 13 s | 16 s |
| `problem` | Spill (memory) | 608 MB | 608 MB | 672 MB | 1,120 MB |
|  | Time | 19 s | 18 s | 11 s | 11 s |
| `solution_1_more_partitions` | Spill (memory) | 0 | 0 | 0 | 0 |
|  | Time | 14 s | 17 s | 10 s | 10 s |
| `solution_2_bigger_executor` | Memory of each executor | 1.5 GB | 1.5 GB | 6 GB | 6 GB |
|  | Spill (memory) | 0 | 0 | 0 | 0 |
|  | Time | 16 s | 17 s | 10 s | 11 s |

### More about `medium`

All values are from the last stage.

| Step | Tasks | Spill (memory) | Spill (disk) | Peak memory per task | Total task time |
|---|---|---|---|---|---|
| `problem` | 6 | 672 MB | 512 MB | 144 MB | 19 s |
| 64 partitions only | 17 | 0 | 0 | 106 MB | 20 s |
| `solution_1_more_partitions` | 34 | 0 | 0 | 54 MB | 17 s |
| `solution_2_bigger_executor` | 6 | 0 | 0 | 309 MB | 17 s |

The whole job takes about 10 seconds in every case, because the data is small and local disks are fast. Judge the fix by the spill, not by the clock.
