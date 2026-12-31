# Solution: spill-sort

## Diagnosis

The sort spills to disk. The job sets `spark.sql.shuffle.partitions` to 8, one per core, and the data kept growing while that number stayed the same. Each partition is now too big for the memory of the task that sorts it.

**The memory each task gets.** Spark reserves 300 MB of the executor heap and uses 60% of the rest (`spark.memory.fraction`) for execution and storage:

```text
(1024 MB - 300 MB) x 0.6 = 434 MB per executor
434 MB / 4 tasks at once = about 108 MB per task
```

**The memory each task needs.** The shuffle writes 924 MB, so each of the 8 partitions is about 115 MB. That is the compressed size. In memory, sorting one takes 190 to 260 MB.

## What the Spark UI shows

1. **Jobs:** there are 4 jobs for one write. Spark reads the Parquet schema, samples the data to choose the sort ranges, writes the shuffle, and then sorts.
2. **Stages:** the slowest tasks are in the last stage, which has 8 tasks.
3. **Summary Metrics:** all 8 tasks take about the same time, so this is not skew. With skew, the maximum would be far above the median.
4. **Summary Metrics:** the *Spill (memory)* and *Spill (disk)* rows only appear when a stage spills. They measure the same data: its size in memory, and its size once written to disk.
5. **SQL / DataFrame:** the *Sort* operator reports a spill size.
6. **Executors:** each one has 434 MB of memory, shared by 4 cores.

## Fixes

| Step | Change | What it costs |
|---|---|---|
| `solution_1_more_partitions` | 64 shuffle partitions, and a 32 MB target size for AQE | Nothing here. Far too many partitions would add scheduling overhead |
| `solution_2_bigger_executor` | 4 GB executors, same code | Four times the memory, and it spills again once the data grows enough |

Prefer the first one: it fixes the cause without paying for a bigger cluster.

### Why solution 1 needs two settings

With only `spark.sql.shuffle.partitions` at 64, the job still spills. Adaptive Query Execution (AQE) merges small partitions until they reach `spark.sql.adaptive.advisoryPartitionSizeInBytes`, which is 64 MB by default. It turned the 64 partitions into 17, and most of them were still too big.

The target size alone is not enough either. AQE merges these partitions but does not split them, so 8 partitions would stay 8.

To see it, remove the second setting and look for *AQEShuffleRead* in the SQL tab.

## Expected numbers

Measured on the [reference machine](../../README.md#compare-your-numbers). All values are from the last stage.

| Step | Tasks | Spill (memory) | Spill (disk) | Peak memory per task | Total task time |
|---|---|---|---|---|---|
| `problem` | 8 | 1140 MB | 824 MB | 92 MB | 22 s |
| 64 partitions only | 17 | 1140 MB | 815 MB | 92 MB | 26 s |
| `solution_1_more_partitions` | 34 | 0 | 0 | 60 MB | 21 s |
| `solution_2_bigger_executor` | 8 | 0 | 0 | 256 MB | 20 s |

The whole job takes about 9 seconds in every case, because the data is small and local disks are fast. Judge the fix by the spill, not by the clock.
