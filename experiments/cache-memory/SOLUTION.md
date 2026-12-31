# Solution: cache-memory

## Diagnosis

The table does not fit in memory. `persist()` keeps all 8 columns, but at most 6 of the 16 partitions fit. With a memory-only storage level, Spark drops the rest and reads it again from the source every time.

Reading it again is also more expensive than before. Without the cache, each report reads only the one or two columns that it needs. With the cache, Spark has to rebuild complete partitions, so it reads all 8 columns.

## What the Spark UI shows

1. **Storage:** 38% of the table is cached (6 of 16 partitions), using 685 MB. In some runs, only 4 or 5 partitions are left at the end.
2. **Jobs:** reports 2 and 3 take more than 6 seconds each. Without a cache, they take less than 1.
3. **Stages:** every report has an *Input* of about 1.7 GB: up to 685 MB from the cache, and the rest from Parquet. Report 1 pays twice, because one job fills the cache and the next one reads it.
4. **SQL / DataFrame:** the scan below *InMemoryTableScan* reads 8 columns. The reports use 3 in total.
5. **Executors:** each one has 434 MB for storage and execution, 868 MB in total. The table needs about 1.8 GB.

## Fixes

| Step | Change | What it costs |
|---|---|---|
| `solution_1_cache_fewer_columns` | Selects 3 columns before `persist()` | 166 MB of memory. Someone has to update the list when a report needs a new column |
| `solution_2_no_cache` | Removes the cache | Nothing here |

Prefer the second one. Parquet stores each column separately, so reading two columns of this table is already cheap. A cache pays off when the cached result was expensive to compute, such as a big join, and when it fits in memory.

### What does not help

- **`spark.memory.storageFraction`:** raising it from 0.5 to 0.8 still leaves room for only 6 partitions. It protects cached data from being evicted by a shuffle or a sort, but it does not add memory.
- **`cache()`:** it writes to disk what does not fit in memory. Here the executors ran out of memory while they built the cache. Spark started new ones, but the same task failed 4 times, and the job stopped after more than a minute, still in report 1.
- **`StorageLevel.MEMORY_ONLY` in PySpark:** it also serializes the data. Here the executors ran out of memory and the job failed. The steps use the definition from Scala, which does not serialize.

## Expected numbers

Measured on the [reference machine](../../README.md#compare-your-numbers).

| Step | Cached | Input of report 3 | Report 1 | Report 2 | Report 3 |
|---|---|---|---|---|---|
| `problem` | 4 of 16 partitions | 1694 MB | 14.0 s | 6.7 s | 6.5 s |
| `storageFraction` at 0.8 | 6 of 16 partitions | 1706 MB | 14.4 s | 6.8 s | 6.3 s |
| `solution_1_cache_fewer_columns` | 16 of 16 partitions | 166 MB | 2.9 s | 0.7 s | 0.6 s |
| `solution_2_no_cache` | none | 77 MB | 2.2 s | 0.9 s | 0.7 s |

The number of cached partitions of `problem` changes between runs, from 4 to 6, which is as many as with `storageFraction`. The *Input* stays at about 1.7 GB.
