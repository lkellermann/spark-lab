# Solution: cache-memory

## Diagnosis

The table does not fit in memory. `persist()` keeps all 8 columns, but at most 6 of the 16 partitions fit. With a memory-only storage level, Spark drops the rest and reads it again from the source every time.

Reading it again is also more expensive than before. Without the cache, each report reads only the one or two columns that it needs. With the cache, Spark has to rebuild complete partitions, so it reads all 8 columns.

## What the Spark UI shows

1. **Storage:** 38% of the table is cached (6 of 16 partitions), using 685 MB. In some runs, fewer partitions are left at the end.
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
- **`cache()`:** it writes to disk what does not fit in memory. Reports 2 and 3 get faster, but writing the cache makes report 1 take 14.4 s. The three reports take 17.2 s, and only 4.2 s without a cache.
- **`StorageLevel.MEMORY_ONLY` in PySpark:** it also serializes the data. Here the executors ran out of memory and the job failed. The steps use the definition from Scala, which does not serialize.

## Expected numbers

### On each size

Measured on the [reference machine](../README.md#reference-machine), in the virtual machine of each size. **Load** is what the experiment uses on it.

|  | Measure | `xsmall` | `small` | `medium` | `large` |
|---|---|---|---|---|---|
| **Load** | Rows | 6,000,000 | 10,000,000 | 12,000,000 | 18,000,000 |
|  | Size of the data | 811 MB | 1,351 MB | 1,621 MB | 2,430 MB |
|  | Memory of each executor | 1 GB | 1 GB | 1 GB | 1 GB |
| `setup` | Time | 43 s | 42 s | 21 s | 26 s |
| `problem` | Cached partitions | 4 of 10 | 5 of 13 | 6 of 16 | 8 of 22 |
|  | Time | 43 s | 46 s | 29 s | 33 s |
| `solution_1_cache_fewer_columns` | Cached partitions | 10 of 10 | 13 of 13 | 16 of 16 | 22 of 22 |
|  | Time | 12 s | 13 s | 8 s | 8 s |
| `solution_2_no_cache` | Cached partitions | none | none | none | none |
|  | Time | 10 s | 12 s | 6 s | 7 s |

### More about `medium`

| Step | Cached | Input of report 3 | Report 1 | Report 2 | Report 3 |
|---|---|---|---|---|---|
| `problem` | 6 of 16 partitions | 1706 MB | 15.5 s | 6.1 s | 6.1 s |
| `storageFraction` at 0.8 | 6 of 16 partitions | 1706 MB | 15.9 s | 6.7 s | 6.4 s |
| `cache()` | 16 of 16 partitions, on disk | 1644 MB | 14.4 s | 1.8 s | 1.0 s |
| `solution_1_cache_fewer_columns` | 16 of 16 partitions | 166 MB | 3.6 s | 1.0 s | 0.7 s |
| `solution_2_no_cache` | none | 77 MB | 2.6 s | 0.8 s | 0.8 s |

The number of cached partitions of `problem` can change between runs. The *Input* stays at about 1.7 GB.
