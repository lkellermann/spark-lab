# Solution: data-layout

## Diagnosis

The table is partitioned by `incident_date`, so Spark can only skip files when a query filters by date. The state dashboard filters by `state`, and every daily file has rows of all 50 states. Spark has to open all 365 files to keep 2% of the rows.

Partitioning by both columns is not the way out: 365 days x 50 states is 18,250 folders of about 20 KB each.

## What the Spark UI shows

1. **Jobs:** the last job of the state dashboard reads 371 MB. The one of the daily dashboard reads less than 1 MB. Do not compare the durations: the first query also loads the Delta log, and here that takes longer than reading the data.
2. **SQL / DataFrame:** the daily scan reads 1 file. The state scan reads 365.
3. **Scan and Filter:** the state scan returns 5 million rows, and the filter keeps about 100 thousand.
4. **Plan Details:** the daily scan has *PartitionFilters*, which skip whole folders. The state scan only has *PushedFilters*, which can skip data using the minimum and maximum of each file. They do not help when every file has every state.
5. The average file has less than 1 MB, far too small. One partition per day only makes sense when each day has a lot of data.

## Fixes

| Step | Change | What it costs |
|---|---|---|
| `solution_1_zorder` | No partitions, and `OPTIMIZE ... ZORDER BY (state, incident_date)` | Rewrites the table. You have to repeat the columns every time you run `OPTIMIZE` |
| `solution_2_liquid_clustering` | No partitions, `CLUSTER BY (state, incident_date)`, and `OPTIMIZE` | Rewrites the table once. Readers and writers must support the clustering feature |

Both put similar states and dates in the same files. The minimum and maximum of each file become narrow, and Spark can skip files with either filter.

Prefer liquid clustering for a new table: here it skips more files in both queries, and you can change the columns later without recreating the table.

The daily dashboard gets a bit worse, from 1 file to between 5 and 10. That is the price of helping both queries. If nobody filtered by state, partitioning by day would still win.

### Check that the table is clustered

With this version of Delta, `df.write.option("clusterBy", "state,incident_date")` runs without errors and does nothing. Look at `clusteringColumns` to be sure:

```sql
DESCRIBE DETAIL delta.`/opt/spark/data/data-layout/incidents_clustered`
```

Even with `CLUSTER BY`, writing this table did not sort it. `OPTIMIZE` did.

## Expected numbers

### On each size

Measured on the [reference machine](../README.md#reference-machine), in the virtual machine of each size. **Load** is what the experiment uses on it.

|  | Measure | `xsmall` | `small` | `medium` | `large` |
|---|---|---|---|---|---|
| **Load** | Rows | 1,500,000 | 2,500,000 | 5,000,000 | 7,500,000 |
|  | Size of the data | 103 MB | 172 MB | 342 MB | 513 MB |
|  | Memory of each executor | 1.5 GB | 1.5 GB | 1.5 GB | 1.5 GB |
| `setup` | Time | 14 s | 23 s | 14 s | 15 s |
| `problem` | Files read for one state | 365 | 365 | 365 | 365 |
|  | Time | 16 s | 27 s | 15 s | 14 s |
| `solution_1_zorder` | Files read for one state | 23 | 31 | 48 | 61 |
|  | Time | 46 s | 56 s | 35 s | 34 s |
| `solution_2_liquid_clustering` | Files read for one state | 18 | 24 | 42 | 54 |
|  | Time | 46 s | 54 s | 34 s | 38 s |

### More about `medium`

The values are from the scan of each dashboard.

| Step | Files in the table | Daily: files read | State: files read | State: size read |
|---|---|---|---|---|
| `problem` | 365 | 1 | 365 | 342 MB |
| `solution_1_zorder` | 170 | 10 | 48 | 97 MB |
| `solution_2_liquid_clustering` | 170 | 5 | 42 | 85 MB |

`compute.conf` sets a target of 2 MB per file, so this small table has enough files to skip. Do not copy that setting to a real table.

The number of files changes between runs. In several runs, the clustered table read 5 to 7 files for the daily dashboard, and 35 to 45 for the state one.
