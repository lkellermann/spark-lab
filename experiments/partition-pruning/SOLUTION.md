# Solution: partition-pruning

## Diagnosis

The filter is a Python UDF. Spark cannot look inside it, so it cannot tell which folders have February data while it plans the query. It reads all 365 folders, sends every row to a Python process, and only then drops the other months.

## What the Spark UI shows

1. **SQL / DataFrame:** the scan reads 365 partitions, 365 files and 20 million rows.
2. **Number of rows:** the rows of the other months are only dropped after the Python step, and 28 rows are left at the end.
3. **The unexpected operator:** *BatchEvalPython*. It runs the UDF, and it received 584 MB of data.
4. **Plan Details:** the scan has no *PartitionFilters*. In the solutions, they are there.
5. **Is the position of the filter the cause?** No. Spark moves a filter on the grouping column below the aggregation by itself, even when it is a UDF. That is why *BatchEvalPython* comes before the first *HashAggregate*.

## Fixes

| Step | Change | What it costs |
|---|---|---|
| `solution_1_builtin_function` | The shared function uses `date_format` instead of a UDF | Nothing |
| `solution_2_filter_first` | A date range, before the aggregation | Nothing, but every report has to write its own range |

Both read the same 28 partitions. Solution 1 still filters after the aggregation, which proves that the UDF was the problem and not the order of the lines. Filtering early is still a good habit, because Spark cannot always move the filter for you.

If a rule really needs Python, add a plain filter on the partition column too, and let the UDF work on what is left.

## Expected numbers

### On each size

Measured on the [reference machine](../README.md#reference-machine), in the virtual machine of each size. **Load** is what the experiment uses on it.

|  | Measure | `xsmall` | `small` | `medium` | `large` |
|---|---|---|---|---|---|
| **Load** | Rows | 3,000,000 | 6,000,000 | 20,000,000 | 30,000,000 |
|  | Size of the data | 28 MB | 55 MB | 183 MB | 274 MB |
|  | Memory of each executor | 1 GB | 1 GB | 1 GB | 1 GB |
| `setup` | Time | 13 s | 15 s | 10 s | 11 s |
| `problem` | Partitions read | 365 | 365 | 365 | 365 |
|  | Time | 25 s | 23 s | 22 s | 23 s |
| `solution_1_builtin_function` | Partitions read | 28 | 28 | 28 | 28 |
|  | Time | 11 s | 10 s | 6 s | 6 s |
| `solution_2_filter_first` | Partitions read | 28 | 28 | 28 | 28 |
|  | Time | 11 s | 10 s | 6 s | 6 s |

### More about `medium`

The total task time is the one of the stage that reads the orders.

| Step | Partitions read | Rows read | Total task time | Query duration |
|---|---|---|---|---|
| `problem` | 365 | 20,000,000 | 87 s | 18.2 s |
| UDF, before the aggregation | 365 | 20,000,000 | 88 s | 18.3 s |
| `solution_1_builtin_function` | 28 | 1,534,731 | 4 s | 2.4 s |
| `solution_2_filter_first` | 28 | 1,534,731 | 4 s | 2.5 s |

Every step also has a job with 365 tasks, called *Listing leaf files and directories*. It finds the folders and does not read the data.
