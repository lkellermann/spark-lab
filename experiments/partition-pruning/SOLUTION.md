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

Measured on the default cluster.

| Step | Partitions read | Rows read | Total task time | Query duration |
|---|---|---|---|---|
| `problem` | 365 | 20,000,000 | 75 s | 12.3 s |
| UDF, before the aggregation | 365 | 20,000,000 | 77 s | 12.7 s |
| `solution_1_builtin_function` | 28 | 1,534,731 | 5 s | 2.2 s |
| `solution_2_filter_first` | 28 | 1,534,731 | 5 s | 2.2 s |

Every step also has a job with 365 tasks, called *Listing leaf files and directories*. It finds the folders and does not read the data.
