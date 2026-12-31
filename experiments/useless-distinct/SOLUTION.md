# Solution: useless-distinct

## Diagnosis

`distinct()` compares whole rows. To find duplicates, Spark has to bring equal rows to the same task, so it groups by every column and shuffles the entire table. `payment_id` is already unique, so all that work removes nothing.

## What the Spark UI shows

1. **Jobs:** *Copy payments* has two stages with a shuffle between them. A plain copy needs one stage.
2. **Stages:** the first stage reads 767 MB and writes 774 MB of shuffle. The whole table moves.
3. **Stages:** both stages spill, because the aggregation keeps complete rows in memory.
4. **SQL / DataFrame:** there are two *HashAggregate* operators with an *Exchange* between them. 10 million rows go in, and 10 million come out.
5. The line is `payments.distinct()`.

## Fixes

| Step | Change | What it costs |
|---|---|---|
| `solution_1_no_distinct` | Removes the `distinct()` | Nothing, as long as the key stays unique |

`check_duplicates` gives you the proof first. It groups by `payment_id` only, so it shuffles 54 MB instead of 774 MB. If you are worried about future duplicates, run it as a data quality check that raises an alert. A `distinct()` would hide the problem instead.

### If there are duplicates

`dropDuplicates(["payment_id"])` compares one column, but it still has to move the complete rows. Here it saves about a quarter of the task time, and the shuffle is just as big. Use it because it is correct for your data, not to save time. The best place to remove duplicates is where they enter the table, for example with a `MERGE`.

## Expected numbers

Measured on the [reference machine](../../README.md#compare-your-numbers). The values are the sum of all stages.

| Step | Shuffle write | Spill (memory) | Spill (disk) | Total task time | Query duration |
|---|---|---|---|---|---|
| `problem` | 774 MB | 2432 MB | 1284 MB | 54 s | 8.5 s |
| `dropDuplicates(["payment_id"])` | 796 MB | 1424 MB | 1032 MB | 44 s | 7.1 s |
| `check_duplicates` | 54 MB | 1636 MB | 148 MB | 30 s | 5.2 s |
| `solution_1_no_distinct` | 0 | 0 | 0 | 9 s | 2.1 s |

The spill of `problem` can change between runs. Most had the values above, but others had 2548 and 2896 MB in memory, and 1346 and 1532 MB on disk. The shuffle was always the same.
