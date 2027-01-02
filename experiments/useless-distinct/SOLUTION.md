# Solution: useless-distinct

## Diagnosis

`distinct()` compares whole rows. To find duplicates, Spark has to bring equal rows to the same task, so it groups by every column and shuffles the entire table. `payment_id` is already unique, so all that work removes nothing.

## What the Spark UI shows

1. **Jobs:** *Copy payments* has two stages with a shuffle between them. A plain copy needs one stage.
2. **Stages:** the first stage reads 767 MB and writes 774 MB of shuffle. The whole table moves.
3. **Stages:** the first stage spills, because the aggregation keeps complete rows in memory.
4. **SQL / DataFrame:** there are two *HashAggregate* operators with an *Exchange* between them. 10 million rows go in, and 10 million come out.
5. The line is `payments.distinct()`.

## Fixes

| Step | Change | What it costs |
|---|---|---|
| `solution_1_no_distinct` | Removes the `distinct()` | Nothing, as long as the key stays unique |

`check_duplicates` gives you the proof first. It groups by `payment_id` only, so it shuffles 54 MB instead of 774 MB. If you are worried about future duplicates, run it as a data quality check that raises an alert. A `distinct()` would hide the problem instead.

### If there are duplicates

`dropDuplicates(["payment_id"])` compares one column, but it still has to move the complete rows. Here it saves about a tenth of the task time, and the shuffle is just as big. Use it because it is correct for your data, not to save time. The best place to remove duplicates is where they enter the table, for example with a `MERGE`.

## Expected numbers

### On each size

Measured on the [reference machine](../README.md#reference-machine), in the virtual machine of each size. **Load** is what the experiment uses on it.

|  | Measure | `xsmall` | `small` | `medium` | `large` |
|---|---|---|---|---|---|
| **Load** | Rows | 2,500,000 | 4,000,000 | 10,000,000 | 20,000,000 |
|  | Size of the data | 190 MB | 304 MB | 761 MB | 1,521 MB |
|  | Memory of each executor | 512 MB | 512 MB | 1 GB | 1 GB |
| `setup` | Time | 12 s | 14 s | 12 s | 16 s |
| `problem` | Shuffle write | 193 MB | 310 MB | 774 MB | 1,547 MB |
|  | Spill (memory) | 744 MB | 572 MB | 1,476 MB | 2,769 MB |
|  | Time | 16 s | 15 s | 12 s | 14 s |
| `check_duplicates` | Shuffle write | 14 MB | 22 MB | 54 MB | 108 MB |
|  | Spill (memory) | 408 MB | 620 MB | 1,544 MB | 3,252 MB |
|  | Time | 10 s | 12 s | 8 s | 10 s |
| `solution_1_no_distinct` | Shuffle write | 0 | 0 | 0 | 0 |
|  | Spill (memory) | 0 | 0 | 0 | 0 |
|  | Time | 5 s | 7 s | 4 s | 5 s |

### More about `medium`

The values are the sum of all stages.

| Step | Shuffle write | Spill (memory) | Spill (disk) | Total task time | Query duration |
|---|---|---|---|---|---|
| `problem` | 774 MB | 1476 MB | 767 MB | 41 s | 9.8 s |
| `dropDuplicates(["payment_id"])` | 796 MB | 672 MB | 526 MB | 37 s | 8.5 s |
| `check_duplicates` | 54 MB | 1544 MB | 129 MB | 25 s | 6.3 s |
| `solution_1_no_distinct` | 0 | 0 | 0 | 8 s | 2.4 s |

The spill of `problem` can change between runs. The shuffle is always the same.
