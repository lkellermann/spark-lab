# Solution: vectored-reads

## Diagnosis

The job is fine, and the number is wrong. Parquet has two ways to read the columns of a file:

- **One after the other:** the task reads a range of the file, waits for it, and asks for the next one. Spark counts the bytes that the thread of the task reads.
- **Vectored reads:** the task asks for all the ranges at once, and other threads read them. Spark does not see those bytes on local files.

Spark 3.5 only had the first one. The version of Parquet in Spark 4.3 uses the second one by default.

Vectored reads are not the vectorized reader (`spark.sql.parquet.enableVectorizedReader`). That one decodes the values in batches after they are read, and it is on in both cases.

## What the Spark UI shows

1. **Stages:** the *Input* is 103 KB for 8 million records, which is impossible for 4 columns of numbers. Those bytes are the small parts that Spark still reads the first way, such as the metadata at the end of each file. The records are right, because Spark counts them later, when it has the rows.
2. **SQL / DataFrame:** the scan returns 8 million rows from 16 files with 970 MB.
3. **Plan Details:** *ReadSchema* has 4 of the 8 columns. The other 4 are most of the table, so 200 MB is plausible and 970 MB is not what the job reads. The size in the scan is the one of the complete files.
4. **Environment:** `spark.hadoop.parquet.hadoop.vectored.io.enabled` is `true`. The other experiments set it to `false`, so that *Input* can be trusted.
5. **Grafana:** *Task size* is close to 0 too, because it comes from the same counter.

## Fixes

| Step | Change | What it costs |
|---|---|---|
| `solution_1_vectored_io_off` | Turns vectored reads off, same code | Nothing here. On cloud storage, reads can get slower |
| `solution_2_check_rows` | Counts the rows with `observe()`, and fails if there are too few | Someone has to choose the limit |

Prefer the second one in production. The alert wanted to know if readings are missing, and rows answer that better than bytes: the size also changes with the compression or with the columns that the report uses. `observe()` counts them in the same job, without reading the table twice.

### When vectored reads help

`problem` and `solution_1_vectored_io_off` take the same time here, because a local disk answers each request almost immediately. In cloud storage such as S3, each request takes many milliseconds. A query that reads a few columns far from each other, like this one, waits once instead of once per range. That is why they are on by default, and why turning them off only to fix a number is a bad trade there.

## Expected numbers

### On each size

Measured on the [reference machine](../README.md#reference-machine), in the virtual machine of each size. **Load** is what the experiment uses on it.

|  | Measure | `xsmall` | `small` | `medium` | `large` |
|---|---|---|---|---|---|
| **Load** | Rows | 1,500,000 | 3,000,000 | 8,000,000 | 12,000,000 |
|  | Size of the data | 182 MB | 364 MB | 969 MB | 1,454 MB |
|  | Memory of each executor | 1 GB | 1 GB | 1 GB | 1 GB |
| `setup` | Time | 14 s | 16 s | 15 s | 18 s |
| `problem` | Input | 102 KB | 102 KB | 103 KB | 102 KB |
|  | Time | 5 s | 8 s | 5 s | 6 s |
| `solution_1_vectored_io_off` | Input | 38 MB | 74 MB | 197 MB | 293 MB |
|  | Time | 6 s | 8 s | 5 s | 5 s |
| `solution_2_check_rows` | Input | 102 KB | 102 KB | 103 KB | 102 KB |
|  | Time | 6 s | 8 s | 5 s | 6 s |

### More about `medium`

The input is the one of the stage that reads the table.

| Step | Input | Records | Size of the files in the scan | Total task time | Query duration |
|---|---|---|---|---|---|
| `problem` | 103 KB | 8,000,000 | 970 MB | 8 s | 3.2 s |
| `solution_1_vectored_io_off` | 197 MB | 8,000,000 | 970 MB | 7 s | 3.0 s |
| `solution_2_check_rows` | 103 KB | 8,000,000 | 970 MB | 8 s | 3.3 s |
