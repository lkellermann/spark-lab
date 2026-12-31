# The February report reads the whole year

## The incident

A report shows the revenue per day for one month. The orders table has one folder per day, so February should only need 28 of its 365 folders. The report reads all of them, and it gets slower with every month of history.

The last change moved the month filter to a function that all the monthly reports share.

## Run it

```sh
task run EXP=partition-pruning
```

The first run also generates the data. Open the Spark UI from the links printed in the terminal; the History Server needs a few seconds after the run ends. The code is in `problem.py`, and the cluster settings are in `compute.conf`.

## Investigate

1. **SQL / DataFrame > the query:** click the *Scan parquet* operator. How many partitions and files does it read?
2. **Same page:** follow the number of rows from the scan to the end. Where do the rows of the other months disappear?
3. **Same page:** which operator would you not expect in a query that only filters and sums?
4. **Plan Details, at the bottom of the page:** look for *PartitionFilters* in the scan. What does it say, or what is missing?
5. In `problem.py`, the filter comes after the aggregation. Is that the cause? Decide how you would prove it.

Write down your diagnosis before you go on.

## Fix it

Change the filter in `problem.py`, run it again, and compare both runs in the [History Server](http://localhost:18080).

It is fixed when the scan reads 28 partitions.

Then run the solutions, and read `SOLUTION.md`:

```sh
task run EXP=partition-pruning STEP=solution_1_builtin_function
task run EXP=partition-pruning STEP=solution_2_filter_first
```
