# One dashboard is fast, the other one reads the whole table

## The incident

Two dashboards read the same Delta table of incidents. The daily one shows one day for every state, and it opens quickly. The new one shows one state for the whole year. It returns about 2% of the rows, but it reads the whole table every time.

The table was partitioned by day two years ago, when only the daily dashboard existed.

## Run it

```sh
task run EXP=data-layout
```

The first run also generates the data. Open the Spark UI from the links printed in the terminal; the History Server needs a few seconds after the run ends. The code is in `problem.py`, and the cluster settings are in `compute.conf`.

## Investigate

1. **Jobs:** find the last job of each dashboard by its description, and open its stage. How much *Input* does each one read?
2. **SQL / DataFrame > the query of each dashboard:** click the *Scan parquet* operator. How many files does it read?
3. **Same page, state dashboard:** compare *number of output rows* in the scan and in the *Filter* next to it. How many rows does it read, and how many does it keep?
4. **Plan Details, at the bottom of the same page:** which scan has something in *PartitionFilters*, and which one only has *PushedFilters*?
5. How big is the average file? Is that a good size for this table?

Write down your diagnosis before you go on.

## Fix it

Both dashboards need to be fast, so partitioning by state instead of by day only moves the problem. Find a layout that helps both, write a copy of the table with it, and run the same queries on the copy.

It is fixed when the state dashboard skips most of the files, and the daily one still does.

Then run the solutions, and read `SOLUTION.md`:

```sh
task run EXP=data-layout STEP=solution_1_zorder
task run EXP=data-layout STEP=solution_2_liquid_clustering
```
