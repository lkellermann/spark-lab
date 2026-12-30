# Copying a table takes far longer than reading it

## The incident

A job copies the payments table to another system. It has no joins and no aggregations: it reads the table and writes it. Even so, it takes several times longer than any other job that reads the whole table, and its executors write a lot of data to their local disks.

The number of rows in the copy has always matched the source.

## Run it

```sh
task run EXP=useless-distinct
```

The first run also generates the data. Open the Spark UI from the links printed in the terminal; the History Server needs a few seconds after the run ends. The code is in `problem.py`, and the cluster settings are in `compute.conf`.

## Investigate

1. **Jobs:** the code only reads and writes. How many stages does *Copy payments* have, and how many would a plain copy need?
2. **Stages:** compare *Input* with *Shuffle Write*. How much of the table moves between the executors?
3. **Same page:** do the stages spill?
4. **SQL / DataFrame > the query:** which operators sit between the scan and the write? How many rows go in, and how many come out?
5. Which line of `problem.py` creates those operators?

Write down your diagnosis before you go on.

## Fix it

You can only remove that line if you know it does nothing. Find a cheap way to prove it first, then compare it with this step:

```sh
task run EXP=useless-distinct STEP=check_duplicates
```

It is fixed when *Copy payments* has a single stage and no shuffle.

Then run the solution, and read `SOLUTION.md`:

```sh
task run EXP=useless-distinct STEP=solution_1_no_distinct
```
