# The job reads millions of rows, but Spark says almost no data

## The incident

Every night, a job reads the sensor readings and calculates the averages of each sensor. An alert watches the *Input* of the job, because a low value used to mean that readings were missing. Since the cluster moved to Spark 4.3, the alert fires every night: the input went from about 200 MB to almost nothing.

The averages are correct, and the job takes as long as before. Nobody changed its code.

## Run it

```sh
task run EXP=vectored-reads
```

The first run also generates the data. Open the Spark UI from the links printed in the terminal; the History Server needs a few seconds after the run ends. The code is in `problem.py`, and the cluster settings are in `compute.conf`.

## Investigate

1. **Stages:** look at *Input* in the stage that reads the table. Then open the stage, and compare the size with the number of records next to it. Can both be right?
2. **SQL / DataFrame > the query:** click the *Scan parquet* operator. How many rows does it read, and how big are the files?
3. **Plan Details, at the bottom of the same page:** how many columns are in *ReadSchema*? The table has 8, in the order of `setup.py`. Does that explain the 200 MB of before?
4. **Environment:** look for the settings with `parquet` in their name, and compare them with [spark-defaults.conf](../../docker/lab/spark-defaults.conf), which the other experiments use.
5. Is the job wrong, or the number? Decide how you would prove it.

Write down your diagnosis before you go on.

## Fix it

There are two ways out: make Spark count the bytes again, or make the alert watch something else. Try yours in `compute.conf` or `problem.py`, run it again, and compare both runs in the [History Server](http://localhost:18080).

It is fixed when *Input* shows about 200 MB again (40 MB on `xsmall`, 75 MB on `small` and 300 MB on `large`), or when the job itself can tell that readings are missing.

Then run the solutions, and read `SOLUTION.md`:

```sh
task run EXP=vectored-reads STEP=solution_1_vectored_io_off
task run EXP=vectored-reads STEP=solution_2_check_rows
```
