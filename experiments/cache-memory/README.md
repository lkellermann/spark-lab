# We cached the table, and the reports got slower

## The incident

Three reports read the same events, one after the other. To avoid reading the table three times, someone cached it in memory. The reports are now slower than before the change, and the executors read far more data.

There are no errors and no failed tasks.

## Run it

```sh
task run EXP=cache-memory
```

The first run also generates the data. Open the Spark UI from the links printed in the terminal; the History Server needs a few seconds after the run ends. The code is in `problem.py`, and the cluster settings are in `compute.conf`.

## Investigate

1. **Storage:** open the cached table. What fraction of it is in memory?
2. **Jobs:** compare the three reports. A cache should make the second and third ones much faster. Does it?
3. **Stages:** compare the *Input* of the three reports. After the first one, where should the data come from?
4. **SQL / DataFrame > any report:** how many columns does the scan read, and how many does the report use?
5. **Executors:** how much storage memory does each executor have? Compare it with the size of the table in memory.

Write down your diagnosis before you go on.

## Fix it

There is more than one way out, and one of them is to write less code. Try yours in `problem.py`, run it again, and compare both runs in the [History Server](http://localhost:18080).

It is fixed when the second and third reports do not read again what the first one already read, or when reading it again costs almost nothing.

Then run the solutions, and read `SOLUTION.md`:

```sh
task run EXP=cache-memory STEP=solution_1_cache_fewer_columns
task run EXP=cache-memory STEP=solution_2_no_cache
```
