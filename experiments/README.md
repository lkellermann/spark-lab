# Experiments

Each folder has one experiment. [Pick one by what was reported](../README.md#solve-an-experiment), or [add yours](../CONTRIBUTING.md#add-an-experiment).

## Compare your numbers

Each `SOLUTION.md` has the numbers of a run on the default cluster:

- **Rows, partitions, input and shuffle** should be about the same on any machine.
- **Spill, cached partitions and the files left by `OPTIMIZE`** can change in each run.
- **Times** depend on the machine, so only compare times from your own runs.

## Reference machine

The numbers in each `SOLUTION.md` come from this machine, unless it says otherwise:

| Part | Reference |
|---|---|
| Computer | MacBook Pro with an Apple M3 Max and 48 GB of memory, macOS 27.2 |
| Virtual machine | Colima 0.10.3, with 8 CPUs, 16 GB, `vz` and `virtiofs` |
| Docker | Engine 29.5.2, on ARM |
| Cluster | The one of `task up`, with 2 workers of 4 cores and 4 GB each, and Grafana on |

To create the same virtual machine, use `colima start --cpus 8 --memory 16 --vm-type vz --mount-type virtiofs`. The data is in a folder of the Mac that Colima shares, and the spill and the shuffle are on the disk of the virtual machine.

The lab also runs with `--memory 8`: every step gave about the same numbers, and took a little longer.
