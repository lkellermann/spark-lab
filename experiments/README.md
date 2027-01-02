# Experiments

Each folder has one experiment. [Pick one by what was reported](../README.md#solve-an-experiment), or [add yours](../CONTRIBUTING.md#add-an-experiment).

## Compare your numbers

The `SOLUTION.md` of each experiment has its load and its results on each [size](../README.md#choose-a-size), and more details of a run on `medium`, the default one. To compare them with yours:

- **Rows, partitions, input and shuffle** should be about the same on any machine with the same size.
- **Spill, cached partitions and the files left by `OPTIMIZE`** can change in each run.
- **Times** depend on the machine, so only compare times from your own runs. They do not include the one that Spark takes to start. A bigger size does not have to be faster, because it also has more data.

## Reference machine

The numbers in each `SOLUTION.md` come from this machine, unless it says otherwise. It has two parts: a computer, and a virtual machine in it that runs Docker.

### Computer

| Part | Reference |
|---|---|
| Model | MacBook Pro with an Apple M3 Max, 16 CPUs and 48 GB of memory |
| System | macOS 27.2 |
| Virtual machines | Colima 0.10.3, with `vz` and `virtiofs` |
| Docker | Engine 29.5.2, on ARM |

### Virtual machine of each size

| Size | CPUs | Memory | Executors | Tasks at a time | Grafana |
|---|---|---|---|---|---|
| `xsmall` | 2 | 4 GB | 1, in the container of the driver | 1 | Off |
| `small` | 4 | 8 GB | 2, with 1 core each | 2 | On |
| `medium` | 8 | 16 GB | 2, with 3 cores each | 6 | On |
| `large` | 12 | 24 GB | 3, with 3 cores each | 9 | On |

Each one ran `task up SIZE=<name>`, which divides the virtual machine [between the containers](../README.md#choose-a-size). To create the one for `medium`, use `colima start --cpus 8 --memory 16 --vm-type vz --mount-type virtiofs`, and change the CPUs and the memory for the others.

The data is in a folder of the Mac that Colima shares, and the spill and the shuffle are on the disk of the virtual machine.
