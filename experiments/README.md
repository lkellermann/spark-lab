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

| Size | CPUs | Memory | Executors | Tasks at a time |
|---|---|---|---|---|
| `xsmall` | 2 | 4 GB | 1, in the container of the driver | 1 |
| `small` | 4 | 8 GB | 2, with 1 core each | 2 |
| `medium` | 8 | 16 GB | 2, with 3 cores each | 6 |
| `large` | 12 | 24 GB | 3, with 3 cores each | 9 |

To create the one for `medium`, use `colima start --cpus 8 --memory 16 --vm-type vz --mount-type virtiofs`, and change the CPUs and the memory for the others.

The data is in a folder of the Mac that Colima shares, and the spill and the shuffle are on the disk of the virtual machine.

### Containers of each size

`task up SIZE=<name>` divides the virtual machine between these containers. The values are the most that each one can use:

| Container | `xsmall` | `small` | `medium` | `large` |
|---|---|---|---|---|
| Driver | 1.75 CPUs, 3 GB | 0.5 CPU, 1 GB | 1 CPU, 1 GB | 1 CPU, 1 GB |
| Workers | None | 2, with 1.25 CPUs and 2.625 GB each | 2, with 3 CPUs and 7 GB each | 3, with 3.33 CPUs and 7.33 GB each |
| Spark Master | 0.5 CPU, 256 MB | 0.5 CPU, 256 MB | 0.5 CPU, 256 MB | 0.5 CPU, 256 MB |
| History Server | 0.5 CPU, 320 MB | 0.5 CPU, 320 MB | 0.5 CPU, 320 MB | 0.5 CPU, 320 MB |
| Grafana | 1 CPU, 640 MB | 1 CPU, 640 MB | 1 CPU, 640 MB | 1 CPU, 640 MB |

- **The driver and the workers** leave 1 CPU and 1 GB free for the virtual machine, the Spark Master, the History Server and Grafana. On `xsmall`, they leave only 0.25 CPU, because 1 of its 2 CPUs would be almost idle. On `small`, they leave another 0.75 GB for Grafana.
- **The executors** get only a part of the memory of their container, because it also has to fit what Java uses outside the heap. Each experiment chooses how much, and its `SOLUTION.md` has the value for each size.
