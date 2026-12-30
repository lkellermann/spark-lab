# Spark Lab

**The provided Docker Images are now being maintained in a different [repository](https://github.com/leandroasaservice/spark-compose). Refer to it for new updates**

This repository provides a small environment for `Spark 3.5.7` experiments with `Delta Lake 3.3.2` support.

## Objectives

The objective of this project is to provide files to a developer run experiments in a pseudo `Spark 3.5.7` cluster in client mode with Delta Lake support. This environment is suitable for running small experiments as the ones in [experiments](experiments), including Delta Lake features like liquid clustering and Z-Order optimization.

## What not to expect?

This repository is **not** about a data analytics project. It's about analyzing Spark applications. Do not expect to find complex transformations or examples of data enrichment.

## Dependencies

- [Docker Engine](https://docs.docker.com/engine/install/)
- [Docker Compose](https://docs.docker.com/compose/)
- [Task](https://taskfile.dev/) - Task runner (alternative to Make)

Unix-like environments are highly recommended.

## Simulations

Each folder in [experiments](experiments) is a self-contained simulation of a pipeline problem. It has the code that generates the data, the code with the problem, and the solutions. You run the problem, find the cause in the Spark UI, and then compare it with the solutions.

```sh
task up                    # start the cluster (builds the image the first time)
task list                  # see the experiments
task run EXP=spill-sort    # run the problem, generating its data if needed
```

Every run prints its Spark UI links. Start with the `README.md` of the experiment. `SOLUTION.md` has the answers, so leave it for last.

| Command | What it does |
|---|---|
| `task run EXP=<name> STEP=<file without .py>` | Runs another step, such as a solution |
| `task run EXP=<name> HOLD=true` | Keeps the application alive until you press Enter |
| `task up WORKERS=3` | Starts the cluster with more workers |
| `task clean EXP=<name>` | Deletes the data of an experiment |
| `task down` | Stops the cluster, keeping data and logs |

The default cluster has 2 workers with 4 cores and 4 GB each. Docker needs about 8 CPUs and 14 GB of memory for it.

### If you know Databricks

| Databricks | Here |
|---|---|
| Compute page | Spark Master UI, <http://localhost:9090> |
| Spark UI of a running cluster | The first link printed by `task run` |
| Spark UI of a finished job | History Server, <http://localhost:18080> |
| Notebook | `problem.py` and the other steps, in the Databricks notebook source format |
| Spark config of the cluster | `compute.conf`, or `<step>.conf` for a single step |

To add an experiment, copy [experiments/_template](experiments/_template).

The first experiments of this project used a 24 GB dataset and a different cluster. They are in the [`spark-apps-archive`](https://github.com/lkellermann/spark-lab/tree/spark-apps-archive/spark-apps) tag.

## How to monitor an application execution?

To monitor the application execution, the developer can access the `Spark Master UI` at `localhost:9090`

![Spark Master UI](images/spark-master.png "Spark Master UI")

## How to access the Spark UI for previously executed applications?

To access the Spark UI for previously executed application, just access the `Spark History Server UI`at `localhost:18080`.

![Spark History Server UI](images/spark-history.png "Spark History Server UI")

## References

- [Setting up a Spark standalone cluster on Docker in layman terms](https://medium.com/@MarinAgli1/setting-up-a-spark-standalone-cluster-on-docker-in-layman-terms-8cbdc9fdd14b)
