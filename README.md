# Spark Lab

[![CI](https://github.com/lkellermann/spark-lab/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/lkellermann/spark-lab/actions/workflows/ci.yml)
[![Image scan](https://github.com/lkellermann/spark-lab/actions/workflows/image-scan.yml/badge.svg?branch=main)](https://github.com/lkellermann/spark-lab/actions/workflows/image-scan.yml)
[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/lkellermann/spark-lab/badge)](https://scorecard.dev/viewer/?uri=github.com/lkellermann/spark-lab)
[![Latest release](https://img.shields.io/github/v/release/lkellermann/spark-lab)](https://github.com/lkellermann/spark-lab/releases/latest)
[![Latest candidate](https://img.shields.io/github/v/release/lkellermann/spark-lab?include_prereleases&filter=*-rc.*&label=candidate&color=orange)](https://github.com/lkellermann/spark-lab/releases)

*[Leia em português](README.pt-br.md)*

Learn to find and fix Spark performance problems on a small cluster that runs on your own machine.

Each experiment simulates a pipeline with a problem. You run it, look for the cause in the Spark UI, try a fix, and then compare it with the solutions. The cluster runs `Spark 4.3.0` with `Delta Lake 4.5.0` in Docker, so there are no cloud costs.

This repository is about analyzing Spark applications. It is **not** a data analytics project, so do not expect complex transformations or data enrichment.

## Get started

You need:

- [Git](https://git-scm.com/downloads), which `task up` uses even if you do not clone the repository
- [Docker Engine](https://docs.docker.com/engine/install/) and [Docker Compose](https://docs.docker.com/compose/), with about 8 CPUs and 14 GB of memory for Docker. On a Mac, use [Docker Desktop](https://docs.docker.com/desktop/setup/install/mac-install/), and set them there, or [Colima](https://github.com/abiosoft/colima), and start it with `colima start --cpus 8 --memory 16`, because it only uses 2 CPUs and 2 GB by default
- About 15 GB of free disk space: 5 GB for the images, and up to 7 GB for the data of all the experiments
- [Task](https://taskfile.dev/), a task runner (alternative to Make)
- A Unix-like environment, which is highly recommended

Get the lab in one of these ways, in a folder that Docker can see, such as one inside your home folder.

**The [latest release](../../releases/latest),** which is the best option to solve the experiments:

```sh
curl -fsSL https://github.com/lkellermann/spark-lab/releases/latest/download/spark-lab.tar.gz | tar -xz
```

**The latest code, with Git.** It is easier to undo your changes this way, but the code can be newer than the latest release, and then the first `task up` builds the image, and downloads about 1.8 GB:

```sh
git clone https://github.com/lkellermann/spark-lab.git
```

**The latest [candidate](../../releases),** to try the next version before its release. Start it with its version, such as `task up VERSION=1.0.0-rc.4`, or `task up` builds the image:

```sh
url=$(curl -fsSL https://api.github.com/repos/lkellermann/spark-lab/releases | grep -o 'https://[^"]*-rc\.[0-9]*/spark-lab\.tar\.gz' | head -1)
curl -fsSL "$url" | tar -xz
```

Each one creates a folder, such as `spark-lab-1.0.0`, or `spark-lab` with Git. Open a terminal in it, start the cluster, and run the problem of an experiment, which generates its data first:

```sh
task up
task list
task run EXP=spill-sort
```

When you finish, stop the cluster with `task down`.

The first `task up` takes longer, because it downloads the Spark image, of about 530 MB, and the one of [Grafana](docs/monitoring.md), of about 1 GB. If you change the files in `docker/`, the next one builds the image, and downloads about 1.8 GB.

- **To get a specific [version](../../releases),** use its address in the first command, such as `https://github.com/lkellermann/spark-lab/releases/download/v1.0.0/spark-lab.tar.gz`.
- **To update,** download the latest release again. Each version has its own folder, with its own data and logs, so delete the old one when you no longer need it. If you already have that version, the command replaces your changes to its files.
- **To change the lab itself,** see [CONTRIBUTING.md](CONTRIBUTING.md#propose-a-change).

## Solve an experiment

Pick one by what was reported:

| Experiment | What was reported |
|---|---|
| [spill-sort](experiments/spill-sort) | The daily export gets slower every week |
| [cache-memory](experiments/cache-memory) | We cached the table, and the reports got slower |
| [data-layout](experiments/data-layout) | One dashboard is fast, the other one reads the whole table |
| [partition-pruning](experiments/partition-pruning) | The February report reads the whole year |
| [useless-distinct](experiments/useless-distinct) | Copying a table takes far longer than reading it |
| [vectored-reads](experiments/vectored-reads) | The job reads millions of rows, but Spark says almost no data |

Then:

1. **Read** the `README.md` of the experiment. It describes the incident and asks questions that the Spark UI can answer.
2. **Run** the problem with `task run EXP=<name>`.
3. **Investigate** in the Spark UI, from the links printed by the run.
4. **Fix** it in `problem.py` or `compute.conf`, run it again, and compare both runs in the [History Server](http://localhost:18080).
5. **Compare** with the solutions. Run them with `STEP`, and leave `SOLUTION.md` for last, because it has the answers. Your times will be different, see [Compare your numbers](#compare-your-numbers).

### Commands

| Command | What it does |
|---|---|
| `task list` | Lists the experiments |
| `task run EXP=<name>` | Runs the problem, generating its data if needed |
| `task run EXP=<name> STEP=<file without .py>` | Runs another step, such as a solution |
| `task run EXP=<name> HOLD=true` | Keeps the application alive until you press Enter |
| `task clean EXP=<name>` | Deletes the data of an experiment |
| `task sql` | Opens the [SQL command line](#use-sql) |
| `task up` | Starts the cluster, with 2 workers of 4 cores and 4 GB each |
| `task up WORKERS=3` | Starts the cluster with more workers |
| `task up MONITORING=false` | Starts the cluster without [Grafana](docs/monitoring.md) |
| `task up VERSION=1.0.0` | Starts the cluster with the image of a [published version](../../releases), only this time |
| `task down` | Stops the cluster, keeping data, logs and metrics |

### Use SQL

`task sql` opens the command line of Spark SQL. End each query with `;`. To run a single query, or to read the data of an experiment by its path:

```bash
task sql -- 'SELECT count(*) FROM delta.`/opt/spark/data/data-layout/incidents`'
```

- **Tables:** the ones you create by name are kept in `data/warehouse`.
- **One at a time:** only one session can be open. It uses all the cores of the cluster, so `task run` says that it is waiting, and starts when you leave the session.
- **Leave with `exit;`:** closing the terminal does not end the session. If that happens, `task sql` offers to stop it.

## Where to look

| To see | Open |
|---|---|
| The Spark UI of a running application | The first link printed by `task run` |
| The Spark UI of a finished application | History Server, <http://localhost:18080> |
| The workers and the applications of the cluster | Spark Master UI, <http://localhost:9090> |
| CPU, memory, the JVM and the tasks over time | [Grafana](docs/monitoring.md), <http://localhost:3000> |
| The complete logs of the driver and the executors | The [`executor-logs`](docs/monitoring.md#read-the-logs) folder |

The first link only works while the application runs. If it ends before you can open it, use `HOLD=true` or the History Server, which shows a run a few seconds after it ends.

Grafana starts with the cluster. It uses about 600 MB of memory and adds about 2 seconds to each run, so you can leave it out with `task up MONITORING=false`. See [how to read its charts and the logs](docs/monitoring.md).

### If you know Databricks

| Databricks | Here |
|---|---|
| Compute page | Spark Master UI |
| Spark UI of a running cluster | The first link printed by `task run` |
| Spark UI of a finished job | History Server |
| Notebook | `problem.py` and the other steps, in the Databricks notebook source format |
| Spark config of the cluster | `compute.conf`, or `<step>.conf` for a single step |

### Compare your numbers

Each `SOLUTION.md` has the numbers of a run on the default cluster:

- **Rows, partitions, input and shuffle** should be about the same on any machine.
- **Spill, cached partitions and the files left by `OPTIMIZE`** can change in each run.
- **Times** depend on the machine, so only compare the ones of your own runs.

They come from this machine:

| Part | Reference |
|---|---|
| Computer | MacBook Pro with an Apple M3 Max and 48 GB of memory, macOS 27.2 |
| Virtual machine | Colima 0.10.3, with 8 CPUs, 16 GB, `vz` and `virtiofs` |
| Docker | Engine 29.5.2, on ARM |
| Cluster | The one of `task up`, with 2 workers of 4 cores and 4 GB each, and Grafana on |

To create the same virtual machine, use `colima start --cpus 8 --memory 16 --vm-type vz --mount-type virtiofs`. The data is in a folder of the Mac that Colima shares, and the spill and the shuffle are in the disk of the virtual machine.

## Contribute

Reports, ideas, fixes and new experiments are welcome. [CONTRIBUTING.md](CONTRIBUTING.md) explains how to send them. For a vulnerability, follow [SECURITY.md](SECURITY.md) instead of opening an issue.

To update the dependencies or publish a version, see [docs/maintaining.md](docs/maintaining.md).

## About this project

- The first experiments used a 24 GB dataset and a different cluster. They are in the [`spark-apps-archive`](https://github.com/lkellermann/spark-lab/tree/spark-apps-archive/spark-apps) tag.
- Reference: [Setting up a Spark standalone cluster on Docker in layman terms](https://medium.com/@MarinAgli1/setting-up-a-spark-standalone-cluster-on-docker-in-layman-terms-8cbdc9fdd14b)

## License

Copyright 2024-2026 Leandro Kellermann de Oliveira. Licensed under the [Apache License 2.0](LICENSE). The image also has Spark, Delta Lake and other software, each with its own license.
