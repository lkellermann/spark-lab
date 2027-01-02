# Spark Lab

[![Latest release](https://img.shields.io/github/v/release/lkellermann/spark-lab)](https://github.com/lkellermann/spark-lab/releases/latest)
[![Latest candidate](https://img.shields.io/github/v/release/lkellermann/spark-lab?include_prereleases&filter=*-rc.*&label=candidate&color=orange)](https://github.com/lkellermann/spark-lab/releases)
[![Spark version](https://img.shields.io/badge/dynamic/regex?url=https%3A%2F%2Fraw.githubusercontent.com%2Flkellermann%2Fspark-lab%2Fmain%2Fdocker%2FDockerfile&search=SPARK_VERSION%3D%28%5B0-9.%5D%2B%29&replace=%241&label=Spark&color=blue)](https://spark.apache.org/)
[![Delta Lake version](https://img.shields.io/badge/dynamic/regex?url=https%3A%2F%2Fraw.githubusercontent.com%2Flkellermann%2Fspark-lab%2Fmain%2Fdocker%2Fpom.xml&search=%3Cdelta%5C.version%3E%28%5B0-9.%5D%2B%29%3C&replace=%241&label=Delta%20Lake&color=blue)](https://delta.io/)

[![CI](https://github.com/lkellermann/spark-lab/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/lkellermann/spark-lab/actions/workflows/ci.yml)
[![Image scan](https://github.com/lkellermann/spark-lab/actions/workflows/image-scan.yml/badge.svg?branch=main)](https://github.com/lkellermann/spark-lab/actions/workflows/image-scan.yml)
[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/lkellermann/spark-lab/badge)](https://scorecard.dev/viewer/?uri=github.com/lkellermann/spark-lab)

*[Leia em português](README.pt-br.md)*

Learn to find and fix Spark performance problems on a small cluster that runs on your own machine.

Each experiment simulates a pipeline with a problem. You run it, look for the cause in the Spark UI, try a fix, and then compare it with the solutions. The Spark UI is the web page where Spark shows what a job did. The cluster runs Spark and Delta Lake in Docker, so there are no cloud costs.

It is for data engineers who write Spark jobs and want to practice finding out why one is slow. The data is generated and the jobs are short on purpose, because the point is the diagnosis, and not the transformations. If you use Databricks, [Where to look](#where-to-look) shows where each thing is here.

**[Get started](#get-started)** · [Experiments](#solve-an-experiment) · [Commands](#commands) · [Where to look](#where-to-look) · [Update or remove](#manage-the-lab) · [Contribute](#contribute)

## Get started

### 1. Check what you need

| You need | Details |
|---|---|
| Docker | [Docker Engine](https://docs.docker.com/engine/install/) and [Docker Compose](https://docs.docker.com/compose/), with at least 2 CPUs and 4 GB of memory. The default [size](#choose-a-size) needs 8 CPUs and 16 GB for Docker alone, so use `small` if your computer has 16 GB in total. On a Mac, use [Docker Desktop](https://docs.docker.com/desktop/setup/install/mac-install/), which has both, or [Colima](https://github.com/abiosoft/colima) |
| [Task](https://taskfile.dev/) | A task runner (alternative to Make), for the commands of the lab. On a Mac, install it with `brew install go-task` |
| [Git](https://git-scm.com/downloads) | `task up` uses it, even if you do not clone the repository |
| Free disk space | About 15 GB: 5 GB for the images, and up to 7 GB for the data of all the experiments, or 10 GB on the `large` [size](#choose-a-size) |
| Free ports | 3000, 9090 and 18080 |
| System | macOS or Linux. Windows was not tested yet, but the lab may work in [WSL 2](https://learn.microsoft.com/windows/wsl/install). If you try it, [tell us how it went](../../issues) |

> [!TIP]
> **With Colima,** also install Docker and Compose with `brew install docker docker-compose`, and follow the note that Homebrew shows about `cliPluginsExtraDirs`. Then start it with the CPUs and the memory of your [size](#choose-a-size), such as `colima start --cpus 4 --memory 8` for `small`, because it only uses 2 CPUs and 2 GB by default. If it is already running, run `colima stop` first.
>
> **With Docker Desktop,** set the CPUs and the memory in its settings.

### 2. Download the lab

> [!IMPORTANT]
> Use a folder that Docker can see, such as one inside your home folder.

Download the [latest release](../../releases/latest), which comes in a folder with the version in its name, and enter it. You can also [use Git or another version](#other-ways-to-get-the-lab):

```sh
curl -fsSL https://github.com/lkellermann/spark-lab/releases/latest/download/spark-lab.tar.gz | tar -xz
cd spark-lab-*
```

### 3. Run your first experiment

Start the cluster. The first time, this downloads two images: Spark (about 530 MB) and [Grafana](docs/monitoring.md) (about 1 GB). If Docker has less than 16 GB of memory, use a [smaller size](#choose-a-size), such as `task up SIZE=small`:

```sh
task up
```

Then run the job with the problem. The first run also generates its data:

```sh
task run EXP=spill-sort
```

When it ends, open the `Spark UI afterwards` link under `spill-sort / problem`. The other link only works during the run, and `spill-sort / setup` only generates the data.

Now open [spill-sort](experiments/spill-sort), which describes the incident and what to look for. You have already done its "Run it" part. Leave its `SOLUTION.md` for last, because it has the answers. When you finish, stop the cluster with `task down`.

### Choose a size

The cluster has four sizes, for Docker with different resources. To use another one, run `task up SIZE=<name>`. The driver plans the work, and the workers run it, split into tasks:

| Size | Docker needs | Driver | Workers | Spark runs |
|---|---|---|---|---|
| `xsmall` | 2 CPUs, 4 GB | 1.75 CPUs, 3 GB | None: the driver does their work | 1 task at a time |
| `small` | 4 CPUs, 8 GB | 0.5 CPU, 1 GB | 2, with 1.25 CPUs and 2.625 GB each | 2 tasks at a time |
| `medium` (default) | 8 CPUs, 16 GB | 1 CPU, 1 GB | 2, with 3 CPUs and 7 GB each | 6 tasks at a time |
| `large` | 12 CPUs, 24 GB | 1 CPU, 1 GB | 3, with 3.33 CPUs and 7.33 GB each | 9 tasks at a time |

Every experiment works on every size. The amount of data changes with the size, so the problem shows up on all of them. After you change the size, the next run of each experiment generates its data again. The `SOLUTION.md` of each one has its numbers on every size.

The CPUs and the memory of each size are in [docker/config](docker/config), with one file for each. The number of rows is in the `rows.conf` of each experiment.

## Solve an experiment

Pick one by what was reported:

| Experiment | What was reported |
|---|---|
| [spill-sort](experiments/spill-sort) | The daily export gets slower every week |
| [cache-memory](experiments/cache-memory) | We cached the table, and the reports got slower |
| [data-layout](experiments/data-layout) | One dashboard is fast, the other one reads the whole table |
| [partition-pruning](experiments/partition-pruning) | The February report reads the whole year |
| [useless-distinct](experiments/useless-distinct) | Copying a table takes far longer than reading it |
| [vectored-reads](experiments/vectored-reads) | The job reads millions of rows, but Spark says it read almost no data |

Then:

1. **Read** the `README.md` of the experiment. It describes the incident and asks questions that the Spark UI can answer.
2. **Run** the problem with `task run EXP=<name>`.
3. **Investigate** in the Spark UI, from the links printed by the run, to find the slow stage and what it does. Then look at [Grafana](docs/monitoring.md#read-the-charts), which shows how the run used the CPU, the memory and the disk over time.
4. **Fix** it in `problem.py` or `compute.conf`, run it again, and compare both runs in the [History Server](http://localhost:18080), which keeps the Spark UI of every finished run.
5. **Compare** with the solutions. Run them with `STEP`, and leave `SOLUTION.md` for last, because it has the answers. Your times will be different, see [how to compare your numbers](experiments/README.md#compare-your-numbers).

### Commands

#### Experiments

| Command | What it does |
|---|---|
| `task list` | Lists the experiments |
| `task run EXP=<name>` | Runs the problem, generating its data if needed |
| `task run EXP=<name> STEP=<file without .py>` | Runs another step, such as a solution |
| `task run EXP=<name> HOLD=true` | Keeps the application alive until you press Enter |
| `task clean EXP=<name>` | Deletes the data of an experiment |
| `task sql` | Opens the [SQL command line](#use-sql) |

#### Cluster

| Command | What it does |
|---|---|
| `task up` | Starts the cluster, in the `medium` size. You can combine the options below, such as `task up SIZE=small MONITORING=false` |
| `task up SIZE=small` | Starts the cluster in [another size](#choose-a-size): `xsmall`, `small`, `medium` or `large` |
| `task up MONITORING=false` | Starts the cluster without [Grafana](docs/monitoring.md) |
| `task up VERSION=1.0.0` | Starts the cluster with the image of a [published version](../../releases). The next `task up` goes back to the usual one |
| `task down` | Stops the cluster, keeping data, logs and metrics |

### Use SQL

`task sql` opens the command line of Spark SQL. End each query with `;`. To run a single query, such as one that reads the data of an experiment by its path:

```bash
task sql -- 'SELECT count(*) FROM parquet.`/opt/spark/data/spill-sort/events`'
```

- **Tables:** the ones you create by name are kept in `data/warehouse`.
- **One at a time:** the cluster runs one application at a time. While a session is open, `task run` says that it is waiting, and starts when you leave the session.
- **Leave with `exit;`:** closing the terminal does not end the session. If that happens, `task sql` offers to stop it.

## Where to look

| To see | Open | In Databricks |
|---|---|---|
| A running application | The "Spark UI while it runs" link, printed by `task run` | Spark UI |
| A finished application | [History Server](http://localhost:18080) | Spark UI |
| The workers and the applications of the cluster | [Spark Master UI](http://localhost:9090) | Compute page |
| CPU, memory, the JVM and the tasks over time | [Grafana](http://localhost:3000) | Metrics tab |
| The complete logs of the driver and the executors | The [`executor-logs`](docs/monitoring.md#read-the-logs) folder | Driver logs tab |

The link of a running application stops working when it ends. If that happens before you can open it, use `HOLD=true` or the History Server, which shows a run a few seconds after it ends.

Grafana starts with the cluster. To leave it out, use `task up MONITORING=false`. See [how to read its charts and the logs](docs/monitoring.md), and [what it costs](docs/monitoring.md#what-it-costs).

**If you know Databricks,** `problem.py` and the other steps are notebooks, in the Databricks source format. `compute.conf` is the Spark config of the cluster, and `<step>.conf` is the one of a single step. The number of rows is a Spark setting too: `spark.lab.rows`, with the value of `rows.conf`.

## Manage the lab

### Other ways to get the lab

**With Git,** which makes it easier to undo your changes. The code can be newer than the latest release, and then the first `task up` builds the image, and downloads about 1.8 GB:

```sh
git clone https://github.com/lkellermann/spark-lab.git
cd spark-lab
```

**The latest [candidate](../../releases),** to try the next version before its release. Enter its folder, and start it with its version, such as `task up VERSION=1.0.0-rc.4`. Without `VERSION`, `task up` builds the image:

```sh
url=$(curl -fsSL https://api.github.com/repos/lkellermann/spark-lab/releases | grep -o 'https://[^"]*-rc\.[0-9]*/spark-lab\.tar\.gz' | head -1)
curl -fsSL "$url" | tar -xz
```

**A specific [version](../../releases),** with its number in the address:

```sh
curl -fsSL https://github.com/lkellermann/spark-lab/releases/download/v1.0.0/spark-lab.tar.gz | tar -xz
cd spark-lab-1.0.0
```

### Update or remove the lab

**To update,** download the latest release again, and enter the new folder by its full name, such as `cd spark-lab-1.1.0`. With two versions, `cd spark-lab-*` fails or opens the old one. Each version has its own folder, with its own data and logs, so delete the old one when you no longer need it. If you already have that version, the command replaces your changes to its files.

**To free disk space,** delete the data of an experiment with `task clean EXP=<name>`, while the cluster is running. `data-layout` grows the most, because each run of its solutions adds files.

**To remove the lab,** run `task down` and `docker volume rm spark-lab_monitoring-data`, and delete its folder. On Linux, that needs `sudo`, because the containers create files as root. Then delete its images, which `docker images` shows as `ghcr.io/lkellermann/spark-lab`, `spark-lab-base` and `grafana/otel-lgtm`.

## Contribute

Reports, ideas, fixes and new experiments are welcome. [CONTRIBUTING.md](CONTRIBUTING.md) explains how to send them. For a vulnerability, follow [SECURITY.md](SECURITY.md) instead of opening an issue.

To update the dependencies or publish a version, see [docs/maintaining.md](docs/maintaining.md).

## License and credits

Copyright 2024-2026 Leandro Kellermann de Oliveira. Licensed under the [Apache License 2.0](LICENSE). The image also has Spark, Delta Lake and other software, each with its own license.

The first version of the cluster was based on the article [Setting up a Spark standalone cluster on Docker in layman terms](https://medium.com/@MarinAgli1/setting-up-a-spark-standalone-cluster-on-docker-in-layman-terms-8cbdc9fdd14b).
