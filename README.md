# Spark Lab

[![CI](https://github.com/lkellermann/spark-lab/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/lkellermann/spark-lab/actions/workflows/ci.yml)
[![Image scan](https://github.com/lkellermann/spark-lab/actions/workflows/image-scan.yml/badge.svg?branch=main)](https://github.com/lkellermann/spark-lab/actions/workflows/image-scan.yml)
[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/lkellermann/spark-lab/badge)](https://scorecard.dev/viewer/?uri=github.com/lkellermann/spark-lab)

*[Leia em português](README.pt-br.md)*

Learn to find and fix Spark performance problems on a small cluster that runs on your own machine.

Each experiment simulates a pipeline with a problem. You run it, look for the cause in the Spark UI, try a fix, and then compare it with the solutions. The cluster runs `Spark 4.3.0` with `Delta Lake 4.5.0` in Docker, so there are no cloud costs.

This repository is about analyzing Spark applications. It is **not** a data analytics project, so do not expect complex transformations or data enrichment.

## Get started

You need:

- [Git](https://git-scm.com/downloads)
- [Docker Engine](https://docs.docker.com/engine/install/) and [Docker Compose](https://docs.docker.com/compose/), with about 8 CPUs and 14 GB of memory for Docker. On a Mac, use [Docker Desktop](https://docs.docker.com/desktop/setup/install/mac-install/) or [Colima](https://github.com/abiosoft/colima), and set the CPUs and the memory there
- About 15 GB of free disk space: 5 GB for the images, and up to 7 GB for the data of all the experiments
- [Task](https://taskfile.dev/), a task runner (alternative to Make)
- A Unix-like environment, which is highly recommended

```sh
git clone https://github.com/lkellermann/spark-lab.git
cd spark-lab
task up                    # start the cluster
task list                  # see the experiments
task run EXP=spill-sort    # run the problem, generating its data if needed
task down                  # stop the cluster
```

The first `task up` takes longer, because it downloads the Spark image, of about 530 MB, and the one of [Grafana](#monitor-with-grafana), of about 1 GB. If there is no published image for the files in `docker/`, it builds one, and downloads about 1.8 GB.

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
5. **Compare** with the solutions. Run them with `STEP`, and leave `SOLUTION.md` for last, because it has the answers.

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
| `task up MONITORING=false` | Starts the cluster without [Grafana](#monitor-with-grafana) |
| `task up VERSION=1.0.0` | Starts the cluster with the image of a [published version](../../releases), only this time |
| `task down` | Stops the cluster, keeping data, logs and metrics |

### Use SQL

`task sql` opens the command line of Spark SQL. End each query with `;`. To run a single query, or to read the data of an experiment by its path:

```bash
task sql -- -e 'SELECT count(*) FROM delta.`/opt/spark/data/data-layout/incidents`'
```

- **Tables:** the ones you create by name are kept in `data/warehouse`.
- **One at a time:** only one session can be open. It uses all the cores of the cluster, so `task run` waits until you leave it.
- **Leave with `exit;`:** closing the terminal does not end the session. If that happens, `task sql` offers to stop it.
- **Monitoring:** each session is a run in Grafana, named `spark-sql/<date>-<time>`. This does not work if you start `spark-sql` yourself inside the container.

## Where to look

| To see | Open |
|---|---|
| The Spark UI of a running application | The first link printed by `task run` |
| The Spark UI of a finished application | History Server, <http://localhost:18080> |
| The workers and the applications of the cluster | Spark Master UI, <http://localhost:9090> |
| CPU, memory, the JVM and the tasks over time | [Grafana](#monitor-with-grafana), <http://localhost:3000> |
| The complete logs of the driver and the executors | The [`executor-logs`](#read-the-logs) folder |

The first link only works while the application runs. If it ends before you can open it, use `HOLD=true` or the History Server, which shows a run a few seconds after it ends.

### If you know Databricks

| Databricks | Here |
|---|---|
| Compute page | Spark Master UI |
| Spark UI of a running cluster | The first link printed by `task run` |
| Spark UI of a finished job | History Server |
| Notebook | `problem.py` and the other steps, in the Databricks notebook source format |
| Spark config of the cluster | `compute.conf`, or `<step>.conf` for a single step |

## Monitor with Grafana

`task up` also starts Grafana, at <http://localhost:3000>. The Spark Lab dashboard has:

- **Containers:** the CPU, memory, disk writes and network of each one, and the free disk space.
- **JVM:** the heap and garbage collections of the driver and the executors.
- **Tasks:** the running, succeeded and failed tasks of each run, the time and size of every task, and the spill and shuffle.
- **Logs:** a panel each for `stdout`, `stderr` and `log4j`, at the bottom.

Click a run in the table to zoom in on it, or click its `App ID` to open it in the History Server. To see only some of the containers, choose them in `Container` at the top. The charts and logs of the driver and the executors follow it, but the table of runs and the finished tasks do not change. Each container has the same colour in every chart, and an executor has the colour of its worker.

### Read the charts

- **Skewed data:** look for dots far above the others in `Task time` and `Task size`, or for a stage with a max far above its 75th percentile in the table next to the runs. The size of a task is what it read, from files or the cache and from the shuffle.
- **Spill and shuffle:** they come from Spark, with the same values as the Spark UI. Spark only counts a task when it ends, so they go up in steps. To see the files grow while the tasks run, look at the free disk space. All containers share one disk, so there is one line for all of them.
- **Disk writes:** use them to see when the disk is busy, not to measure spill. Linux writes files some time after Spark does, and never writes the ones deleted before that.
- **Failed tasks:** a run can succeed with some, because Spark tries each task up to 4 times. Tasks that Spark stops itself, for example because their stage failed, are not counted as succeeded or failed.

### What it costs

- **Time and memory:** it adds about 2 seconds to each run and uses about 600 MB of memory. Only compare the times of runs that both had it on, or both had it off.
- **Disk:** its image is about 1 GB to download. Metrics are kept for a year, or until they use 2 GB. Logs have no limit. Both survive `task down`. To delete them, run `docker volume rm spark-lab_monitoring-data` with the cluster stopped.
- **Access:** the monitoring container can control Docker through its socket, which it needs to read the metrics of the containers.

To run without it, use `task up MONITORING=false`. The history is kept, but it will not have the runs you make in the meantime.

## Read the logs

Every run writes its logs to `executor-logs/<application>`, with or without the monitoring. `driver` has the logs of the driver, and `0`, `1` and so on have the ones of each executor:

| File | What it has |
|---|---|
| `stdout` | On the driver, everything the Python code prints, including its errors |
| `stderr` | The Spark logs, written by Log4j. On the executors, also what Python code prints inside a task |
| `gc.log` | The garbage collection log of the JVM |

- **In the terminal:** `task run` leaves out the `INFO` lines and a few warnings that every run has. The files have everything.
- **While it runs:** the driver logs are in `executor-logs/running` until the run ends.
- **If the driver fails** before it has an application, they go to `executor-logs/not-started-<run>`.
- **With `task sql`:** there is no `driver` folder, because the driver only writes to your terminal. In Grafana, the `stdout` and `stderr` panels are empty, but `log4j` has the tasks that failed. If Spark rejects a query before running it, for example because of a wrong column name, the error is only in your terminal.
- **Cleaning up:** nothing deletes the logs, not even `task down`.

In Grafana, use the filters at the top to choose the driver or an executor, the Log4j level, or a text. The `stderr` panel does not repeat the Log4j lines. The download button on the right of each panel saves the lines that pass the filters as text, JSON or CSV, up to the last 5000. For the complete logs, use the files above.

## Add an experiment

Copy [experiments/_template](experiments/_template), and add the experiment to the table [above](#solve-an-experiment). `task list` finds it by itself.

If you change the [Dockerfile](docker/Dockerfile) or a file that it copies, the next `task up` builds the image again.

## Check your changes

You also need [uv](https://docs.astral.sh/uv/getting-started/installation/), which runs the linters.

| Command | What it does |
|---|---|
| `task setup` | Installs a git hook that checks the files of each commit |
| `task lint` | Checks every file, and fixes what it can |
| `task scan` | Looks for known vulnerabilities in the image, building it if its files changed |
| `task test EXP=<name>` | Runs every step of an experiment, to check that none fails |
| `task release:test` | Tests the scripts that compute the [versions](#publish-a-version) and list the dependencies |
| `task deps` | Lists what the lab [depends on](#update-the-dependencies), and which ones Dependabot does not update |

The checks cover Python, Markdown, shell scripts, the Dockerfile, Docker Compose and GitHub Actions. Each pull request runs them too, and also the experiments that it changes. If it changes the cluster, which is `docker/`, `taskfile.dist.yml` or the CI itself, it runs all of them. Every Monday, the CI runs everything on `main`.

The scan looks for known vulnerabilities, and fails on a critical one that has a fix. Update the package, or, if the vulnerability does not affect the lab, accept it in [.grype.yaml](.grype.yaml) with the reason. [SECURITY.md](SECURITY.md) explains the rules.

The pull request and the git hook run the scan if you change `.grype.yaml` or what the image is made of: the Dockerfile, `pom.xml` or `requirements.txt`. The git hook needs Docker and [Grype](https://github.com/anchore/grype#installation), whose database takes about 4 GB. To commit without it, use `SKIP=grype git commit`.

## Contribute

- **To report a problem or suggest an idea,** open an [issue](https://github.com/lkellermann/spark-lab/issues).
- **To report a vulnerability,** follow [SECURITY.md](SECURITY.md). Do not open a public issue for it.
- **To propose a change,** fork the repository and open a pull request to `main`. See how to [add an experiment](#add-an-experiment) and how to [check your changes](#check-your-changes).

The pull request needs a green `passed` check, which includes the linters, and the experiments and the image scan if your change affects them. It also has to be up to date with `main`.

Use [conventional commits](https://www.conventionalcommits.org/en/v1.0.0/). The first line, such as `docs: add the Apache-2.0 license.`, ends with a period and has up to 100 characters.

## Update the dependencies

Every week, [Dependabot](.github/dependabot.yml) opens pull requests with the new versions, and the CI runs every experiment with the ones that the cluster uses. It only reads some files, so a link in the Dockerfile would be left out. Add a jar to [pom.xml](docker/pom.xml), and a Python package to [requirements.txt](docker/requirements.txt).

`task deps` lists the ones to update by hand first, with the latest version of Spark, Task and uv. For another version of Spark, change these together:

- **In the [Dockerfile](docker/Dockerfile):** `SPARK_VERSION`, the checksum of the download, and the version of Py4J in `PYTHONPATH`.
- **In [pom.xml](docker/pom.xml):** the name of the `delta-spark` jar, which has the version of Spark that it is made for. If there is no jar for it yet, wait for the next Delta Lake.

## Publish a version

The lab has its own versions, such as `v1.1.0`. The git tags are their only source, so there is no file to change. Each version starts as a candidate, to try before the release. You need uv and the [GitHub CLI](https://cli.github.com/).

```sh
task release:rc               # publish a candidate, such as v1.1.0-rc.1
task up VERSION=1.1.0-rc.1    # try it
task release:promote          # release the latest candidate, as v1.1.0
```

- **`task release:rc`** creates the tag on your current commit, which has to be on `main` on GitHub. GitHub then builds and tests the image for Intel/AMD and ARM, publishes it, and creates a pre-release. Without `VERSION`, `task up` never downloads a candidate.
- **`task release:promote`** releases the same image, without building it again. From then on, `task up` downloads it. To release another candidate, use `RC_TAG=v1.1.0-rc.1`.

Each release has two files, `sbom-amd64.spdx.json` and `sbom-arm64.spdx.json`, which list the packages of the image. After publishing a release, candidates included, nobody can change its files or move its tag. If you delete it, its number cannot be used again.

The number comes from what changed since the last release:

| Change | Next version |
|---|---|
| A commit with `!`, such as `feat!: ...` | Major, `v2.0.0` |
| A `feat` commit, or another version of Spark or Delta Lake | Minor, `v1.1.0` |
| Anything else | Patch, `v1.0.1` |

- **To raise it,** use `BUMP`, such as `task release:rc BUMP=major`. It never lowers the number, and the next candidates keep it.
- **If a file in `.github/workflows` changes on `main` after a candidate,** GitHub does not let it be promoted. Create another candidate.
- **If the image scan fails on a Monday,** the published image is missing a security fix. Publish another version, even if nothing else changed.

## About this project

- The first experiments used a 24 GB dataset and a different cluster. They are in the [`spark-apps-archive`](https://github.com/lkellermann/spark-lab/tree/spark-apps-archive/spark-apps) tag.
- Reference: [Setting up a Spark standalone cluster on Docker in layman terms](https://medium.com/@MarinAgli1/setting-up-a-spark-standalone-cluster-on-docker-in-layman-terms-8cbdc9fdd14b)

## License

[Apache License 2.0](LICENSE). The image also has Spark, Delta Lake and other software, each with its own license.
