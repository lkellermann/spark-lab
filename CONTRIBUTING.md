# Contributing to Spark Lab

*[Leia em português](CONTRIBUTING.pt-br.md)*

Thank you for helping. You do not need to write code: a clear report of something that did not work also helps.

- **To report a problem or suggest an idea,** open an [issue](https://github.com/lkellermann/spark-lab/issues/new/choose). There is a form for a bug, a feature and an experiment, and you can also start from a blank one.
- **To report a vulnerability,** follow [SECURITY.md](SECURITY.md). Do not open a public issue for it.
- **To fix or improve something,** see [Propose a change](#propose-a-change).
- **To share a Spark problem that others can learn from,** see [Add an experiment](#add-an-experiment). If you do not want to write it, suggest it in an issue.

## Propose a change

You need what the [README](README.md#get-started) lists, and [uv](https://docs.astral.sh/uv/getting-started/installation/), which runs the linters. If `docker/` changed on `main` after the latest release, the first `task up` builds the image, and downloads about 1.8 GB.

1. **Fork** the repository, clone your fork, and create a branch from `main`.
2. **Install the git hook** with `task setup`. It checks the files of each commit.
3. **Make the change.** If you change the [Dockerfile](docker/Dockerfile) or a file that it copies, the next `task up` builds the image again.
4. **Check it** with `task lint`. If you changed an experiment, also run `task test EXP=<name>`, with the cluster started. See [all the checks](#check-your-changes).
5. **Commit** with a [conventional message](#write-the-commit-message).
6. **Open a pull request** to `main`, and fill in its template. Delete the parts that do not apply.

The pull request needs a green `passed` check, which includes the linters, and the experiments and the image scan if your change affects them. It also has to be up to date with `main`.

This guide, the README and the pages in [docs](docs) are in English and Portuguese. If you can only write one of them, say so in the pull request.

## Add an experiment

Copy [experiments/_template](experiments/_template) to `experiments/<name>`, with a name in lowercase letters, numbers and hyphens. Then fill in its files:

| File | What goes in it |
|---|---|
| `README.md` | The incident, and questions that the Spark UI can answer. Describe only the symptoms, not the cause |
| `setup.py` | Generates the data. Keep it small, and the same on every run. The number of rows goes in a constant called `ROWS`, for the `medium` size |
| `problem.py` | The job with the problem |
| `compute.conf` | The Spark settings of every step. For a single step, use `<step>.conf`. A value can come from the size of the cluster, such as `${WORKER_MAX_HEAP}` |
| `solution_1_<short_name>.py` | A fix. Add one file for each |
| `SOLUTION.md` | The cause, what each fix costs, and the load and the numbers to expect on each size |

[spill-sort](experiments/spill-sort) is a complete example. When yours works:

1. In [docker/config](docker/config), add its rows for the other [sizes](README.md#choose-a-size), such as `SPILL_SORT_ROWS`. About the same number per core is a good start.
2. Run `task test EXP=<name>`, which runs every step. If you can, also try another size, such as `task up SIZE=small`.
3. Write its load and the numbers you measured in its `SOLUTION.md`. For a size that you did not run, write `not measured`.
4. Add it to the table in [README.md](README.md#solve-an-experiment) and in [README.pt-br.md](README.pt-br.md#resolva-um-experimento). `task list` finds it by itself.

## Check your changes

| Command | What it does |
|---|---|
| `task setup` | Installs a git hook that checks the files of each commit |
| `task lint` | Checks every file, and fixes what it can |
| `task scan` | Looks for known vulnerabilities in the image, building it if its files changed |
| `task test EXP=<name>` | Runs every step of an experiment, to check that none fails |
| `task release:test` | Tests the scripts that compute the [versions](docs/maintaining.md#publish-a-version) and list the dependencies |
| `task deps` | Lists what the lab [depends on](docs/maintaining.md#update-the-dependencies), and which ones Dependabot does not update |

The checks cover Python, Markdown, shell scripts, the Dockerfile, Docker Compose and GitHub Actions. Each pull request runs them too, and also the experiments that it changes. If it changes the cluster, which is `docker/`, `taskfile.dist.yml` or the CI itself, it runs all of them. Every Monday, the CI runs everything on `main`.

The scan looks for known vulnerabilities, and fails on a critical one that has a fix. Update the package, or, if the vulnerability does not affect the lab, accept it in [.grype.yaml](.grype.yaml) with the reason. [SECURITY.md](SECURITY.md) explains the rules.

The pull request and the git hook run the scan if you change `.grype.yaml` or what the image is made of: the Dockerfile, `pom.xml` or `requirements.txt`. The git hook needs Docker and [Grype](https://github.com/anchore/grype#installation), whose database takes about 4 GB. To commit without it, use `SKIP=grype git commit`.

## Write the commit message

Use [conventional commits](https://www.conventionalcommits.org/en/v1.0.0/). The first line, such as `docs: add the Apache-2.0 license.`, ends with a period and has up to 100 characters.

The type matters, because it decides the number of the [next version](docs/maintaining.md#publish-a-version).
