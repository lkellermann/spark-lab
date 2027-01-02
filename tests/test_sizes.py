"""Tests of the sizes of the cluster, in docker/config, and of the load of each experiment."""

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).parent.parent
SIZES = ["xsmall", "small", "medium", "large"]
EXPERIMENTS = sorted(path.parent for path in ROOT.glob("experiments/[!_]*/setup.py"))


def read_size(name):
    lines = (ROOT / f"docker/config/{name}.env").read_text().splitlines()
    return dict(line.split("=", 1) for line in lines if line and not line.startswith("#"))


def gigabytes(value):
    return float(value[:-1]) / {"g": 1, "m": 1024}[value[-1]] if value != "0" else 0


def test_every_file_is_a_known_size():
    assert sorted(path.stem for path in ROOT.glob("docker/config/*.env")) == sorted(SIZES)
    settings = [{key for key in read_size(name) if not key.endswith("_ROWS")} for name in SIZES]
    assert all(keys == settings[0] for keys in settings), "A setting is missing in a size."


@pytest.mark.parametrize("name", SIZES)
def test_one_cpu_and_one_gigabyte_stay_for_the_virtual_machine(name):
    size = read_size(name)
    workers = int(size["WORKERS"])
    cpus = float(size["DRIVER_CPUS"]) + workers * float(size["WORKER_CPUS"])
    memory = gigabytes(size["DRIVER_MEMORY"]) + workers * gigabytes(size["WORKER_MEMORY"])
    grafana = 0.75 if name == "small" else 0  # the larger sizes have memory to spare
    # The third of each worker of large is rounded down.
    assert cpus == pytest.approx(int(size["VM_CPUS"]) - 1, abs=0.02)
    assert memory == pytest.approx(int(size["VM_MEMORY_GB"]) - 1 - grafana, abs=0.02)
    assert cpus <= int(size["VM_CPUS"]) - 1
    assert memory <= int(size["VM_MEMORY_GB"]) - 1


@pytest.mark.parametrize("name", SIZES)
def test_spark_fits_in_the_containers(name):
    size = read_size(name)
    single_node = size["WORKERS"] == "0"
    container = "DRIVER" if single_node else "WORKER"
    heap = gigabytes(size["WORKER_MAX_HEAP"]) + single_node * gigabytes(size["DRIVER_HEAP"])
    assert int(size["WORKER_CORES"]) <= float(size[f"{container}_CPUS"])
    # For what Java uses outside the heap, and for the process of the worker.
    assert gigabytes(size[f"{container}_MEMORY"]) - heap >= 0.9


def rows_name(experiment):
    return experiment.name.upper().replace("-", "_") + "_ROWS"


def load(experiment, size):
    medium = re.search(r"^ROWS = ([\d_]+)$", (experiment / "setup.py").read_text(), re.MULTILINE)[1]
    return int(read_size(size).get(rows_name(experiment), medium))


@pytest.mark.parametrize("experiment", EXPERIMENTS, ids=lambda path: path.name)
def test_the_load_grows_with_the_size(experiment):
    rows = [load(experiment, name) for name in SIZES]
    assert rows == sorted(set(rows))


@pytest.mark.parametrize("experiment", EXPERIMENTS, ids=lambda path: path.name)
def test_the_solution_has_the_load_of_each_size(experiment):
    rows = [f"{load(experiment, name):,}" for name in SIZES]
    assert f"| Rows | {' | '.join(rows)} |" in (experiment / "SOLUTION.md").read_text()


def test_the_load_is_written_once():
    names = {rows_name(experiment) for experiment in EXPERIMENTS}
    for size in SIZES:
        rows = {name for name in read_size(size) if name.endswith("_ROWS")}
        assert rows == (set() if size == "medium" else names), "The one for medium is in setup.py."


@pytest.mark.parametrize("name", SIZES)
@pytest.mark.parametrize("experiment", EXPERIMENTS, ids=lambda path: path.name)
def test_executors_fit_in_the_workers(experiment, name):
    size = read_size(name)
    for path in experiment.glob("*.conf"):
        for memory in re.findall(r"^spark\.executor\.memory=(.+)$", path.read_text(), re.MULTILINE):
            value = size[memory[2:-1]] if memory.startswith("${") else memory
            assert gigabytes(value) <= gigabytes(size["WORKER_MAX_HEAP"]), path.name
