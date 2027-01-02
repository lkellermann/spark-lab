"""Tests of the sizes of the cluster, in docker/config, and of the rows of each experiment."""

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).parent.parent
SIZES = ["xsmall", "small", "medium", "large"]
EXPERIMENTS = sorted(path.parent for path in ROOT.glob("experiments/[!_]*/setup.py"))


def read(path):
    lines = path.read_text().splitlines()
    return dict(line.split("=", 1) for line in lines if line and not line.startswith("#"))


def read_size(name):
    return read(ROOT / f"docker/config/{name}.env")


def gigabytes(value):
    return float(value[:-1]) / {"g": 1, "m": 1024}[value[-1]] if value != "0" else 0


def test_every_file_is_a_known_size():
    assert sorted(path.stem for path in ROOT.glob("docker/config/*.env")) == sorted(SIZES)
    settings = [read_size(name).keys() for name in SIZES]
    assert all(keys == settings[0] for keys in settings), "A setting is missing in a size."


@pytest.mark.parametrize("name", SIZES)
def test_cpu_and_memory_stay_for_the_virtual_machine(name):
    size = read_size(name)
    workers = int(size["WORKERS"])
    cpus = float(size["DRIVER_CPUS"]) + workers * float(size["WORKER_CPUS"])
    memory = gigabytes(size["DRIVER_MEMORY"]) + workers * gigabytes(size["WORKER_MEMORY"])
    free_cpus = 0.25 if name == "xsmall" else 1  # one of two would be too much
    grafana = 0.75 if name == "small" else 0  # the others have memory to spare
    # The third of each worker of large is rounded down.
    assert cpus == pytest.approx(int(size["VM_CPUS"]) - free_cpus, abs=0.02)
    assert memory == pytest.approx(int(size["VM_MEMORY_GB"]) - 1 - grafana, abs=0.02)
    assert cpus <= int(size["VM_CPUS"]) - free_cpus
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


def limits(cpus, memory):
    unit = {"g": "GB", "m": "MB"}[memory[-1]]
    return f"{cpus} CPU{'s' if float(cpus) > 1 else ''}, {memory[:-1]} {unit}"


def driver(size):
    return limits(size["DRIVER_CPUS"], size["DRIVER_MEMORY"])


def workers(size):
    if size["WORKERS"] == "0":
        return "None"
    each = limits(size["WORKER_CPUS"], size["WORKER_MEMORY"]).replace(", ", " and ")
    return f"{size['WORKERS']}, with {each} each"


def same_on_every_size(service):
    compose = (ROOT / "docker/compose.yaml").read_text()
    definition = compose.split(f"\n  {service}:\n")[1]
    return limits(*re.search(r"cpus: (\S+)\n +memory: (\S+)", definition).groups())


def grafana(size):
    return same_on_every_size("monitoring") if size["MONITORING"] == "true" else "Off"


@pytest.mark.parametrize(
    ("container", "describe"),
    [
        ("Driver", driver),
        ("Workers", workers),
        ("Spark Master", lambda _: same_on_every_size("spark-master")),
        ("History Server", lambda _: same_on_every_size("spark-history-server")),
        ("Grafana", grafana),
    ],
)
def test_the_reference_has_the_limits_of_each_container(container, describe):
    row = " | ".join(describe(read_size(name)) for name in SIZES)
    assert f"| {container} | {row} |" in (ROOT / "experiments/README.md").read_text()


@pytest.mark.parametrize("experiment", EXPERIMENTS, ids=lambda path: path.name)
def test_the_rows_grow_with_the_size(experiment):
    rows = read(experiment / "rows.conf")
    assert list(rows) == SIZES
    numbers = [int(number) for number in rows.values()]
    assert numbers == sorted(set(numbers))


@pytest.mark.parametrize("experiment", EXPERIMENTS, ids=lambda path: path.name)
def test_the_solution_has_the_rows_of_each_size(experiment):
    rows = [f"{int(number):,}" for number in read(experiment / "rows.conf").values()]
    assert f"| Rows | {' | '.join(rows)} |" in (experiment / "SOLUTION.md").read_text()


@pytest.mark.parametrize("name", SIZES)
@pytest.mark.parametrize("experiment", EXPERIMENTS, ids=lambda path: path.name)
def test_executors_fit_in_the_workers(experiment, name):
    size = read_size(name)
    for path in experiment.glob("*.conf"):
        for memory in re.findall(r"^spark\.executor\.memory=(.+)$", path.read_text(), re.MULTILINE):
            value = size[memory[2:-1]] if memory.startswith("${") else memory
            assert gigabytes(value) <= gigabytes(size["WORKER_MAX_HEAP"]), path.name
