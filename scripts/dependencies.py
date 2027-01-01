"""Lists what the lab depends on, and what updates each one. `task deps` runs it.

Dependabot updates the files that .github/dependabot.yml names, except what it ignores there. The
rest is updated by hand, so this also looks for the latest version of the ones in LATEST. It only
needs Python.

The base images have no exact version. Each build gets the latest Java with its tag. The others have
a digest, and for Python and Maven, Dependabot updates only that: another version is by hand.
"""

import json
import re
import tomllib
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import NamedTuple
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[1]


class Dependency(NamedTuple):
    file: str
    name: str
    version: str


def normalize(name):
    return name.lower().replace("_", "-")


def expand(text, values):
    return re.sub(r"\$\{([\w.]+)\}", lambda match: values.get(match[1], match[0]), text)


def jars(pom):
    properties = dict(re.findall(r"<([\w.]+)>([^<]+)</\1>", pom))
    # Not the name and version of the file itself, which come before.
    _, _, declared = pom.partition("<dependencies>")
    found = re.findall(r"<artifactId>(.+)</artifactId>\s*<version>(.+)</version>", declared)
    return [(name, expand(version, properties)) for name, version in found]


def requirements(text):
    return re.findall(r"^([\w.-]+)==([^\s;]+)", text, re.MULTILINE)


def instructions(dockerfile):
    """Returns the Dockerfile without its comments, and with the values of its global arguments."""
    text = re.sub(r"^\s*#.*\n", "", dockerfile, flags=re.MULTILINE)
    return expand(text, dict(re.findall(r"^ARG (\w+)=(\S+)", text, re.MULTILINE)))


def base_images(dockerfile):
    """Returns the tags, without the digests that come after some of them."""
    stages = {"scratch"}
    found = []
    pattern = re.compile(r"^FROM (?:--\S+ )*(\S+)(?: AS (\S+))?", re.MULTILINE)
    for image, stage in pattern.findall(instructions(dockerfile)):
        if image not in stages:
            name, _, tag = image.partition("@")[0].partition(":")
            found.append((name, tag or "latest"))
        stages.add(stage)
    return found


def downloads(dockerfile):
    """Returns the files that it gets from a link, such as spark-4.3.0-bin-hadoop3.tgz."""
    found = []
    for url in re.findall(r"https?://\S+", instructions(dockerfile)):
        file = url.rsplit("/", 1)[1]
        match = re.match(r"(.+?)[-_]v?(\d+(?:\.\d+)+)", file)
        found.append(match.groups() if match else (file, "?"))
    return found


def service_images(compose):
    """Not the image of the lab, whose name is a variable."""
    return re.findall(r"^\s+image: ([\w./-]+):(\S+)", compose, re.MULTILINE)


def actions(workflow):
    """They are pinned to a commit, and their version is in a comment."""
    found = re.findall(r"uses: ([^@\s]+)@(\S+)(?: # (\S+))?", workflow)
    return [(name, tag or commit) for name, commit, tag in found]


def tools(workflow):
    """Returns what the setup actions install. For example, setup-uv installs uv."""
    pattern = r"uses: [^/\s]+/setup-([\w-]+)@.*\n\s+with:\n\s+version: (\S+)"
    return re.findall(pattern, workflow)


def hooks(pre_commit):
    found = re.findall(r"repo: https://\S+?/(\S+)\s+rev: (\S+)(?: # frozen: (\S+))?", pre_commit)
    return [(name, tag or commit) for name, commit, tag in found]


def python_tools(pyproject, lock):
    """Returns the packages that pyproject.toml names, with the versions of uv.lock."""
    versions = {
        package["name"]: package.get("version") for package in tomllib.loads(lock)["package"]
    }
    groups = tomllib.loads(pyproject)["dependency-groups"].values()
    names = [re.match(r"[\w.-]+", line)[0] for group in groups for line in group]
    return [(name, versions[normalize(name)]) for name in names]


WORKFLOWS = ".github/workflows"

# What to look for, in which files, and the ecosystem and folder of dependabot.yml that updates it.
# Dependabot cannot update the ones without an ecosystem.
SOURCES = [
    (downloads, ["docker/Dockerfile"], None),
    (base_images, ["docker/Dockerfile"], ("docker", "/docker")),
    (jars, ["docker/pom.xml"], ("maven", "/docker")),
    (requirements, ["docker/requirements.txt"], ("pip", "/docker")),
    (service_images, ["docker/compose.yaml"], ("docker-compose", "/docker")),
    (tools, [WORKFLOWS], None),
    (actions, [WORKFLOWS], ("github-actions", "/")),
    (hooks, [".pre-commit-config.yaml"], ("pre-commit", "/")),
    (python_tools, ["pyproject.toml", "uv.lock"], ("uv", "/")),
]


def read(root, file):
    path = root / file
    files = sorted(path.glob("*.y*ml")) if path.is_dir() else [path]
    return "\n".join(file.read_text() for file in files)


def find(root=ROOT):
    """Returns the ones that Dependabot updates, and the ones that are updated by hand."""
    config = read(root, ".github/dependabot.yml")
    updated = re.findall(r"package-ecosystem: (\S+)\s+directory: (\S+)", config)
    ignored = {normalize(name) for name in re.findall(r"dependency-name: (\S+)", config)}
    automatic, by_hand = [], []
    for look_for, files, ecosystem in SOURCES:
        # Without repeating an action that many workflows use.
        for name, version in dict.fromkeys(look_for(*(read(root, file) for file in files))):
            covered = ecosystem in updated and normalize(name) not in ignored
            (automatic if covered else by_hand).append(Dependency(files[0], name, version))
    return automatic, by_hand


def get(url):
    with urlopen(url, timeout=5) as response:  # noqa: S310 - only the links below
        return response.read().decode()


def latest_spark():
    """Without the previews, such as 4.2.0-preview4."""
    spark = "https://repo1.maven.org/maven2/org/apache/spark/spark-core_2.13"
    metadata = get(f"{spark}/maven-metadata.xml")
    versions = re.findall(r"<version>(\d+)\.(\d+)\.(\d+)</version>", metadata)
    return ".".join(map(str, max(tuple(map(int, version)) for version in versions)))


def latest_task():
    release = json.loads(get("https://api.github.com/repos/go-task/task/releases/latest"))
    return release["tag_name"].removeprefix("v")


def latest_uv():
    return json.loads(get("https://pypi.org/pypi/uv/json"))["info"]["version"]


LATEST = {"spark": latest_spark, "task": latest_task, "uv": latest_uv}


def latest(dependency):
    if dependency.name not in LATEST:
        return ""
    try:
        return LATEST[dependency.name]()
    except (OSError, ValueError, KeyError):
        return "unknown"


def table(rows):
    widths = [max(map(len, column)) for column in zip(*rows, strict=True)]
    for row in rows:
        print("  ".join(map(str.ljust, row, widths)).rstrip())


def main():
    automatic, by_hand = find()
    with ThreadPoolExecutor() as pool:
        newest = list(pool.map(latest, by_hand))
    table(
        [
            ("UPDATED BY HAND", "VERSION", "LATEST", "FILE"),
            *((d.name, d.version, new, d.file) for d, new in zip(by_hand, newest, strict=True)),
        ]
    )
    print()
    table(
        [
            ("UPDATED BY DEPENDABOT", "VERSION", "FILE"),
            *((d.name, d.version, d.file) for d in automatic),
        ]
    )


if __name__ == "__main__":
    main()
