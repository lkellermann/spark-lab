"""Tests of scripts/dependencies.py, with the files of this repository and without the network."""

import dependencies

AUTOMATIC, BY_HAND = dependencies.find()


def names(found, file):
    return {dependency.name for dependency in found if dependency.file == file}


def test_delta_lake_has_a_single_version():
    versions = {d.version for d in AUTOMATIC if d.name.startswith("delta-")}
    assert len(versions) == 1, "pom.xml and requirements.txt need the same version of Delta Lake."


def test_dependabot_updates_the_files_that_it_reads():
    assert {"delta-storage", "opentelemetry-javaagent"} <= names(AUTOMATIC, "docker/pom.xml")
    assert {"delta-spark", "numpy"} <= names(AUTOMATIC, "docker/requirements.txt")
    assert names(AUTOMATIC, "docker/Dockerfile") == {"cgr.dev/chainguard/wolfi-base"}
    assert names(AUTOMATIC, "docker/compose.yaml") == {"grafana/otel-lgtm"}
    assert "actions/checkout" in names(AUTOMATIC, ".github/workflows")
    assert "astral-sh/ruff-pre-commit" in names(AUTOMATIC, ".pre-commit-config.yaml")
    assert "pytest" in names(AUTOMATIC, "pyproject.toml")


def test_the_rest_is_updated_by_hand():
    # For Python and Maven, Dependabot updates the digest and not the version.
    assert {"spark", "eclipse-temurin", "python", "maven"} == names(BY_HAND, "docker/Dockerfile")
    assert names(BY_HAND, "docker/requirements.txt") == {"importlib_metadata"}
    assert names(BY_HAND, ".github/workflows") == {"task", "uv"}


def test_every_dependency_has_a_version():
    assert all(d.version not in ("", "?", None) for d in AUTOMATIC + BY_HAND)
    assert not any("${" in d.version for d in AUTOMATIC + BY_HAND)


def test_dockerfile():
    dockerfile = """
ARG TOOL=1.2.3
# FROM commented:1
FROM --platform=linux/amd64 registry.io/base:1.0 AS build
ADD https://example.com/v${TOOL}/tool-${TOOL}-bin.tgz https://example.com/plain.jar /tmp/
FROM build AS second
FROM untagged
FROM registry.io/pinned:2.0-slim@sha256:0123abcd AS third
FROM untagged-pinned@sha256:0123abcd
FROM scratch
"""
    assert dependencies.base_images(dockerfile) == [
        ("registry.io/base", "1.0"),
        ("untagged", "latest"),
        ("registry.io/pinned", "2.0-slim"),
        ("untagged-pinned", "latest"),
    ]
    assert dependencies.downloads(dockerfile) == [("tool", "1.2.3"), ("plain.jar", "?")]


def test_latest_without_network(monkeypatch):
    def fail(url):
        raise OSError(url)

    monkeypatch.setattr(dependencies, "get", fail)
    spark = next(d for d in BY_HAND if d.name == "spark")
    assert dependencies.latest(spark) == "unknown"
