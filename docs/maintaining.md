# Maintaining Spark Lab

*[Leia em português](maintaining.pt-br.md)*

How to update what the lab depends on, and how to publish a version. To propose a change, see [CONTRIBUTING.md](../CONTRIBUTING.md).

## Update the dependencies

Every week, [Dependabot](../.github/dependabot.yml) opens pull requests with the new versions, and the CI runs every experiment with the ones that the cluster uses. It only reads some files, so a link in the Dockerfile would be left out. Add a jar to [pom.xml](../docker/pom.xml), and a Python package to [requirements.txt](../docker/requirements.txt), with its hashes.

The images that only prepare files in the [Dockerfile](../docker/Dockerfile) have a digest, such as `python:3.13-slim@sha256:...`, so nobody can change what they contain. Once a month, Dependabot updates the digests, but not the versions.

- **To use another version of one,** change its tag and its digest together, because Docker ignores the tag. To see the digest, use `docker buildx imagetools inspect python:3.13-slim`.
- **The image of Java has no digest,** because its Java goes into our image. This way, each build gets the latest security fixes.

`task deps` lists the ones to update by hand first, with the latest version of Spark, Task and uv. For another version of Spark, change these together:

- **In the [Dockerfile](../docker/Dockerfile):** `SPARK_VERSION`, the checksum of the download, and the version of Py4J in `PYTHONPATH`.
- **In [pom.xml](../docker/pom.xml):** the name of the `delta-spark` jar, which has the version of Spark that it is made for. If there is no jar for it yet, wait for the next Delta Lake.

## Publish a version

The lab has its own versions, such as `v1.1.0`. The git tags are their only source, so there is no file to change. Each version starts as a candidate, to try before the release. You need uv and the [GitHub CLI](https://cli.github.com/).

1. Publish a candidate, such as `v1.1.0-rc.1`, with `task release:rc`.
2. Download the latest candidate, with the command in the [README](../README.md#other-ways-to-get-the-lab), to a folder of its own. In that folder, start it with `task up VERSION=1.1.0-rc.1`, and try it.
3. Release the latest candidate, as `v1.1.0`, with `task release:promote`.

- **`task release:rc`** creates the tag on your current commit, which has to be on `main` on GitHub. GitHub then builds and tests the image for Intel/AMD and ARM, publishes it, and creates a pre-release. Without `VERSION`, `task up` never downloads a candidate.
- **`task release:promote`** releases the same image, without building it again. From then on, `task up` downloads it. To release another candidate, use `RC_TAG=v1.1.0-rc.1`.

Each release has three files: `spark-lab.tar.gz`, the code that the README downloads, and `sbom-amd64.spdx.json` and `sbom-arm64.spdx.json`, which list the packages of the image. After publishing a release, candidates included, nobody can change its files or move its tag. If you delete it, its number cannot be used again.

The number comes from what changed since the last release:

| Change | Next version |
|---|---|
| A commit with `!`, such as `feat!: ...` | Major, `v2.0.0` |
| A `feat` commit, or another version of Spark or Delta Lake | Minor, `v1.1.0` |
| Anything else | Patch, `v1.0.1` |

- **To raise it,** use `BUMP`, such as `task release:rc BUMP=major`. It never lowers the number, and the next candidates keep it.
- **If a file in `.github/workflows` changes on `main` after a candidate,** GitHub does not let it be promoted. Create another candidate.
- **If the image scan fails on a Monday,** the published image is missing a security fix. Publish another version, even if nothing else changed.
