# Security

## Report a vulnerability

Use [Report a vulnerability](https://github.com/lkellermann/spark-lab/security/advisories/new), which only the maintainer can see. Please do not open a public issue for it: others could use the problem before there is a fix.

Only the latest version gets fixes.

## What to expect from the lab

The lab is made to run on your own machine, with data that it generates. Do not use it as a base for production, or open it to a network:

- **No login:** Spark accepts jobs from anyone who can reach it. That is why its ports, and the one of Grafana, only listen on `127.0.0.1`.
- **Root:** the processes in the containers run as root.
- **Docker socket:** the monitoring container can control Docker. To run without it, use `task up MONITORING=false`.

## Known vulnerabilities

Scanners find many in the image. Most are in the jars that come with Spark, and only a new version of Spark fixes them. What we do about them:

- **Each pull request and each version** is scanned with [Grype](https://github.com/anchore/grype). A critical vulnerability with a fix stops it, unless [.grype.yaml](.grype.yaml) says why it does not affect the lab.
- **Every Monday,** the published image is scanned again. If its Linux packages or Java have a fix for a high or critical vulnerability, it is time for another version.
- **Each release** has a list of the packages of its image (SBOM), one for Intel/AMD and one for ARM. To scan it without downloading the image, use `grype sbom:sbom-amd64.spdx.json`.

You do not need to report the ones that a scanner finds, unless you know how one of them affects the lab.
