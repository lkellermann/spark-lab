#!/usr/bin/env bash
# Starts only what the dashboard needs, to use less memory. The script of the image also starts Tempo, for traces,
# Pyroscope, for profiles, and Grafana starts a process for most of the data sources that come with it.
set -euo pipefail

cd /otel-lgtm
export GF_PATHS_BUNDLED_PLUGINS=/tmp/data-sources
mkdir -p "$GF_PATHS_BUNDLED_PLUGINS"
ln -sf "$PWD"/grafana/data/plugins-bundled/{loki,prometheus} "$GF_PATHS_BUNDLED_PLUGINS"

trap 'kill $(jobs -p); wait; exit 0' TERM INT
for program in grafana loki prometheus otelcol; do
  "./run-$program.sh" &
done

# When one of them stops, stop the container, so that the problem shows.
wait -n || true
echo "One of the programs stopped. To see its messages, add ENABLE_LOGS_ALL: true to docker/compose.yaml."
exit 1
