#!/bin/bash
# Keeps the container of the driver running. Each `task run` starts a driver in it, and ends it when the step ends.
# On a single node, which has no other workers, this container is also the worker.
set -euo pipefail

if [ "$WORKERS" = 0 ]; then
  exec start-worker.sh spark://spark-master:7077
fi
exec sleep infinity
