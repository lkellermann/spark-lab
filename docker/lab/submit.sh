#!/bin/bash
# Runs one step of an experiment. Called by `task run`, inside the spark-driver container.
# Usage: submit.sh <experiment> <step>
set -euo pipefail

exp=$1
step=$2
dir=/opt/spark/experiments/$exp
ready=/opt/spark/data/$exp/.ready

if [ ! -f "$dir/$step.py" ]; then
  echo "Not found: experiments/$exp/$step.py" >&2
  if [ -d "$dir" ]; then
    echo "Steps in $exp:" >&2
    for f in "$dir"/*.py; do echo "  $(basename "$f" .py)" >&2; done
  else
    echo "Run 'task list' to see the experiments." >&2
  fi
  exit 1
fi

submit() {
  # compute.conf applies to every step; <step>.conf overrides it.
  # These become --conf flags because --properties-file would replace spark-defaults.conf.
  local args=() key value
  for file in "$dir/compute.conf" "$dir/$1.conf"; do
    [ -f "$file" ] || continue
    while read -r key value || [ -n "$key" ]; do
      if [ -z "$key" ] || [[ $key == \#* ]]; then continue; fi
      args+=(--conf "$key=$value")
    done < "$file"
  done

  spark-submit \
    --name "$exp / $1" \
    --packages "io.delta:delta-spark_${SCALA_VERSION}:${DELTA_SPARK_VERSION}" \
    ${args[@]+"${args[@]}"} \
    /opt/spark/lab/run_step.py "$dir/$1.py"
}

generate_data() {
  rm -f "$ready"
  HOLD='' submit setup
  mkdir -p "$(dirname "$ready")"
  touch "$ready"
}

if [ "$step" = setup ]; then
  generate_data
  exit
fi

# Generate the data on the first run, or when setup.py changed since then.
if [ -f "$dir/setup.py" ] && [ ! "$ready" -nt "$dir/setup.py" ]; then
  echo "Generating the data for $exp..."
  generate_data
fi

submit "$step"
