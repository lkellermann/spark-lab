#!/bin/bash
# Runs one step of an experiment. Called by `task run`, inside the spark-driver container.
# Usage: submit.sh <experiment> <step>
set -euo pipefail

exp=$1
step=$2
dir=/opt/spark/experiments/$exp
ready=/opt/spark/data/$exp/.ready
work=/opt/spark/work # executor-logs/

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

  # The application has no id yet, so the driver logs start in a folder of the run.
  # run_step.py adds a link to the folder of the application, and otelcol.yaml reads both.
  local run logs
  run=$exp/$1/$(date +%Y%m%d-%H%M%S)
  logs=$work/running/$run
  mkdir -p "$logs/driver"

  # These are the default options so that experiments can still set extraJavaOptions.
  # Executors start in their own folder of executor-logs, where gc.log ends up.
  local driver_java="-Xlog:gc*:file=$logs/driver/gc.log:time,uptime,level,tags"
  local executor_java='-Xlog:gc*:file=gc.log:time,uptime,level,tags'
  if [ "${MONITORING:-}" = true ]; then
    local agent
    agent="-javaagent:/opt/otel/agent.jar -Dotel.javaagent.configuration-file=/opt/otel/agent.properties"
    # The counters of Spark, for tasks, spill and shuffle. otelcol.yaml picks the ones to keep.
    agent+=" -Dotel.instrumentation.dropwizard-metrics.enabled=true"
    args+=(--conf spark.plugins=TaskStats) # adds the numbers of the tasks, see plugin/TaskStats.java
    driver_java+=" $agent -Dotel.service.name=spark-driver"
    driver_java+=" -Dotel.resource.attributes=service.instance.id=$run,spark.run=$run,spark.process=driver"
    executor_java+=" $agent -Dotel.service.name=spark-executor"
    executor_java+=" -Dotel.resource.attributes=service.instance.id={{APP_ID}}/{{EXECUTOR_ID}}"
    executor_java+=",spark.run=$run,spark.process=executor-{{EXECUTOR_ID}},spark.app.id={{APP_ID}}"
  fi

  # Show stdout and stderr, and keep a copy of each. With -i, Ctrl+C does not stop the copies
  # before the driver has written its last lines.
  local status=0
  {
    RUN_LOGS=$logs spark-submit \
      --name "$exp / $1" \
      --conf "spark.driver.defaultJavaOptions=$driver_java" \
      --conf "spark.executor.defaultJavaOptions=$executor_java" \
      --packages "io.delta:delta-spark_${SCALA_VERSION}:${DELTA_SPARK_VERSION}" \
      ${args[@]+"${args[@]}"} \
      /opt/spark/lab/run_step.py "$dir/$1.py" 2>&1 >&3 | tee -i "$logs/driver/stderr" >&2
  } 3>&1 | tee -i "$logs/driver/stdout" || status=$?

  # Move them next to the logs of the executors, unless the driver failed before it had an application.
  if [ -L "$logs/app" ]; then
    local app
    app=$(readlink -f "$logs/app")
    rm "$logs/app"
    mkdir -p "$app"
    mv "$logs/driver" "$app/driver"
  else
    sleep 1 # it can be so short that the monitoring has not seen the files yet
    mv "$logs/driver" "$work/not-started-${run//\//-}"
  fi
  (cd "$work" && rmdir -p --ignore-fail-on-non-empty "running/$run")
  return $status
}

generate_data() {
  rm -f "$ready"
  HOLD='' submit setup
  mkdir -p "$(dirname "$ready")"
  touch "$ready"
}

# Every executor gets its own copy of the Delta jars. Keep the logs, drop the old copies.
find "$work" -name '*.jar' -mtime +0 -delete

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
