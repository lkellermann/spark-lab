#!/bin/bash
# Runs one step of an experiment. Called by `task run`, inside the spark-driver container.
# Usage: submit.sh <experiment> <step>
set -euo pipefail

exp=$1
step=$2
dir=/opt/spark/experiments/$exp
ready=/opt/spark/data/$exp/.ready
work=/opt/spark/work # executor-logs/

source /opt/spark/lab/monitoring.sh
source /opt/spark/lab/wait_for_turn.sh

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

# Hides what every run prints and nobody needs to read. The complete log is in executor-logs.
# With the trap, Ctrl+C does not stop it before the driver has written its last lines.
hide_noise() (
  trap '' INT
  exec awk '
    /^[0-9\/]+ [0-9:]+ INFO / || /^\[otel\.javaagent [^]]*\] \[[^]]*\] INFO / { next }
    /^WARNING: Using incubator modules: jdk\.incubator\.vector/ { next }
    /^OpenJDK 64-Bit Server VM warning: Sharing is only supported for boot loader classes/ { next }
    /^Using Spark.s default log4j profile/ { next }
    / WARN NativeCodeLoader: Unable to load native-hadoop library/ { next }
    / WARN SparkStringUtils: Truncated the string representation of a plan/ { next }
    / WARN io\.opentelemetry\.sdk\.resources\.ResourceBuilder - Removing entity association/ { next }
    # When an application ends, late messages can arrive after the part that reads them is gone. They are harmless.
    / WARN StandaloneSchedulerBackend.*: Skipping onDisconnected RemoveExecutor call because the scheduler is stopping/ { next }
    / ERROR TransportRequestHandler: Error while invoking RpcHandler#receive\(\) for one-way message/ { held = $0; next }
    held && /SparkException: Could not find AppClient/ { held = ""; hidden = 1; next }
    held { print held; held = "" }
    hidden && /^[ \t]+at / { next }
    { hidden = 0 }
    { print; fflush() }
    END { if (held) print held }
  '
)

# Prints the key=value lines of a .conf file, without the comments.
# It replaces names such as ${WORKER_MAX_HEAP} with their value for this size of the cluster, from docker/config.
settings() {
  [ -f "$1" ] || return 0
  awk -v file="${1#/opt/spark/}" '
    function fail(message) { print file ": " message > "/dev/stderr"; exit 1 }
    /^#/ || /^$/ { next }
    !/^[^ =]+=/ { fail("this line is not like key=value: " $0) }
    {
      while (match($0, /\$\{[A-Z_]+\}/)) {
        name = substr($0, RSTART + 2, RLENGTH - 3)
        if (!(name in ENVIRON)) fail("docker/config has no " name)
        $0 = substr($0, 1, RSTART - 1) ENVIRON[name] substr($0, RSTART + RLENGTH)
      }
      print
    }
  ' "$1"
}

submit() {
  # compute.conf applies to every step; <step>.conf overrides it.
  # These become --conf flags because --properties-file would replace spark-defaults.conf.
  local args=() conf setting
  conf=$(settings "$dir/compute.conf" && settings "$dir/$1.conf")
  while read -r setting; do
    if [ -n "$setting" ]; then args+=(--conf "$setting"); fi
  done <<< "$conf"

  # The number of cores, as Spark sets it by itself. But it counts the workers that it has found, and a step can start
  # before it finds them all. Then the same step would have another number of tasks in each run.
  local cores=$(((WORKERS > 0 ? WORKERS : 1) * SPARK_WORKER_CORES))
  args=(
    --conf "spark.default.parallelism=$((cores > 2 ? cores : 2))"
    --conf "spark.lab.rows=$rows"
    ${args[@]+"${args[@]}"}
  )

  # The application has no id yet, so the driver logs start in a folder of the run.
  # run_step.py adds a link to the folder of the application, and otelcol.yaml reads both.
  local run logs
  run=$exp/$1/$(date +%Y%m%d-%H%M%S)
  logs=$work/running/$run
  mkdir -p "$logs/driver"

  # These are the default options so that experiments can still set extraJavaOptions.
  # Executors start in their own folder of executor-logs, where gc.log ends up.
  local driver_java="$DRIVER_JAVA_OPTS -Xlog:gc*:file=$logs/driver/gc.log:time,uptime,level,tags"
  local executor_java='-Xlog:gc*:file=gc.log:time,uptime,level,tags'
  add_monitoring "$run"

  # Show stdout and the useful part of stderr, and keep a complete copy of each. With -i, Ctrl+C does not stop
  # the copies before the driver has written its last lines.
  echo "Starting $exp / $1 on $SIZE..."
  local status=0
  {
    RUN_LOGS=$logs spark-submit \
      --name "$exp / $1" \
      --conf "spark.driver.defaultJavaOptions=$driver_java" \
      --conf "spark.executor.defaultJavaOptions=$executor_java" \
      ${args[@]+"${args[@]}"} \
      /opt/spark/lab/run_step.py "$dir/$1.py" 2>&1 >&3 | tee -i "$logs/driver/stderr" | hide_noise >&2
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
  echo "Generating the data for $exp, with $rows rows..."
  rm -f "$ready"
  HOLD='' submit setup
  mkdir -p "$(dirname "$ready")"
  echo "$rows" > "$ready"
}

# The rows for this size of the cluster. The steps read them as spark.lab.rows.
rows=$(grep "^$SIZE=" "$dir/rows.conf" | cut -d= -f2) || {
  echo "experiments/$exp/rows.conf needs a line for this size, such as $SIZE=1_000_000" >&2
  exit 1
}
wait_for_turn "$exp / $step"

if [ "$step" = setup ]; then
  generate_data
  exit
fi

# Generate the data on the first run, or when setup.py or the number of rows changed since then, as with another size.
if [ -f "$dir/setup.py" ] && { [ ! "$ready" -nt "$dir/setup.py" ] || [ "$(< "$ready")" != "$rows" ]; }; then
  generate_data
fi

submit "$step"
