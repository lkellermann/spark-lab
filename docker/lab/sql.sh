#!/bin/bash
# Opens the spark-sql command line as a run of the monitoring. Called by `task sql`, inside the spark-driver container.
# Usage: sql.sh [query] [options of spark-sql]
set -euo pipefail

source /opt/spark/lab/monitoring.sh
source /opt/spark/lab/wait_for_turn.sh

# Only one session can use the list of tables. Without this check, a second one fails after many stack traces.
# Closing the terminal does not end a session, and it would keep all the cores of the cluster.
# The lock lasts as long as the process, because spark-sql replaces this script.
session=/tmp/spark-sql.pid
exec 9<> "$session"
if ! flock -n 9; then
  echo "Another SQL session is open, maybe in a terminal that you closed. Only one can be open at a time." >&2
  answer=''
  if [ -t 0 ]; then read -rp "Stop it and open a new one? [y/N] " answer || true; fi
  [[ $answer == [yY]* ]] || exit 1
  kill "$(< "$session")"
  flock 9 # wait until it ends
fi
echo $$ > "$session"
wait_for_turn spark-sql >&2

# Without -e, spark-sql would ignore the query and open the prompt.
if [[ $# -gt 0 && $1 != -* ]]; then set -- -e "$@"; fi

args=()
# Hides the lines that every session prints, and that say nothing about it. It does so in the settings of each program,
# because the prompt needs the terminal: with a filter in between, it could appear before the end of the output.
driver_java="$DRIVER_JAVA_OPTS -Dlog4j2.configurationFile=file:/opt/spark/lab/log4j2-sql.properties"
executor_java='-Xlog:gc*:file=gc.log:time,uptime,level,tags' # as in submit.sh
add_monitoring "spark-sql/$(date +%Y%m%d-%H%M%S)"
if [ "${MONITORING:-}" = true ]; then
  level=-Dio.opentelemetry.javaagent.slf4j.simpleLogger.log.io.opentelemetry
  driver_java+=" $level.javaagent.tooling.VersionLogger=warn"
  driver_java+=" $level.sdk.resources.ResourceBuilder=error"
  driver_java+=" $level.javaagent.instrumentation.dropwizardmetrics.v4_0.DropwizardMetricsAdapter=error"
  driver_java+=" -Xshare:off" # Java cannot share most classes when there is an agent, and warns about it
fi

echo "The Spark UI of this session is at http://localhost:9090, under Running Applications." >&2
echo "Spark also prints a link with port 4040, which only opens inside the container." >&2

# The output is not copied to executor-logs, as submit.sh does, because the prompt needs the terminal.
exec spark-sql \
  --name spark-sql \
  --conf "spark.driver.defaultJavaOptions=$driver_java" \
  --conf "spark.executor.defaultJavaOptions=$executor_java" \
  ${args[@]+"${args[@]}"} \
  "$@"
