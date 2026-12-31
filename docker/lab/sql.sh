#!/bin/bash
# Opens the spark-sql command line as a run of the monitoring. Called by `task sql`, inside the spark-driver container.
# Usage: sql.sh [options of spark-sql]
set -euo pipefail

source /opt/spark/lab/monitoring.sh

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

args=()
driver_java=''
executor_java='-Xlog:gc*:file=gc.log:time,uptime,level,tags' # as in submit.sh
add_monitoring "spark-sql/$(date +%Y%m%d-%H%M%S)"

echo "The Spark UI of this session is at http://localhost:9090, under Running Applications." >&2
echo "Spark also prints a link with port 4040, which only opens inside the container." >&2

# The output is not copied to executor-logs, as submit.sh does, because the prompt needs the terminal.
exec spark-sql \
  --name spark-sql \
  --conf "spark.driver.defaultJavaOptions=$driver_java" \
  --conf "spark.executor.defaultJavaOptions=$executor_java" \
  ${args[@]+"${args[@]}"} \
  "$@"
