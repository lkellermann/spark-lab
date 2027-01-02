# shellcheck shell=bash
# Lets one application run at a time. Used by submit.sh and sql.sh.

# The container of the driver only has memory for one. With a second driver, Linux would stop one of them.
# This waits until the other application ends, and says once which one it is. The turn lasts as long as the process.
# Usage: wait_for_turn <name of this application>
wait_for_turn() {
  local turn=/tmp/application name
  exec 8<> "$turn"
  if ! flock -n 8; then
    name=$(< "$turn")
    echo "Waiting for $name, which is using the cluster. This one starts when it ends."
    if [ "$name" = spark-sql ]; then
      echo "To leave a SQL session, type exit; in its terminal."
      echo "If you closed that terminal, 'task sql' offers to stop the session."
    else
      echo "If it ran with HOLD=true, press Enter in its terminal."
    fi
    flock 8
  fi
  echo "$1" > "$turn"
}
