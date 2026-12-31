# shellcheck shell=bash
# Connects a Spark application to the monitoring. Used by submit.sh and sql.sh.

# Adds its options to three variables of the caller: args, driver_java and executor_java.
# Does nothing with MONITORING=false.
# Usage: add_monitoring <run>, the name to show in the dashboard
add_monitoring() {
  [ "${MONITORING:-}" = true ] || return 0

  local run=$1 agent
  agent="-javaagent:/opt/otel/agent.jar -Dotel.javaagent.configuration-file=/opt/otel/agent.properties"
  # The counters of Spark, for tasks, spill and shuffle. otelcol.yaml picks the ones to keep.
  agent+=" -Dotel.instrumentation.dropwizard-metrics.enabled=true"
  args+=(--conf spark.plugins=TaskStats) # adds the numbers of the tasks, see plugin/TaskStats.java
  driver_java+=" $agent -Dotel.service.name=spark-driver"
  driver_java+=" -Dotel.resource.attributes=service.instance.id=$run,spark.run=$run,spark.process=driver"
  executor_java+=" $agent -Dotel.service.name=spark-executor"
  executor_java+=" -Dotel.resource.attributes=service.instance.id={{APP_ID}}/{{EXECUTOR_ID}}"
  executor_java+=",spark.run=$run,spark.process=executor-{{EXECUTOR_ID}},spark.app.id={{APP_ID}}"
}
