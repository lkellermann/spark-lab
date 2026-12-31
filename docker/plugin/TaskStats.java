import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import com.codahale.metrics.Counter;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.spark.SparkContext;
import org.apache.spark.Success$;
import org.apache.spark.TaskCommitDenied;
import org.apache.spark.TaskEndReason;
import org.apache.spark.TaskKilled;
import org.apache.spark.api.plugin.DriverPlugin;
import org.apache.spark.api.plugin.ExecutorPlugin;
import org.apache.spark.api.plugin.PluginContext;
import org.apache.spark.api.plugin.SparkPlugin;
import org.apache.spark.executor.TaskMetrics;
import org.apache.spark.scheduler.SparkListener;
import org.apache.spark.scheduler.SparkListenerTaskEnd;

/**
 * Task numbers of the Spark UI for the monitoring, updated when each task ends. monitoring.sh turns it on.
 * Spark also counts succeeded and failed tasks (spark.metrics.appStatusSource.enabled), but only when a job ends,
 * and it has no metric for the size of single tasks.
 */
public class TaskStats extends SparkListener implements SparkPlugin, DriverPlugin {
  private Counter succeeded;
  private Counter failed;
  // Milliseconds of all tasks together. GC time divided by duration is the one in the Executors tab.
  private Counter duration;
  private Counter gcTime;
  // Bytes of the largest task, as in the Max column of a stage.
  private Counter maxInput;
  private Counter maxOutput;
  private Counter maxShuffleRead;
  private Counter maxShuffleWrite;
  // One line for each task that succeeded, for the distribution of time and size.
  private Logger tasks;
  private long lastTime;
  private final Map<String, String> containers = new HashMap<>();

  @Override
  public Map<String, String> init(SparkContext spark, PluginContext context) {
    succeeded = context.metricRegistry().counter("succeeded");
    failed = context.metricRegistry().counter("failed");
    duration = context.metricRegistry().counter("duration");
    gcTime = context.metricRegistry().counter("gcTime");
    maxInput = context.metricRegistry().counter("maxInput");
    maxOutput = context.metricRegistry().counter("maxOutput");
    maxShuffleRead = context.metricRegistry().counter("maxShuffleRead");
    maxShuffleWrite = context.metricRegistry().counter("maxShuffleWrite");

    // With its own level and no appender, setLogLevel does not stop these lines and the terminal does not show them.
    // The Java agent still sends them.
    LoggerContext logging = (LoggerContext) LogManager.getContext(false);
    logging.getConfiguration().addLogger("TaskStats", new LoggerConfig("TaskStats", Level.INFO, false));
    logging.updateLoggers();
    tasks = logging.getLogger("TaskStats");

    spark.addSparkListener(this);
    return Collections.emptyMap();
  }

  @Override
  public void onTaskEnd(SparkListenerTaskEnd task) {
    TaskEndReason reason = task.reason();
    TaskMetrics metrics = task.taskMetrics(); // null when the executor was lost
    duration.inc(task.taskInfo().duration());
    if (metrics != null) {
      gcTime.inc(metrics.jvmGCTime());
    }
    if (reason == Success$.MODULE$) {
      succeeded.inc();
      if (metrics != null) {
        raise(maxInput, metrics.inputMetrics().bytesRead());
        raise(maxOutput, metrics.outputMetrics().bytesWritten());
        raise(maxShuffleRead, metrics.shuffleReadMetrics().totalBytesRead());
        raise(maxShuffleWrite, metrics.shuffleWriteMetrics().bytesWritten());
        // Grafana shows only one of the tasks that end in the same millisecond.
        lastTime = Math.max(lastTime + 1, task.taskInfo().finishTime());
        tasks.info("time={} stage={} container={} duration={} size={}", lastTime, task.stageId(),
            containers.computeIfAbsent(task.taskInfo().host(), TaskStats::container), metrics.executorRunTime(),
            metrics.inputMetrics().bytesRead() + metrics.shuffleReadMetrics().totalBytesRead());
      }
    } else if (!(reason instanceof TaskKilled || reason instanceof TaskCommitDenied)) {
      failed.inc(); // the Spark UI does not count the other two as failed either
    }
  }

  /** Counters, because Spark removes gauges when it stops, before their last value is sent. */
  private static void raise(Counter max, long value) {
    max.inc(Math.max(0, value - max.getCount()));
  }

  /** Workers register with their address. Docker knows the name, as in spark-lab-spark-worker-1.spark-lab_default. */
  private static String container(String host) {
    try {
      return InetAddress.getByName(host).getCanonicalHostName().replaceFirst("[.]spark-lab_default$", "");
    } catch (UnknownHostException e) {
      return host;
    }
  }

  @Override
  public DriverPlugin driverPlugin() {
    return this;
  }

  @Override
  public ExecutorPlugin executorPlugin() {
    return null; // nothing to do there
  }
}
