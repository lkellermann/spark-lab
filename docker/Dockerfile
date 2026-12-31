# What both the build and the image need.
FROM python:3.13.0-alpine3.20 AS base

ENV SPARK_VERSION=3.5.7
ENV SPARK_HOME="/opt/spark"
ENV SCALA_VERSION=2.13
ENV DELTA_SPARK_VERSION=3.3.2

ENV PATH="/opt/spark/sbin:/opt/spark/bin:${PATH}"
ENV SPARK_MASTER_HOST=spark-master
ENV SPARK_MASTER_PORT=7077
ENV SPARK_NO_DAEMONIZE=true
ENV PYSPARK_PYTHON=python3
ENV PYTHONPATH=$SPARK_HOME/python:$SPARK_HOME/python/lib/py4j-0.10.9.7-src.zip

# The JDK and not only the JRE: the build needs javac, and jmap and jstack help to look into a running JVM.
# The jmods are only for building other Java runtimes with jlink.
RUN mkdir -p ${SPARK_HOME} && apk update --no-cache && apk upgrade --no-cache \
    && apk add --no-cache \
        bash \
        curl \
        openjdk11-jdk \
    && rm -r /usr/lib/jvm/java-11-openjdk/jmods

WORKDIR ${SPARK_HOME}


# Only what the last stage copies from here ends up in the image.
FROM base AS build

ADD https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3-scala${SCALA_VERSION}.tgz /tmp/spark.tgz

# Without SparkR, the samples and their data, the Python docs, and the shuffle service for YARN clusters.
RUN tar xzf /tmp/spark.tgz --directory ${SPARK_HOME} --strip-components 1 \
    && rm -r R examples data python/docs yarn \
    && chmod u+x ${SPARK_HOME}/sbin/* \
    && chmod u+x ${SPARK_HOME}/bin/*

COPY ./plugin/TaskStats.java /tmp/task-stats/
RUN javac -cp "${SPARK_HOME}/jars/*" -d /tmp/task-stats/classes /tmp/task-stats/TaskStats.java \
    && jar cf /tmp/task-stats.jar -C /tmp/task-stats/classes .


FROM base AS spark-base

COPY --from=build ${SPARK_HOME} ${SPARK_HOME}

# Delta Lake: the jars and its Python package. The package depends on pyspark, which is Spark once more.
# With --no-deps, the pyspark that comes with Spark is the only one.
ADD --chmod=644 --checksum=sha256:435bd201b5ea6b406efaa10e815d2744e4b438128aa83c10e4b8b553f4f0ff3e \
    https://repo1.maven.org/maven2/io/delta/delta-spark_${SCALA_VERSION}/${DELTA_SPARK_VERSION}/delta-spark_${SCALA_VERSION}-${DELTA_SPARK_VERSION}.jar \
    ${SPARK_HOME}/jars/
ADD --chmod=644 --checksum=sha256:c096975a2ca97ccc9b4005aa5cce16c9ac3903139d340da6665b66ace67d7c36 \
    https://repo1.maven.org/maven2/io/delta/delta-storage/${DELTA_SPARK_VERSION}/delta-storage-${DELTA_SPARK_VERSION}.jar \
    ${SPARK_HOME}/jars/
# NumPy and setuptools are for pyspark.ml. Spark 3.5 asks for numpy<2, but Python 3.13 needs 2.1 or later, so this is
# the closest one. setuptools has the distutils module, which Python removed in 3.12.
# PYTHONDONTWRITEBYTECODE is for pip, which would leave its own compiled files behind.
RUN export PYTHONDONTWRITEBYTECODE=1 \
    && pip3 install --no-cache-dir importlib_metadata numpy==2.1.3 setuptools==80.9.0 \
    && pip3 install --no-cache-dir --no-deps delta-spark==${DELTA_SPARK_VERSION}

COPY --chmod=777 ./spark-defaults.conf ./conf/spark-defaults.conf
COPY --chmod=777 ./entrypoint.sh ./entrypoint.sh

# Does nothing until a JVM starts with -javaagent, see lab/submit.sh.
ADD --chmod=755 --checksum=sha256:da44154cea128257779c8a782b9651fd7c0c6aa177cd3810f9a867ac8509555d \
    https://github.com/open-telemetry/opentelemetry-java-instrumentation/releases/download/v2.34.0/opentelemetry-javaagent.jar \
    /opt/otel/agent.jar
COPY --chmod=755 ./otel-agent.properties /opt/otel/agent.properties

# Does nothing until spark.plugins names it, also in lab/submit.sh.
COPY --from=build /tmp/task-stats.jar ${SPARK_HOME}/jars/

ENTRYPOINT [ "./entrypoint.sh" ]