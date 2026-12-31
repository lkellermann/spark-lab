# The last stage is the image: Java, Python and Spark on a few packages of Wolfi, a small Linux made for containers that
# keeps known vulnerabilities low. It has no package manager. The other stages only prepare what it copies.
ARG SPARK_VERSION=4.3.0
ARG SCALA_VERSION=2.13
ARG DELTA_VERSION=4.5.0


FROM eclipse-temurin:21-jdk AS build

ARG SPARK_VERSION

# The modules of the JRE that a server can use, and jdk.jcmd, because jmap and jstack help to look into a running JVM.
RUN jlink --output /java --strip-debug --no-header-files --no-man-pages --generate-cds-archive --add-modules \
java.se,jdk.charsets,jdk.crypto.cryptoki,jdk.crypto.ec,jdk.httpserver,jdk.incubator.vector,jdk.jcmd,jdk.jdwp.agent,\
jdk.jfr,jdk.localedata,jdk.management,jdk.management.agent,jdk.naming.dns,jdk.net,jdk.nio.mapmode,jdk.security.auth,\
jdk.security.jgss,jdk.unsupported,jdk.zipfs

ADD --checksum=sha256:48f4eb55fe42758b3aff52c027b310479c7afe96205eddff3869cd951fa02505 \
    https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz /tmp/spark.tgz

# Without SparkR, the samples and their data, the docs and tests of PySpark, the shuffle service for YARN clusters,
# and the Scala shell of Spark Connect. The jars of Hive stay, because the spark-sql command needs them.
RUN mkdir /opt/spark && cd /opt/spark \
    && tar xzf /tmp/spark.tgz --no-same-owner --strip-components 1 \
    && rm -r R examples data python/docs yarn jars/connect-repl \
    && find python -type d -name tests -prune -exec rm -r {} + \
    && chmod u+x sbin/* bin/*

COPY ./plugin/TaskStats.java /tmp/task-stats/
RUN javac -cp "/opt/spark/jars/*" -d /tmp/task-stats/classes /tmp/task-stats/TaskStats.java \
    && jar cf /tmp/task-stats.jar -C /tmp/task-stats/classes .


# The same version of Python as in the wolfi stage, which has no pip.
FROM python:3.13-slim AS python-packages

ARG DELTA_VERSION

# NumPy is for pyspark.ml. delta-spark needs importlib_metadata, up to this version. It also depends on pyspark, which
# is Spark once more. With --no-deps, the pyspark that comes with Spark is the only one.
RUN pip3 install --no-cache-dir --no-compile --target /packages importlib_metadata==8.7.1 numpy==2.6.0 \
    && pip3 install --no-cache-dir --no-compile --target /packages --no-deps delta-spark==${DELTA_VERSION}


# The packages go into an empty folder, and only that folder reaches the image. Wolfi has no fixed releases: to get the
# latest security fixes, build with `--no-cache-filter wolfi`, which does not download Spark again.
# Spark needs bash and the small commands of BusyBox: its scripts are shell scripts, and Hadoop calls chmod and ls when
# it writes local files. The full variant of BusyBox also has wget, for the health checks in compose.yaml.
# hadolint ignore=DL3006
FROM cgr.dev/chainguard/wolfi-base AS wolfi

# hadolint ignore=DL3018
RUN apk add --no-cache --initdb --root /rootfs \
    --keys-dir /etc/apk/keys --repositories-file /etc/apk/repositories \
    bash busybox-full ca-certificates-bundle python-3.13 tzdata wolfi-baselayout


FROM scratch AS spark-base

ARG SCALA_VERSION
ARG DELTA_VERSION

# Without it, Java replaces accented letters in what it prints.
ENV LANG=C.UTF-8
ENV JAVA_HOME=/opt/java
ENV SPARK_HOME=/opt/spark
ENV PATH="${SPARK_HOME}/sbin:${SPARK_HOME}/bin:${JAVA_HOME}/bin:${PATH}"
ENV SPARK_MASTER_HOST=spark-master
ENV SPARK_MASTER_PORT=7077
ENV SPARK_NO_DAEMONIZE=true
ENV PYSPARK_PYTHON=python3
ENV PYTHONPATH=$SPARK_HOME/python:$SPARK_HOME/python/lib/py4j-0.10.9.9-src.zip

COPY --from=wolfi /rootfs /
COPY --from=build /java /opt/java
COPY --from=python-packages /packages /usr/lib/python3.13/site-packages
COPY --from=build /opt/spark /opt/spark

WORKDIR ${SPARK_HOME}

# Delta Lake. The 4.3 in the name of the first jar is the version of Spark that it is built for.
# It uses the three delta-kernel jars, but does not contain them.
ADD --chmod=644 --checksum=sha256:2b764b00df8992ed9443aa7bd2a22c8de3ac09678ffa5b64875fa5f7fbbe8f14 \
    https://repo1.maven.org/maven2/io/delta/delta-spark_4.3_${SCALA_VERSION}/${DELTA_VERSION}/delta-spark_4.3_${SCALA_VERSION}-${DELTA_VERSION}.jar \
    ./jars/
ADD --chmod=644 --checksum=sha256:995fb0ddb2b4bcbde287abe5094d75fb460df5b3e343e2a7bb2accd6b838a25e \
    https://repo1.maven.org/maven2/io/delta/delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar \
    ./jars/
ADD --chmod=644 --checksum=sha256:d691474c217718b14bcfcbd9c9dea93fea5f42dff8b660db9a523dcff5c9488f \
    https://repo1.maven.org/maven2/io/delta/delta-kernel-api/${DELTA_VERSION}/delta-kernel-api-${DELTA_VERSION}.jar \
    ./jars/
ADD --chmod=644 --checksum=sha256:bce0b1bd18f23084608814d0ad899abc1d8665a31e878796d12339a486c05514 \
    https://repo1.maven.org/maven2/io/delta/delta-kernel-defaults/${DELTA_VERSION}/delta-kernel-defaults-${DELTA_VERSION}.jar \
    ./jars/
ADD --chmod=644 --checksum=sha256:0ac854e2f09da48419b2852c56cd850fa70d8776fd45693b8174a95eb79f8044 \
    https://repo1.maven.org/maven2/io/delta/delta-kernel-unitycatalog/${DELTA_VERSION}/delta-kernel-unitycatalog-${DELTA_VERSION}.jar \
    ./jars/

COPY --chmod=777 ./spark-defaults.conf ./conf/spark-defaults.conf
COPY --chmod=777 ./entrypoint.sh ./entrypoint.sh

# Does nothing until a JVM starts with -javaagent, see lab/monitoring.sh.
ADD --chmod=755 --checksum=sha256:da44154cea128257779c8a782b9651fd7c0c6aa177cd3810f9a867ac8509555d \
    https://github.com/open-telemetry/opentelemetry-java-instrumentation/releases/download/v2.34.0/opentelemetry-javaagent.jar \
    /opt/otel/agent.jar
COPY --chmod=755 ./otel-agent.properties /opt/otel/agent.properties

# Does nothing until spark.plugins names it, also in lab/monitoring.sh.
COPY --from=build /tmp/task-stats.jar ./jars/

ENTRYPOINT [ "./entrypoint.sh" ]
