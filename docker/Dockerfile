# The last stage is the image: Java, Python and Spark on a few packages of Wolfi, a small Linux made for containers that
# keeps known vulnerabilities low. It has no package manager. The other stages only prepare what it copies.
# The versions of the jars are in pom.xml and the ones of the Python packages in requirements.txt, for Dependabot.
# `task deps` lists them all. Another version of Spark also needs another checksum below, and a Delta Lake made for it.
ARG SPARK_VERSION=4.3.0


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

COPY ./requirements.txt /tmp/requirements.txt

# With --no-deps, because delta-spark depends on pyspark, which is Spark once more. The one that comes with Spark is the
# only one.
RUN pip3 install --no-cache-dir --no-compile --target /packages --no-deps --requirement /tmp/requirements.txt


# Delta Lake and the OpenTelemetry agent
FROM maven:3-eclipse-temurin-21 AS jars

COPY ./pom.xml /tmp/pom.xml

# Maven compares each file with the checksum that Maven Central has for it, and stops if they differ.
RUN mvn --batch-mode --no-transfer-progress --strict-checksums --file /tmp/pom.xml \
    dependency:copy-dependencies -DexcludeTransitive=true -DoutputDirectory=/jars \
    && mv /jars/opentelemetry-javaagent-*.jar /otel-agent.jar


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

# Delta Lake
COPY --from=jars --chmod=644 /jars/*.jar ./jars/

COPY --chmod=777 ./spark-defaults.conf ./conf/spark-defaults.conf
COPY --chmod=777 ./entrypoint.sh ./entrypoint.sh

# Does nothing until a JVM starts with -javaagent, see lab/monitoring.sh.
COPY --from=jars --chmod=755 /otel-agent.jar /opt/otel/agent.jar
COPY --chmod=755 ./otel-agent.properties /opt/otel/agent.properties

# Does nothing until spark.plugins names it, also in lab/monitoring.sh.
COPY --from=build /tmp/task-stats.jar ./jars/

ENTRYPOINT [ "./entrypoint.sh" ]
