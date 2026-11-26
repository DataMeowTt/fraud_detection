# Flink image for the AWS stack-node (linux/arm64). Build context = real-time/:
#   docker buildx build --platform linux/arm64 -f infra/flink/Dockerfile -t fraud-flink .
# (or infra/scripts/build-images.sh)

# ── Job jar ───────────────────────────────────────────────────────────────────────────────────
# Built on the build machine's own platform (a jar runs anywhere): no Maven under arm64 emulation in CI
FROM --platform=$BUILDPLATFORM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /src
COPY flink-jobs/ ./
RUN --mount=type=cache,target=/root/.m2 \
    mvn -q -B package -DskipTests -pl decision-aggregator -am

# ── Runtime ───────────────────────────────────────────────────────────────────────────────────
FROM flink:1.20-java17

ARG ICEBERG_VERSION=1.9.2
ARG HADOOP_VERSION=3.4.2
ARG MAVEN=https://repo1.maven.org/maven2

RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 && rm -rf /var/lib/apt/lists/*

# s3:// checkpoints and savepoints (credentials: instance role)
RUN mkdir -p /opt/flink/plugins/s3-fs-hadoop && \
    cp /opt/flink/opt/flink-s3-fs-hadoop-*.jar /opt/flink/plugins/s3-fs-hadoop/

RUN curl -fSL "$MAVEN/org/apache/flink/flink-metrics-prometheus/1.20.5/flink-metrics-prometheus-1.20.5.jar" \
      -o /opt/flink/lib/flink-metrics-prometheus-1.20.5.jar

# Not bundled in the base image — needed to select state.backend.type: rocksdb
RUN curl -fSL "$MAVEN/org/apache/flink/flink-statebackend-rocksdb/1.20.5/flink-statebackend-rocksdb-1.20.5.jar" \
      -o /opt/flink/lib/flink-statebackend-rocksdb-1.20.5.jar

# Iceberg sinks (GlueCatalog + S3FileIO, AWS SDK v2) and the Hadoop classes iceberg-flink needs; the job jar
# declares them provided, so they live here instead of being shaded into it.
RUN curl -fSL "$MAVEN/org/apache/iceberg/iceberg-flink-runtime-1.20/$ICEBERG_VERSION/iceberg-flink-runtime-1.20-$ICEBERG_VERSION.jar" \
      -o /opt/flink/lib/iceberg-flink-runtime-1.20-$ICEBERG_VERSION.jar && \
    curl -fSL "$MAVEN/org/apache/iceberg/iceberg-aws-bundle/$ICEBERG_VERSION/iceberg-aws-bundle-$ICEBERG_VERSION.jar" \
      -o /opt/flink/lib/iceberg-aws-bundle-$ICEBERG_VERSION.jar && \
    curl -fSL "$MAVEN/org/apache/hadoop/hadoop-client-api/$HADOOP_VERSION/hadoop-client-api-$HADOOP_VERSION.jar" \
      -o /opt/flink/lib/hadoop-client-api-$HADOOP_VERSION.jar && \
    curl -fSL "$MAVEN/org/apache/hadoop/hadoop-client-runtime/$HADOOP_VERSION/hadoop-client-runtime-$HADOOP_VERSION.jar" \
      -o /opt/flink/lib/hadoop-client-runtime-$HADOOP_VERSION.jar

# The job jar, uploaded to the JobManager at startup by upload-job-jar.sh (compose service flink-jar-upload)
COPY --from=build /src/decision-aggregator/target/decision-aggregator-1.0.0.jar /opt/flink/jobs/decision-aggregator.jar
COPY infra/flink/upload-job-jar.sh /opt/flink/bin/upload-job-jar.sh
COPY schemas/ /opt/flink/schemas/
