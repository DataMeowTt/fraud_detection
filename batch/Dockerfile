# fraud-detection/batch (linux/arm64): Airflow 3 + PySpark 3.5 in local mode + Iceberg (Glue/S3) + dbt-athena.
# Build: infra/scripts/build-images.sh batch
FROM eclipse-temurin:17-jre AS jre

FROM apache/airflow:3.2.0
ARG ICEBERG_VERSION=1.9.2
ARG MAVEN=https://repo1.maven.org/maven2/org/apache/iceberg

USER root
COPY --from=jre /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk PATH=/opt/java/openjdk/bin:$PATH
RUN mkdir -p /opt/spark-jars \
 && curl -fsSL -o /opt/spark-jars/iceberg-spark-runtime.jar \
      "$MAVEN/iceberg-spark-runtime-3.5_2.12/$ICEBERG_VERSION/iceberg-spark-runtime-3.5_2.12-$ICEBERG_VERSION.jar" \
 && curl -fsSL -o /opt/spark-jars/iceberg-aws-bundle.jar \
      "$MAVEN/iceberg-aws-bundle/$ICEBERG_VERSION/iceberg-aws-bundle-$ICEBERG_VERSION.jar" \
 && apt-get update && apt-get install -y --no-install-recommends build-essential \
 && python -m venv /opt/dbt \
 && /opt/dbt/bin/pip install --no-cache-dir dbt-core==1.11.17 dbt-athena==1.11.2 \
 && apt-get purge -y build-essential && apt-get autoremove -y && rm -rf /var/lib/apt/lists/*

USER airflow
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements.txt

COPY --chown=airflow:root fraud_batch /opt/fraud_batch/fraud_batch
COPY --chown=airflow:root dbt /opt/fraud_batch/dbt
COPY --chown=airflow:root dags /opt/airflow/dags
ENV PYTHONPATH=/opt/fraud_batch \
    SPARK_JARS=/opt/spark-jars/iceberg-spark-runtime.jar,/opt/spark-jars/iceberg-aws-bundle.jar \
    DBT_PROFILES_DIR=/opt/fraud_batch/dbt
