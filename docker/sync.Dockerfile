FROM python:3.12-slim AS sync
COPY --from=eclipse-temurin:21-jre /opt/java/openjdk /opt/java
ENV JAVA_HOME=/opt/java PATH=/opt/java/bin:$PATH
ARG MAVEN=https://repo1.maven.org/maven2
ADD --chmod=644 \
    ${MAVEN}/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/1.12.0/iceberg-spark-runtime-4.1_2.13-1.12.0.jar \
    ${MAVEN}/org/apache/iceberg/iceberg-aws-bundle/1.12.0/iceberg-aws-bundle-1.12.0.jar \
    ${MAVEN}/org/postgresql/postgresql/42.7.7/postgresql-42.7.7.jar \
    ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.13/4.1.4/spark-sql-kafka-0-10_2.13-4.1.4.jar \
    ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.1.4/spark-token-provider-kafka-0-10_2.13-4.1.4.jar \
    ${MAVEN}/org/apache/kafka/kafka-clients/3.9.1/kafka-clients-3.9.1.jar \
    ${MAVEN}/org/apache/commons/commons-pool2/2.12.1/commons-pool2-2.12.1.jar \
    /opt/jars/
WORKDIR /app
RUN pip install --no-cache-dir pyspark==4.1.4 "psycopg[binary]>=3.2" "confluent-kafka>=2.6" "pyyaml>=6" "boto3>=1.35"
COPY pyproject.toml ./
COPY src ./src
RUN pip install --no-cache-dir --no-deps .
COPY contract.yml ./
CMD ["pgsync", "write"]

# The same tools, plus Airflow to run the checks on a schedule.
FROM sync AS airflow
RUN pip install --no-cache-dir "apache-airflow==3.4.1" \
    --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.12.txt
ENV AIRFLOW_HOME=/airflow AIRFLOW__CORE__LOAD_EXAMPLES=false AIRFLOW__CORE__DAGS_FOLDER=/app/dags \
    AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS=true
COPY dags ./dags
CMD ["airflow", "standalone"]
