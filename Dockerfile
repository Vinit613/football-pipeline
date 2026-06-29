# Custom Airflow image that can also run our Glue-compatible PySpark jobs
# locally (Spark local[*]) and our sklearn curate stage. One image is used by
# the scheduler, the webserver, and one-off CLI/test runs so every stage runs
# against identical dependencies.
FROM apache/airflow:2.10.4-python3.11

# ---- System deps: Java 17 (Spark runtime) -------------------------------
USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jdk procps curl \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java

# ---- Python deps --------------------------------------------------------
USER airflow
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# ---- Spark jars: S3A (MinIO/S3) + Postgres JDBC -------------------------
# Baked in so no ivy/network resolution happens at job run time. Versions
# match pyspark 3.5.3's bundled Hadoop 3.3.4.
ARG HADOOP_AWS=3.3.4
ARG AWS_SDK=1.12.262
ARG PG_JDBC=42.7.4
RUN PYSPARK_JARS="$(python -c 'import pyspark, os; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))')" \
    && echo "Downloading Spark jars into ${PYSPARK_JARS}" \
    && curl -fsSL -o "${PYSPARK_JARS}/hadoop-aws-${HADOOP_AWS}.jar" \
        "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_AWS}/hadoop-aws-${HADOOP_AWS}.jar" \
    && curl -fsSL -o "${PYSPARK_JARS}/aws-java-sdk-bundle-${AWS_SDK}.jar" \
        "https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK}/aws-java-sdk-bundle-${AWS_SDK}.jar" \
    && curl -fsSL -o "${PYSPARK_JARS}/postgresql-${PG_JDBC}.jar" \
        "https://repo1.maven.org/maven2/org/postgresql/postgresql/${PG_JDBC}/postgresql-${PG_JDBC}.jar"

ENV PYTHONPATH=/opt/airflow/project
WORKDIR /opt/airflow/project
