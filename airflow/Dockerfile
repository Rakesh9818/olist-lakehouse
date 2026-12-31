FROM apache/airflow:2.10.5-python3.11

# Spark needs Java.
USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
 && apt-get clean && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
USER airflow

# Spark jobs and dbt each get their own virtual environment, so their packages never clash with Airflow's.
# The same DuckDB version in both, because they read and write the same warehouse file.
RUN python -m venv /opt/airflow/spark_venv \
 && /opt/airflow/spark_venv/bin/pip install --no-cache-dir "pyspark==3.5.5" "duckdb==2.0.1"
RUN python -m venv /opt/airflow/dbt_venv \
 && /opt/airflow/dbt_venv/bin/pip install --no-cache-dir "dbt-core~=1.9.0" "dbt-duckdb~=1.9.0" "duckdb==2.0.1"
