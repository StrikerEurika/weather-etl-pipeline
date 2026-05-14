FROM apache/airflow:2.9.1

USER root
RUN apt-get update \
  && apt-get install -y --no-install-recommends \
         openjdk-17-jre-headless \
  && apt-get autoremove -yqq --purge \
  && apt-get clean \
  && rm -rf /var/lib/apt/lists/*

USER airflow
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

# Use the virtualenv provided by the base image
RUN pip install --no-cache-dir \
    openmeteo-requests \
    requests-cache \
    retry-requests \
    pandas \
    pyspark \
    sqlalchemy \
    psycopg2-binary \
    apache-airflow-providers-apache-spark
