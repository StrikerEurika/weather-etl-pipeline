FROM apache/airflow:2.9.1-python3.11

USER root

RUN apt-get update && apt-get install -y \
    openjdk-17-jdk \
    curl \
    && apt-get clean

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

USER airflow

RUN pip install uv

COPY pyproject.toml /tmp/pyproject.toml

WORKDIR /tmp

RUN uv pip install --system .

WORKDIR /opt/airflow