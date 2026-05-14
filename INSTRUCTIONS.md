Weather ETL Pipeline Platform

Project Overview

This project is a containerized ETL (Extract, Transform, Load) data engineering platform built using:

Apache Airflow

Apache Spark (PySpark)

PostgreSQL

Docker & Docker Compose

Python with uv package management

The system automates the process of collecting weather data from an external API, transforming and cleaning the data using distributed processing, and storing the processed output inside a relational database.

The architecture is designed for:

Data Engineering practice

ETL orchestration learning

Distributed processing workflows

Containerized infrastructure deployment

Portfolio and university projects

Scalable future extensions

Core Objectives

The platform provides an automated workflow that:

Extracts weather data from a public API

Stores raw data in structured format

Processes and cleans the dataset using PySpark

Loads transformed data into PostgreSQL

Schedules and monitors workflows using Apache Airflow

Runs entirely inside Docker containers for reproducibility

System Architecture

             +----------------------+
             | External Weather API |
             +----------+-----------+
                        |
                        v
             +----------------------+
             | Extract Layer        |
             | Python + Requests    |
             +----------+-----------+
                        |
                        v
             +----------------------+
             | Raw Data Storage     |
             | CSV / Data Lake      |
             +----------+-----------+
                        |
                        v
             +----------------------+
             | Transform Layer      |
             | Apache Spark         |
             +----------+-----------+
                        |
                        v
             +----------------------+
             | Processed Data       |
             +----------+-----------+
                        |
                        v
             +----------------------+
             | PostgreSQL Database  |
             +----------+-----------+
                        |
                        v
             +----------------------+
             | Airflow Monitoring   |
             +----------------------+

Technology Stack

Component

Purpose

Apache Airflow

Workflow orchestration and scheduling

Apache Spark

Distributed data transformation

PySpark

Spark processing with Python

PostgreSQL

Persistent relational storage

Docker

Containerized infrastructure

Docker Compose

Multi-service orchestration

Python

Core ETL implementation

uv

Python dependency and environment management

Pandas

Lightweight data manipulation

SQLAlchemy

Database connection layer

Requests

External API communication

ETL Workflow

1. Extract Phase

The extraction layer:

Connects to an external weather API

Fetches real-time weather information

Converts API responses into structured datasets

Saves raw datasets into storage

Example Extracted Fields

City

Temperature

Humidity

Weather Condition

Timestamp

2. Transform Phase

The transformation layer uses Apache Spark to:

Clean missing values

Normalize text formatting

Filter invalid records

Perform aggregations

Standardize schemas

Prepare analytical datasets

The transformation stage is implemented with PySpark for scalability and distributed computation.

3. Load Phase

The loading layer:

Reads transformed datasets

Connects to PostgreSQL

Inserts cleaned records into database tables

Makes data available for analytics or applications

Airflow DAG Responsibilities

Apache Airflow orchestrates the complete workflow.

The DAG:

Starts extraction tasks

Triggers Spark transformation jobs

Executes database loading tasks

Monitors execution state

Logs failures and retries

Supports scheduling automation

Containerized Infrastructure

The entire platform is deployed using Docker.

Containers

Container

Responsibility

airflow-webserver

Airflow UI and API

airflow-scheduler

DAG scheduling

airflow-init

Airflow initialization

spark

Spark processing environment

postgres

Database storage

Benefits:

Reproducible environments

Easy deployment

Isolated services

Simplified setup

Cross-platform compatibility

Python Environment Management

This project uses uv instead of traditional pip workflows.

Benefits of uv:

Faster dependency resolution

Lockfile support

Reproducible environments

Modern Python packaging workflow

Better container build performance

Project Structure

etl-airflow-spark/
│
├── docker-compose.yml
├── .env
├── README.md
│
├── airflow/
│   ├── Dockerfile
│   ├── dags/
│   ├── scripts/
│   ├── data/
│   ├── logs/
│   ├── plugins/
│   ├── pyproject.toml
│   └── uv.lock
│
├── spark/
│   └── Dockerfile
│
└── postgres/
    └── init.sql

Key Features

Automated Scheduling

Airflow automatically executes ETL jobs on a schedule.

Distributed Processing

Spark enables scalable data transformation.

Persistent Storage

PostgreSQL stores structured processed data.

Observability

Airflow provides:

DAG monitoring

Task logs

Retry handling

Failure tracking

Scalability

The architecture can later support:

Kafka streaming

Data lakes

Cloud deployment

ML pipelines

Real-time ingestion

Multi-node Spark clusters

Expected Learning Outcomes

This project demonstrates practical understanding of:

ETL pipeline engineering

Workflow orchestration

Distributed computing

Data transformation

Dockerized deployments

Database integration

Python backend automation

Data platform architecture

Future Enhancements

Potential improvements include:

Apache Kafka integration

Real-time streaming pipelines

MinIO or S3 object storage

dbt transformations

Great Expectations validation

Grafana monitoring dashboards

Prometheus metrics

Spark cluster deployment

Cloud-native infrastructure

Machine learning forecasting

Intended Use Cases

This platform is suitable for:

University ETL assignments

Data engineering portfolios

Workflow orchestration practice

Spark learning environments

Containerized data platforms

Backend automation projects

Deployment Summary

The system is deployed with Docker Compose and can be started using:

docker compose up -d

Airflow UI:

http://localhost:8080

Conclusion

This project provides a complete end-to-end ETL workflow using modern data engineering tools and practices. It combines orchestration, distributed processing, relational storage, and containerized deployment into a single scalable platform suitable for both educational and portfolio purposes.

