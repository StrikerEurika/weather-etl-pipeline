# Weather ETL Pipeline

This project implements an automated ETL pipeline that extracts weather data from the Open-Meteo API, transforms it using Apache Spark, and loads it into a PostgreSQL database. The entire workflow is orchestrated by Apache Airflow.

## Architecture
- **Extract**: Python script (integrated in Airflow DAG) fetches hourly temperature data.
- **Transform**: PySpark script cleans and processes the data.
- **Load**: Python script (SQLAlchemy) inserts data into PostgreSQL.
- **Orchestration**: Apache Airflow.
- **Infrastructure**: Docker Compose (Airflow, Spark, PostgreSQL).

## Getting Started

### Prerequisites
- Docker and Docker Compose installed.

### Running the Pipeline

1. **Build and start the containers:**
   ```bash
   docker compose up -d
   ```

2. **Access Airflow UI:**
   Open `http://localhost:8080` in your browser.
   (Default login: user `airflow`, password `airflow`. The database and user are initialized automatically upon first run.)

3. **Configure Spark Connection (if not already set):**
   - Go to **Admin -> Connections**.
   - Search for `spark_default`.
   - If it doesn't exist, create it:
     - **Connection Id**: `spark_default`
     - **Connection Type**: `Spark`
     - **Host**: `spark://spark-master`
     - **Port**: `7077`

4. **Trigger the DAG:**
   - Find `weather_etl_pipeline` in the DAGs list.
   - Unpause it and trigger it manually.

5. **Verify the Data:**
   You can check the data in the PostgreSQL database using a tool like DBeaver or via the command line:
   ```bash
   docker exec -it etl-airflow-spark-postgres-1 psql -U airflow -d airflow -c "SELECT * FROM weather_data LIMIT 10;"
   ```

## Project Structure
- `dags/`: Contains the Airflow DAG definition.
- `scripts/`: Contains the PySpark transformation script.
- `data/`: Shared directory for raw and processed data.
- `init.sql`: Database initialization script.
- `Dockerfile`: Custom Airflow image with Spark and dependencies.
- `docker-compose.yml`: Infrastructure orchestration.
