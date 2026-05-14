# ETL Airflow Weather Pipeline

This project implements an automated ETL pipeline that extracts weather data from the Open-Meteo API, transforms it using Python (Pandas), and loads it into a PostgreSQL database. The entire workflow is orchestrated by Apache Airflow.

## Architecture

- **Extract**: Python script fetches data from the Open-Meteo API.
- **Transform**: Python (Pandas) script cleans and processes the data.
- **Load**: Data is loaded into a PostgreSQL database.
- **Infrastructure**: Docker Compose (Airflow, PostgreSQL).
- **Build**: Powered by `uv` (Astral) for ultra-fast dependency management and builds.

## Setup and Usage

1. **Clone the repository.**
2. **Build and start the containers:**
   ```bash
   docker-compose build
   docker-compose up -d
   ```
3. **Access Airflow UI:**
   - URL: `http://localhost:8080`
   - Username/Password: `airflow` / `airflow`

4. **Run the DAG:**
   - Locate the `weather_etl_pipeline` DAG and trigger it.

5. **Verify the data in PostgreSQL:**
   ```bash
   docker exec -it weather-etl-pipeline-postgres-1 psql -U airflow -d airflow -c "SELECT * FROM weather_data LIMIT 10;"
   ```

## Project Structure

- `dags/`: Contains the Airflow DAG definition.
- `data/`: Local storage for raw and processed data.
- `init.sql`: Initialization script for the PostgreSQL database.
- `Dockerfile`: Custom Airflow image optimized with `uv`.
- `docker-compose.yml`: Orchestrates the services.
