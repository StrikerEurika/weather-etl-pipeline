from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import openmeteo_requests
import requests_cache
import pandas as pd
from retry_requests import retry
import os
import shutil
from sqlalchemy import create_engine

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def extract_weather_data():
    # Setup the Open-Meteo API client with cache and retry on error
    cache_session = requests_cache.CachedSession('/opt/airflow/data/.cache', expire_after = 3600)
    retry_session = retry(cache_session, retries = 5, backoff_factor = 0.2)
    openmeteo = openmeteo_requests.Client(session = retry_session)

    url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude": 52.52,
        "longitude": 13.41,
        "hourly": "temperature_2m",
    }
    responses = openmeteo.weather_api(url, params = params)

    # Process first location
    response = responses[0]
    
    # Process hourly data
    hourly = response.Hourly()
    hourly_temperature_2m = hourly.Variables(0).ValuesAsNumpy()

    hourly_data = {
        "date": pd.date_range(
            start = pd.to_datetime(hourly.Time(), unit = "s", utc = True),
            end =  pd.to_datetime(hourly.TimeEnd(), unit = "s", utc = True),
            freq = pd.Timedelta(seconds = hourly.Interval()),
            inclusive = "left"
        )
    }
    hourly_data["temperature_2m"] = hourly_temperature_2m
    
    # Add constant metadata
    hourly_data["latitude"] = response.Latitude()
    hourly_data["longitude"] = response.Longitude()
    hourly_data["elevation"] = response.Elevation()

    hourly_dataframe = pd.DataFrame(data = hourly_data)
    
    # Ensure the directory exists
    os.makedirs('/opt/airflow/data/raw', exist_ok=True)
    
    # Save to CSV
    hourly_dataframe.to_csv('/opt/airflow/data/raw/weather_raw.csv', index=False)
    print("Raw weather data extracted and saved to /opt/airflow/data/raw/weather_raw.csv")

def transform_weather_data_python():
    input_path = '/opt/airflow/data/raw/weather_raw.csv'
    output_dir = '/opt/airflow/data/processed'
    
    if not os.path.exists(input_path):
        raise FileNotFoundError(f"Input file not found: {input_path}")
        
    df = pd.read_csv(input_path)

    # Perform transformations
    # 1. Add processed_at timestamp
    df['processed_at'] = pd.Timestamp.now()
    
    # 2. Filter out any rows where temperature_2m is null
    df = df[df['temperature_2m'].notnull()]

    # Ensure output directory exists and is clean (matching Spark's overwrite mode)
    if os.path.exists(output_dir):
        shutil.rmtree(output_dir)
    os.makedirs(output_dir, exist_ok=True)
    
    # Save to CSV
    output_path = os.path.join(output_dir, 'weather_processed.csv')
    df.to_csv(output_path, index=False)
    print(f"Transformed data saved to {output_path}")

def load_weather_to_postgres():
    # Path to the directory where we wrote the processed data
    processed_dir = '/opt/airflow/data/processed'
    
    # Find the CSV file in the directory
    csv_files = [f for f in os.listdir(processed_dir) if f.endswith('.csv')]
    if not csv_files:
        raise FileNotFoundError(f"No CSV file found in {processed_dir}")
    
    csv_path = os.path.join(processed_dir, csv_files[0])
    df = pd.read_csv(csv_path)

    # Database connection (using SQLAlchemy)
    # The connection string matches the service name in docker-compose
    engine = create_engine('postgresql+psycopg2://airflow:airflow@postgres/airflow')
    
    # Load to Postgres
    df.to_sql('weather_data', engine, if_exists='append', index=False)
    print(f"Successfully loaded {len(df)} rows into weather_data table.")

with DAG(
    'weather_etl_pipeline',
    default_args=default_args,
    description='A simple weather ETL pipeline using Airflow and Postgres',
    schedule_interval=timedelta(days=1),
    catchup=False,
) as dag:

    extract_task = PythonOperator(
        task_id='extract_weather',
        python_callable=extract_weather_data,
    )

    transform_task = PythonOperator(
        task_id='transform_weather',
        python_callable=transform_weather_data_python,
    )

    load_task = PythonOperator(
        task_id='load_weather',
        python_callable=load_weather_to_postgres,
    )

    extract_task >> transform_task >> load_task
