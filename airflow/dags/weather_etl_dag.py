from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.utils.task_group import TaskGroup
import sys
import os

# Add scripts directory to Python path
script_dir = os.path.join(os.path.dirname(os.path.dirname(__file__)), 'scripts')
sys.path.insert(0, script_dir)

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG
with DAG(
    'weather_etl_pipeline',
    default_args=default_args,
    description='Weather ETL Pipeline using Open-Meteo API, Spark, and PostgreSQL',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['etl', 'weather', 'spark', 'postgresql'],
) as dag:

    # Task: Print start message
    start_task = BashOperator(
        task_id='start',
        bash_command='echo "Starting Weather ETL Pipeline at $(date)"',
    )

    # Task: Extract weather data from Open-Meteo API
    def extract_weather_data(**context):
        """Extract weather data from Open-Meteo API"""
        import extract_weather
        result = extract_weather.extract_weather_data()
        
        # Push result to XCom for downstream tasks
        context['ti'].xcom_push(key='extract_result', value=result)
        
        return result

    extract_task = PythonOperator(
        task_id='extract_weather_data',
        python_callable=extract_weather_data,
        provide_context=True,
    )

    # Task: Transform weather data using PySpark
    def transform_weather_data(**context):
        """Transform weather data using PySpark"""
        import transform_weather
        result = transform_weather.transform_weather_data()
        
        # Push result to XCom for downstream tasks
        context['ti'].xcom_push(key='transform_result', value=result)
        
        return result

    transform_task = PythonOperator(
        task_id='transform_weather_data',
        python_callable=transform_weather_data,
        provide_context=True,
    )

    # Task: Load weather data into PostgreSQL
    def load_weather_data(**context):
        """Load weather data into PostgreSQL database"""
        import load_weather
        result = load_weather.load_weather_data()
        
        # Push result to XCom for downstream tasks
        context['ti'].xcom_push(key='load_result', value=result)
        
        return result

    load_task = PythonOperator(
        task_id='load_weather_data',
        python_callable=load_weather_data,
        provide_context=True,
    )

    # Task: Verify data in database
    def verify_data(**context):
        """Verify loaded data in PostgreSQL"""
        import load_weather
        loader = load_weather.WeatherDataLoader()
        loader.create_database_connection()
        verification = loader.verify_data_load()
        loader.close_connection()
        
        # Log verification results
        print(f"Data verification: {verification}")
        
        return verification

    verify_task = PythonOperator(
        task_id='verify_data',
        python_callable=verify_data,
        provide_context=True,
    )

    # Task: Print completion message
    end_task = BashOperator(
        task_id='end',
        bash_command='echo "Weather ETL Pipeline completed at $(date)"',
    )

    # Define task dependencies
    start_task >> extract_task >> transform_task >> load_task >> verify_task >> end_task