import pandas as pd
import psycopg2
import os
import logging
from sqlalchemy import create_engine, text
from datetime import datetime
import json

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class WeatherDataLoader:
    def __init__(self, db_url=None):
        """Initialize database connection"""
        if db_url is None:
            # Get database configuration from environment variables
            db_user = os.getenv('POSTGRES_USER', 'airflow')
            db_password = os.getenv('POSTGRES_PASSWORD', 'airflow')
            db_host = os.getenv('POSTGRES_HOST', 'postgres')
            db_port = os.getenv('POSTGRES_PORT', '5432')
            db_name = os.getenv('POSTGRES_DB', 'weather_db')
            
            self.db_url = f"postgresql://{db_user}:{db_password}@{db_host}:{db_port}/{db_name}"
        else:
            self.db_url = db_url
        
        self.engine = None
        logger.info(f"Database connection initialized: {self.db_url.split('@')[1]}")
    
    def create_database_connection(self):
        """Create SQLAlchemy engine for database connection"""
        try:
            self.engine = create_engine(
                self.db_url,
                pool_pre_ping=True,
                pool_recycle=300,
                echo=False
            )
            # Test connection
            with self.engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            logger.info("Database connection established successfully")
        except Exception as e:
            logger.error(f"Failed to connect to database: {str(e)}")
            raise
    
    def create_tables_if_not_exist(self):
        """Create database tables if they don't exist"""
        try:
            # Weather fact table for hourly data
            hourly_table_sql = """
            CREATE TABLE IF NOT EXISTS weather_hourly (
                id SERIAL PRIMARY KEY,
                city VARCHAR(100) NOT NULL,
                temperature_2m FLOAT NOT NULL,
                relative_humidity_2m FLOAT NOT NULL,
                weather_code INTEGER,
                weather_condition VARCHAR(50),
                datetime TIMESTAMP NOT NULL,
                date DATE NOT NULL,
                hour INTEGER NOT NULL,
                latitude FLOAT NOT NULL,
                longitude FLOAT NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            """
            
            # Weather summary table for daily data
            daily_table_sql = """
            CREATE TABLE IF NOT EXISTS weather_daily (
                id SERIAL PRIMARY KEY,
                city VARCHAR(100) NOT NULL,
                temperature_2m_max FLOAT NOT NULL,
                temperature_2m_min FLOAT NOT NULL,
                temperature_range FLOAT,
                precipitation_sum FLOAT DEFAULT 0,
                datetime TIMESTAMP NOT NULL,
                date DATE NOT NULL,
                latitude FLOAT NOT NULL,
                longitude FLOAT NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            """
            
            # Create indexes for better query performance
            index_sql = """
            CREATE INDEX IF NOT EXISTS idx_weather_hourly_datetime ON weather_hourly(datetime);
            CREATE INDEX IF NOT EXISTS idx_weather_hourly_city ON weather_hourly(city);
            CREATE INDEX IF NOT EXISTS idx_weather_daily_datetime ON weather_daily(datetime);
            CREATE INDEX IF NOT EXISTS idx_weather_daily_city ON weather_daily(city);
            """
            
            with self.engine.connect() as conn:
                # Create tables
                conn.execute(text(hourly_table_sql))
                conn.execute(text(daily_table_sql))
                conn.execute(text(index_sql))
                conn.commit()
                
            logger.info("Database tables created/verified successfully")
            
        except Exception as e:
            logger.error(f"Failed to create database tables: {str(e)}")
            raise
    
    def load_hourly_data(self, file_path):
        """Load hourly weather data into database"""
        try:
            logger.info(f"Loading hourly data from: {file_path}")
            
            # Read CSV file
            df_hourly = pd.read_csv(file_path)
            
            logger.info(f"Loaded {len(df_hourly)} hourly records")
            logger.info(f"Hourly data columns: {df_hourly.columns.tolist()}")
            
            # Create database connection if not exists
            if self.engine is None:
                self.create_database_connection()
            
            # Load data into database
            df_hourly.to_sql(
                'weather_hourly',
                self.engine,
                if_exists='append',
                index=False,
                method='multi'
            )
            
            logger.info("Hourly data loaded successfully")
            
            # Log summary statistics
            stats = {
                'total_records': len(df_hourly),
                'avg_temperature': df_hourly['temperature_2m'].mean(),
                'avg_humidity': df_hourly['relative_humidity_2m'].mean(),
                'min_temperature': df_hourly['temperature_2m'].min(),
                'max_temperature': df_hourly['temperature_2m'].max(),
                'unique_cities': df_hourly['city'].nunique()
            }
            
            logger.info(f"Hourly data statistics: {stats}")
            
            return stats
            
        except Exception as e:
            logger.error(f"Failed to load hourly data: {str(e)}")
            raise
    
    def load_daily_data(self, file_path):
        """Load daily weather data into database"""
        try:
            logger.info(f"Loading daily data from: {file_path}")
            
            # Read CSV file
            df_daily = pd.read_csv(file_path)
            
            logger.info(f"Loaded {len(df_daily)} daily records")
            logger.info(f"Daily data columns: {df_daily.columns.tolist()}")
            
            # Create database connection if not exists
            if self.engine is None:
                self.create_database_connection()
            
            # Load data into database
            df_daily.to_sql(
                'weather_daily',
                self.engine,
                if_exists='append',
                index=False,
                method='multi'
            )
            
            logger.info("Daily data loaded successfully")
            
            # Log summary statistics
            stats = {
                'total_records': len(df_daily),
                'avg_max_temp': df_daily['temperature_2m_max'].mean(),
                'avg_min_temp': df_daily['temperature_2m_min'].mean(),
                'total_precipitation': df_daily['precipitation_sum'].sum(),
                'unique_cities': df_daily['city'].nunique()
            }
            
            logger.info(f"Daily data statistics: {stats}")
            
            return stats
            
        except Exception as e:
            logger.error(f"Failed to load daily data: {str(e)}")
            raise
    
    def verify_data_load(self):
        """Verify data was loaded correctly"""
        try:
            with self.engine.connect() as conn:
                # Check hourly records
                hourly_count = conn.execute(text("SELECT COUNT(*) FROM weather_hourly")).scalar()
                daily_count = conn.execute(text("SELECT COUNT(*) FROM weather_daily")).scalar()
                
                # Get latest records
                latest_hourly = conn.execute(
                    text("SELECT MAX(datetime) FROM weather_hourly")
                ).scalar()
                latest_daily = conn.execute(
                    text("SELECT MAX(datetime) FROM weather_daily")
                ).scalar()
                
                verification = {
                    'hourly_records': hourly_count,
                    'daily_records': daily_count,
                    'latest_hourly': latest_hourly,
                    'latest_daily': latest_daily
                }
                
                logger.info(f"Data verification: {verification}")
                
                return verification
                
        except Exception as e:
            logger.error(f"Failed to verify data load: {str(e)}")
            raise
    
    def close_connection(self):
        """Close database connection"""
        if self.engine:
            self.engine.dispose()
            logger.info("Database connection closed")

def load_weather_data():
    """
    Main function to load weather data into PostgreSQL database
    """
    try:
        logger.info("Starting weather data loading...")
        
        # Initialize data loader
        loader = WeatherDataLoader()
        
        # Define file paths
        script_dir = os.path.dirname(os.path.abspath(__file__))
        data_dir = os.path.join(os.path.dirname(script_dir), "data")
        processed_dir = os.path.join(data_dir, "processed")
        
        hourly_file = os.path.join(processed_dir, "weather_hourly_processed.csv")
        daily_file = os.path.join(processed_dir, "weather_daily_processed.csv")
        
        # Check if processed files exist
        if not os.path.exists(hourly_file):
            raise FileNotFoundError(f"Processed hourly data file not found: {hourly_file}")
        if not os.path.exists(daily_file):
            raise FileNotFoundError(f"Processed daily data file not found: {daily_file}")
        
        # Create database tables
        loader.create_database_connection()
        loader.create_tables_if_not_exist()
        
        # Load data into database
        hourly_stats = loader.load_hourly_data(hourly_file)
        daily_stats = loader.load_daily_data(daily_file)
        
        # Verify data load
        verification = loader.verify_data_load()
        
        # Log results
        result = {
            'timestamp': datetime.now().isoformat(),
            'hourly_stats': hourly_stats,
            'daily_stats': daily_stats,
            'verification': verification,
            'status': 'success'
        }
        
        logger.info("Weather data loading completed successfully!")
        logger.info(f"Loading results: {json.dumps(result, indent=2, default=str)}")
        
        return result
        
    except Exception as e:
        logger.error(f"Error during data loading: {str(e)}")
        result = {
            'timestamp': datetime.now().isoformat(),
            'error': str(e),
            'status': 'failed'
        }
        raise
    finally:
        # Close database connection
        if 'loader' in locals():
            loader.close_connection()

if __name__ == "__main__":
    load_weather_data()