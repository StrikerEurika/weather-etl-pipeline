import pyspark
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
import pyspark.sql.types as T
import os
import logging
from datetime import datetime

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def create_spark_session():
    """Create and configure Spark session"""
    spark = SparkSession.builder \
        .appName("WeatherDataTransformer") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.shuffle.partitions", "4") \
        .getOrCreate()
    
    logger.info("Spark session created successfully")
    return spark

def transform_hourly_data(spark, input_file):
    """Transform hourly weather data"""
    logger.info(f"Transforming hourly data from: {input_file}")
    
    # Read raw hourly data
    df_hourly = spark.read.csv(input_file, header=True, inferSchema=True)
    
    # Show schema and sample data
    logger.info("Hourly data schema:")
    df_hourly.printSchema()
    logger.info(f"Raw hourly records: {df_hourly.count()}")
    
    # Add additional processing columns
    df_transformed = df_hourly.withColumn(
        "processed_at", F.current_timestamp()
    ).withColumn(
        "date", F.to_date("datetime")
    ).withColumn(
        "hour", F.hour("datetime")
    ).withColumn(
        "temperature_celsius", F.col("temperature_2m").cast(T.DoubleType())
    ).withColumn(
        "humidity_percent", F.col("relative_humidity_2m").cast(T.DoubleType())
    ).withColumn(
        "weather_condition", 
        F.when(F.col("weather_code") == 0, "Clear").otherwise("Unknown")
    )
    
    # Clean and validate data
    df_cleaned = df_transformed.na.drop(subset=["temperature_2m", "relative_humidity_2m"])
    
    # Remove duplicates
    df_deduplicated = df_cleaned.dropDuplicates()
    
    # Filter out extreme values (data quality check)
    df_filtered = df_deduplicated.filter(
        (F.col("temperature_2m") >= -50) & 
        (F.col("temperature_2m") <= 60) &
        (F.col("relative_humidity_2m") >= 0) & 
        (F.col("relative_humidity_2m") <= 100)
    )
    
    logger.info(f"Transformed and cleaned hourly records: {df_filtered.count()}")
    
    return df_filtered

def transform_daily_data(spark, input_file):
    """Transform daily weather data"""
    logger.info(f"Transforming daily data from: {input_file}")
    
    # Read raw daily data
    df_daily = spark.read.csv(input_file, header=True, inferSchema=True)
    
    # Show schema and sample data
    logger.info("Daily data schema:")
    df_daily.printSchema()
    logger.info(f"Raw daily records: {df_daily.count()}")
    
    # Add additional processing columns
    df_transformed = df_daily.withColumn(
        "processed_at", F.current_timestamp()
    ).withColumn(
        "date", F.to_date("datetime")
    ).withColumn(
        "temperature_max_celsius", F.col("temperature_2m_max").cast(T.DoubleType())
    ).withColumn(
        "temperature_min_celsius", F.col("temperature_2m_min").cast(T.DoubleType())
    ).withColumn(
        "temperature_range", 
        F.col("temperature_2m_max") - F.col("temperature_2m_min")
    ).withColumn(
        "precipitation_mm", F.col("precipitation_sum").cast(T.DoubleType())
    )
    
    # Clean and validate data
    df_cleaned = df_transformed.na.drop(subset=["temperature_2m_max", "temperature_2m_min"])
    
    # Remove duplicates
    df_deduplicated = df_cleaned.dropDuplicates()
    
    # Filter out extreme values (data quality check)
    df_filtered = df_deduplicated.filter(
        (F.col("temperature_2m_max") >= -50) & 
        (F.col("temperature_2m_max") <= 60) &
        (F.col("temperature_2m_min") >= -50) & 
        (F.col("temperature_2m_min") <= 60) &
        (F.col("precipitation_sum") >= 0)
    )
    
    logger.info(f"Transformed and cleaned daily records: {df_filtered.count()}")
    
    return df_filtered

def calculate_summary_statistics(df_hourly, df_daily):
    """Calculate summary statistics for monitoring"""
    # Hourly summary
    hourly_summary = df_hourly.agg(
        F.count("*").alias("total_hourly_records"),
        F.avg("temperature_2m").alias("avg_temperature"),
        F.avg("relative_humidity_2m").alias("avg_humidity"),
        F.min("temperature_2m").alias("min_temperature"),
        F.max("temperature_2m").alias("max_temperature")
    ).collect()[0]
    
    # Daily summary
    daily_summary = df_daily.agg(
        F.count("*").alias("total_daily_records"),
        F.avg("temperature_2m_max").alias("avg_max_temp"),
        F.avg("temperature_2m_min").alias("avg_min_temp"),
        F.sum("precipitation_sum").alias("total_precipitation")
    ).collect()[0]
    
    logger.info("Hourly Summary:")
    logger.info(f"Total records: {hourly_summary['total_hourly_records']}")
    logger.info(f"Avg temperature: {hourly_summary['avg_temperature']:.2f}°C")
    logger.info(f"Avg humidity: {hourly_summary['avg_humidity']:.2f}%")
    
    logger.info("Daily Summary:")
    logger.info(f"Total records: {daily_summary['total_daily_records']}")
    logger.info(f"Avg max temp: {daily_summary['avg_max_temp']:.2f}°C")
    logger.info(f"Avg min temp: {daily_summary['avg_min_temp']:.2f}°C")
    
    return hourly_summary, daily_summary

def save_transformed_data(df_hourly, df_daily):
    """Save transformed data to processed directory"""
    script_dir = os.path.dirname(os.path.abspath(__file__))
    data_dir = os.path.join(os.path.dirname(script_dir), "data")
    processed_dir = os.path.join(data_dir, "processed")
    os.makedirs(processed_dir, exist_ok=True)
    
    # Convert to Pandas for easier CSV saving (Spark saves as directory)
    # This is safe because weather data is small
    pd_hourly = df_hourly.toPandas()
    pd_daily = df_daily.toPandas()
    
    # Save hourly data
    hourly_file = os.path.join(processed_dir, "weather_hourly_processed.csv")
    pd_hourly.to_csv(hourly_file, index=False)
    logger.info(f"Saved processed hourly data to: {hourly_file}")
    
    # Save daily data
    daily_file = os.path.join(processed_dir, "weather_daily_processed.csv")
    pd_daily.to_csv(daily_file, index=False)
    logger.info(f"Saved processed daily data to: {daily_file}")
    
    return hourly_file, daily_file

def transform_weather_data():
    """
    Main function to transform weather data using PySpark
    """
    try:
        logger.info("Starting weather data transformation...")
        
        # Create Spark session
        spark = create_spark_session()
        
        # Define input file paths
        script_dir = os.path.dirname(os.path.abspath(__file__))
        data_dir = os.path.join(os.path.dirname(script_dir), "data")
        hourly_input = os.path.join(data_dir, "weather_hourly_raw.csv")
        daily_input = os.path.join(data_dir, "weather_daily_raw.csv")
        
        # Check if input files exist
        if not os.path.exists(hourly_input):
            raise FileNotFoundError(f"Hourly data file not found: {hourly_input}")
        if not os.path.exists(daily_input):
            raise FileNotFoundError(f"Daily data file not found: {daily_input}")
        
        # Transform data
        df_hourly_transformed = transform_hourly_data(spark, hourly_input)
        df_daily_transformed = transform_daily_data(spark, daily_input)
        
        # Calculate summary statistics
        hourly_summary, daily_summary = calculate_summary_statistics(df_hourly_transformed, df_daily_transformed)
        
        # Save transformed data
        processed_hourly_file, processed_daily_file = save_transformed_data(
            df_hourly_transformed, df_daily_transformed
        )
        
        # Log transformation results
        result = {
            "timestamp": datetime.now().isoformat(),
            "hourly_records": hourly_summary["total_hourly_records"],
            "daily_records": daily_summary["total_daily_records"],
            "avg_temperature": hourly_summary["avg_temperature"],
            "avg_humidity": hourly_summary["avg_humidity"],
            "processed_hourly_file": processed_hourly_file,
            "processed_daily_file": processed_daily_file
        }
        
        logger.info("Data transformation completed successfully!")
        logger.info(f"Transformation results: {result}")
        
        return result
        
    except Exception as e:
        logger.error(f"Error during data transformation: {str(e)}")
        raise
    finally:
        # Stop Spark session
        if 'spark' in locals():
            spark.stop()
            logger.info("Spark session stopped")

if __name__ == "__main__":
    transform_weather_data()