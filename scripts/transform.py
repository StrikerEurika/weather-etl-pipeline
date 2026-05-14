import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, lit

def transform_weather_data(input_path, output_path):
    spark = SparkSession.builder \
        .appName("WeatherETLTransform") \
        .getOrCreate()

    # Read raw CSV data
    df = spark.read.csv(input_path, header=True, inferSchema=True)

    # Perform transformations
    # 1. Ensure date is in correct format (it should be inferred but let's be safe)
    # 2. Add processed_at timestamp
    # 3. Filter out any rows where temperature_2m is null (if any)
    
    transformed_df = df.withColumn("processed_at", current_timestamp()) \
                       .filter(col("temperature_2m").isNotNull())

    # Write processed data to CSV (overwrite mode)
    transformed_df.write.mode("overwrite").csv(output_path, header=True)

    spark.stop()

if __name__ == "__main__":
    if len(sys.argv) != 3:
        print("Usage: transform.py <input_path> <output_path>")
        sys.exit(1)
    
    input_p = sys.argv[1]
    output_p = sys.argv[2]
    transform_weather_data(input_p, output_p)
