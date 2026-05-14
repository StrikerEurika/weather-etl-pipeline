import openmeteo_requests
import requests_cache
import retry_requests
import pandas as pd
import os
from datetime import datetime

def extract_weather_data():
    """
    Extract weather data from Open-Meteo API for Phnom Penh, Cambodia
    """
    print("Starting weather data extraction...")
    
    # Setup the Open-Meteo API client with cache and retry on error
    cache_session = requests_cache.CachedSession('.cache', expire_after=3600)
    retry_session = retry_requests.retry(cache_session, retries=5, backoff_factor=0.2)
    openmeteo = openmeteo_requests.Client(session=retry_session)

    # Phnom Penh coordinates
    latitude = 11.56
    longitude = 104.92
    city_name = "Phnom Penh"
    
    print(f"Fetching weather data for {city_name} at coordinates {latitude}, {longitude}")

    # Make sure all required weather variables are listed here
    # The order of variables in hourly or daily is important to assign them correctly below
    url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude": latitude,
        "longitude": longitude,
        "hourly": ["temperature_2m", "relative_humidity_2m", "weather_code"],
        "daily": ["temperature_2m_max", "temperature_2m_min", "precipitation_sum"],
        "timezone": "Asia/Bangkok",
    }
    
    try:
        responses = openmeteo.weather_api(url, params=params)
        
        # Process first location. Add a for-loop for multiple locations or weather models
        response = responses[0]
        print(f"Coordinates: {response.Latitude()}°N {response.Longitude()}°E")
        print(f"Elevation: {response.Elevation()} m asl")
        print(f"Timezone: {response.Timezone().decode()}{response.TimezoneAbbreviation().decode()}")
        print(f"Timezone difference to GMT+0: {response.UtcOffsetSeconds()}s")

        # Process hourly data
        hourly = response.Hourly()
        hourly_temperature_2m = hourly.Variables(0).ValuesAsNumpy()
        hourly_humidity_2m = hourly.Variables(1).ValuesAsNumpy()
        hourly_weather_code = hourly.Variables(2).ValuesAsNumpy()

        hourly_data = {
            "datetime": pd.date_range(
                start=pd.to_datetime(hourly.Time(), unit="s", utc=True),
                end=pd.to_datetime(hourly.TimeEnd(), unit="s", utc=True),
                freq=pd.Timedelta(seconds=hourly.Interval()),
                inclusive="left"
            ).tz_convert(response.Timezone().decode()),
            "temperature_2m": hourly_temperature_2m,
            "relative_humidity_2m": hourly_humidity_2m,
            "weather_code": hourly_weather_code,
            "city": city_name,
            "latitude": latitude,
            "longitude": longitude,
            "created_at": datetime.now()
        }

        hourly_dataframe = pd.DataFrame(data=hourly_data)
        print(f"\nExtracted {len(hourly_dataframe)} hourly records")
        print("Sample hourly data:")
        print(hourly_dataframe.head())

        # Process daily data
        daily = response.Daily()
        daily_temperature_max = daily.Variables(0).ValuesAsNumpy()
        daily_temperature_min = daily.Variables(1).ValuesAsNumpy()
        daily_precipitation_sum = daily.Variables(2).ValuesAsNumpy()

        daily_data = {
            "datetime": pd.date_range(
                start=pd.to_datetime(daily.Time(), unit="s", utc=True),
                end=pd.to_datetime(daily.TimeEnd(), unit="s", utc=True),
                freq=pd.Timedelta(seconds=daily.Interval()),
                inclusive="left"
            ).tz_convert(response.Timezone().decode()),
            "temperature_2m_max": daily_temperature_max,
            "temperature_2m_min": daily_temperature_min,
            "precipitation_sum": daily_precipitation_sum,
            "city": city_name,
            "latitude": latitude,
            "longitude": longitude,
            "created_at": datetime.now()
        }

        daily_dataframe = pd.DataFrame(data=daily_data)
        print(f"\nExtracted {len(daily_dataframe)} daily records")
        print("Sample daily data:")
        print(daily_dataframe.head())

        # Create data directory if it doesn't exist
        script_dir = os.path.dirname(os.path.abspath(__file__))
        data_dir = os.path.join(os.path.dirname(script_dir), "data")
        os.makedirs(data_dir, exist_ok=True)
        
        # Save raw data to CSV files
        hourly_file = os.path.join(data_dir, "weather_hourly_raw.csv")
        daily_file = os.path.join(data_dir, "weather_daily_raw.csv")
        
        hourly_dataframe.to_csv(hourly_file, index=False)
        daily_dataframe.to_csv(daily_file, index=False)
        
        print(f"\nSaved hourly data to: {hourly_file}")
        print(f"Saved daily data to: {daily_file}")
        
        return {
            "hourly_file": hourly_file,
            "daily_file": daily_file,
            "hourly_records": len(hourly_dataframe),
            "daily_records": len(daily_dataframe)
        }
        
    except Exception as e:
        print(f"Error during data extraction: {str(e)}")
        raise

if __name__ == "__main__":
    extract_weather_data()