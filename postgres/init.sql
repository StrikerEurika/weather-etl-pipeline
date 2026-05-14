-- Weather fact table for hourly data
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

-- Weather summary table for daily data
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

-- Create indexes for better query performance
CREATE INDEX IF NOT EXISTS idx_weather_hourly_datetime ON weather_hourly(datetime);
CREATE INDEX IF NOT EXISTS idx_weather_hourly_city ON weather_hourly(city);
CREATE INDEX IF NOT EXISTS idx_weather_daily_datetime ON weather_daily(datetime);
CREATE INDEX IF NOT EXISTS idx_weather_daily_city ON weather_daily(city);
