CREATE TABLE IF NOT EXISTS weather_data (
    id SERIAL PRIMARY KEY,
    date TIMESTAMP WITH TIME ZONE,
    latitude FLOAT,
    longitude FLOAT,
    elevation FLOAT,
    temperature_2m FLOAT,
    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
