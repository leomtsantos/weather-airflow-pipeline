CREATE TABLE IF NOT EXISTS weather_data (
    id SERIAL PRIMARY KEY,
    city VARCHAR(100) NOT NULL,
    temperature NUMERIC,
    humidity NUMERIC,
    wind_speed NUMERIC,
    collected_at TIMESTAMPTZ NOT NULL,
    UNIQUE(city, collected_at)
);
