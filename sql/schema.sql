CREATE TABLE dim_city (
    city_id   SERIAL PRIMARY KEY,
    name      TEXT NOT NULL UNIQUE,
    latitude  NUMERIC NOT NULL,
    longitude NUMERIC NOT NULL
);

CREATE TABLE fact_daily_weather (
    city_id       INT  NOT NULL REFERENCES dim_city (city_id),
    forecast_date DATE NOT NULL,
    max_temp_c    NUMERIC NOT NULL,
    PRIMARY KEY (city_id, forecast_date)
);

INSERT INTO dim_city (name, latitude, longitude) VALUES
    ('London', 51.5, -0.12),
    ('Paris', 48.85, 2.35),
    ('Tokyo', 35.68, 139.69);