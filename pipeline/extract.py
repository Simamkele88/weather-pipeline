import os
import time
import requests # pyright: ignore[reportMissingModuleSource]
import psycopg # type: ignore
import logging
from datetime import date 

def setup_logging():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        handlers=[
            logging.FileHandler(r"pipeline.log"),
            logging.StreamHandler(),
        ],
    )


logger = logging.getLogger(__name__)

def getCities():
    """Return a list of (city_id, name, latitude, longitude) from dim_city."""
    with psycopg.connect(
        host=os.environ.get("DB_HOST", "localhost"),
        port=int(os.environ.get("DB_PORT", "5433")),
        dbname="postgres",
        user="postgres",
        password=os.environ["DB_PASSWORD"],
        connect_timeout=5
    ) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT city_id, longitude, latitude FROM dim_city;")
            rows = cur.fetchall()
    return rows


def extract(longitude, latitude):
    """Fetch the forecast from the API and return the raw JSON as a dict."""
    url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude": float(latitude),
        "longitude": float(longitude),
        "daily": "temperature_2m_max",
        "timezone": "UTC",
    }
    response = requests.get(url, params=params, timeout=10)
    response.raise_for_status()
    return response.json()


def transform(data, city_id):
    """Turn the column-shaped API data into a list of (date, temp) rows."""
    daily = data["daily"]
    
    return [(city_id, d, t) for d, t in zip(daily["time"], daily["temperature_2m_max"], strict=True)]


def load(rows):
    """Upsert the rows into daily_weather."""
    with psycopg.connect(
        host=os.environ.get("DB_HOST", "localhost"),
        port=int(os.environ.get("DB_PORT", "5433")),
        dbname="postgres",
        user="postgres",
        password=os.environ["DB_PASSWORD"],
        connect_timeout=5
    ) as conn:
        with conn.cursor() as cur:
            cur.executemany(
                """
                INSERT INTO fact_daily_weather (city_id, forecast_date, max_temp_c)
                VALUES (%s, %s, %s)
                ON CONFLICT (city_id, forecast_date)
                DO UPDATE SET max_temp_c = EXCLUDED.max_temp_c;
                """,
                rows,
            )
            
            
def with_retries(func, *args, retry_on, attempts=3, delay=2):
    for attempt in range(1, attempts + 1):
        try:
            return func(*args)
        except retry_on as e:
            if attempt == attempts:
                raise
            logger.warning(
                "Attempt %d/%d failed, %s, retrying in %ds",
                attempt, attempts, e, delay
            )
            time.sleep(delay)
            delay *= 2

def validate(rows):
    """Raise ValueError if the rows don't look right."""
    if not rows:
        raise ValueError("No rows were returned from the API.")     
    
    for city_id, forecast_date, temp in rows:
        date.fromisoformat(forecast_date)
        if temp is None:
            raise ValueError(f"Missing temperature for city {city_id} at {forecast_date}")
        if not -60 <= temp <= 60:
            raise ValueError(f"Implausible temperature {temp} for city {city_id} at {forecast_date}")

def main():
    cities = getCities()
    failures = []

    for city_id, longitude, latitude in cities:
        try:
            logger.info("Extracting city %d", city_id)
            data = with_retries(
                extract, longitude, latitude,
                retry_on=(requests.ConnectionError, requests.Timeout),
            )
            rows = transform(data, city_id)
            validate(rows)
            with_retries(load, rows, retry_on=(psycopg.OperationalError,))
            logger.info("Done with city %d (%d rows)", city_id, len(rows))
        except (requests.RequestException, ValueError, psycopg.Error) as e:
            logger.exception("City %d failed", city_id)
            failures.append((city_id, repr(e)))

    if failures:
        logger.error("%d of %d cities failed: %s", len(failures), len(cities), failures)
        raise SystemExit(1)

    logger.info("All %d cities loaded", len(cities))


if __name__ == "__main__":
    setup_logging()
    main()