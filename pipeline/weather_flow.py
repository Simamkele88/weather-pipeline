from extract import getCities, extract, load, transform, validate
from prefect import flow, task, get_run_logger # type: ignore
import requests
import psycopg
import subprocess
import os
from pathlib import Path

DBT_EXE = os.environ.get("DBT_EXE", "dbt")
DBT_PROJECT_DIR = os.environ.get(
    "DBT_PROJECT_DIR",
    str(Path(__file__).resolve().parent.parent / "dbt" / "weather_models"),
)

def retry_only_transient(task, task_run, state):
    exc = state.result(raise_on_failure=False)
    if isinstance(exc, requests.HTTPError) and exc.response is not None:
        return exc.response.status_code >= 500   # server trouble: retry; 4xx: don't
    return isinstance(exc, (requests.ConnectionError, requests.Timeout))

def retry_db_transient(task, task_run, state):
    exc = state.result(raise_on_failure=False)
    return isinstance(exc, psycopg.OperationalError)

@task
def dbt_build_task():
    result = subprocess.run(
        [DBT_EXE, "build", "--project-dir", DBT_PROJECT_DIR, "--profiles-dir", DBT_PROJECT_DIR],
        capture_output=True,
        text=True,
    )
    print(result.stdout)
    if result.returncode != 0:
        raise RuntimeError("dbt build failed")

@task
def get_cities_task():
    return getCities()

@task(retries=2, retry_delay_seconds=2, retry_condition_fn=retry_only_transient)
def extract_task(longitude, latitude):
    return extract(longitude, latitude)

@task
def validate_task(rows):
    validate(rows)

@task(retries=2, retry_delay_seconds=2, retry_condition_fn=retry_db_transient)
def load_task(rows):
    load(rows)

@flow
def weather_flow():
    logger = get_run_logger()
    cities = get_cities_task()
    failures = []
    for city_id, longitude, latitude in cities:
        try:
            logger.info("Extracting city %d", city_id)
            data = extract_task(longitude, latitude)
            rows = transform(data, city_id)
            validate_task(rows)
            load_task(rows)
            logger.info("Done with city %d (%d rows)", city_id, len(rows))
        except Exception as e:
            logger.error("City %d failed: %r", city_id, e)
            failures.append((city_id, repr(e)))
    logger.info("%d of %d cities succeeded", len(cities) - len(failures), len(cities))
    dbt_error = None
    try:
        dbt_build_task()
    except Exception as e:
        dbt_error = e
    if failures or dbt_error:
        raise RuntimeError(f"cities failed: {failures}; dbt: {dbt_error!r}")
    
if __name__ == "__main__":
    #weather_flow.serve(name="daily-weather", cron="*/5 * * * *")
    weather_flow()