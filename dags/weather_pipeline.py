import logging
from datetime import timedelta

import pendulum

from airflow.sdk import dag, task

from src.extract import extract_weather
from src.validate import validate_weather
from src.load import load_weather


default_args = {
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}


@dag(
    dag_id="weather_pipeline",
    schedule="@daily",
    start_date=pendulum.datetime(
        2026,
        8,
        28,
        tz="UTC",
    ),
    catchup=False,
    default_args=default_args,
    tags=["weather"],
)
def weather_pipeline():

    @task
    def extract():
        logging.info("Task extract iniciada")

        data = extract_weather()

        logging.info("Task extract finalizada")

        return data

    @task
    def validate(data: dict):
        logging.info("Task validate iniciada")

        validated_data = validate_weather(data)

        logging.info("Task validate finalizada")

        return validated_data

    @task
    def load(data: dict):
        logging.info("Task load iniciada")

        load_weather(data)

        logging.info("Task load finalizada")

    data = extract()

    validated_data = validate(data)

    load(validated_data)


weather_pipeline()