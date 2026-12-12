
# -*- coding: utf-8 -*-

"""
Egypt Environmental Monitor
Airflow Orchestration DAG

Open-Meteo -> Kafka Producer -> Spark -> PostgreSQL
"""

import os
import sys
import socket
import time
from datetime import datetime, timedelta, timezone

import psycopg2

from airflow import DAG
from airflow.operators.python import PythonOperator

# ============================================================
# 1. PROJECT IMPORT
# ============================================================

PROJECT_CODE_PATH = "/opt/airflow/project_code"

if PROJECT_CODE_PATH not in sys.path:
    sys.path.insert(0, PROJECT_CODE_PATH)

from kafka_producer import fetch_and_produce

# ============================================================
# 2. CONFIGURATION
# ============================================================

KAFKA_HOST = "broker"
KAFKA_PORT = 29092

DB_CONFIG = {
    "host": os.getenv("EEM_DB_HOST", "postgres"),
    "port": int(os.getenv("EEM_DB_PORT", "5432")),
    "dbname": os.getenv("EEM_DB_NAME", "weather_engine"),
    "user": os.getenv("EEM_DB_USER", "admin"),
    "password": os.getenv("EEM_DB_PASSWORD", "adminpassword"),
}

EXPECTED_CITIES = 6

# Open-Meteo returns 24 past hours + 24 forecast hours.
EXPECTED_RECORDS_PER_TYPE = EXPECTED_CITIES * 48

# ============================================================
# 3. TASK: CHECK KAFKA CONNECTION
# ============================================================

def check_kafka():

    print("Checking Kafka connection...", flush=True)

    try:
        with socket.create_connection(
            (KAFKA_HOST, KAFKA_PORT),
            timeout=10,
        ):
            print("Kafka is reachable.", flush=True)

    except OSError as error:
        raise RuntimeError(
            f"Cannot connect to Kafka: {error}"
        )

# ============================================================
# 4. TASK: RUN PRODUCER
# ============================================================

def run_producer(**context):

    print("Starting Open-Meteo collection...", flush=True)

    summary = fetch_and_produce()

    if not isinstance(summary, dict):
        raise RuntimeError("Producer did not return a valid summary.")

    print("Producer finished successfully.", flush=True)

    return summary

# ============================================================
# 5. TASK: VERIFY KAFKA DELIVERY
# ============================================================

def verify_kafka_delivery(**context):

    summary = context["ti"].xcom_pull(
        task_ids="run_producer"
    )

    if not summary:
        raise RuntimeError("Producer summary was not found in XCom.")

    total = summary["total_messages"]
    delivered = summary["delivered_messages"]
    failed = summary["failed_messages"]
    remaining = summary["remaining_messages"]

    print(f"Attempted: {total}", flush=True)
    print(f"Delivered: {delivered}", flush=True)
    print(f"Failed: {failed}", flush=True)
    print(f"Remaining: {remaining}", flush=True)

    if (
        total == 0
        or delivered != total
        or failed != 0
        or remaining != 0
    ):
        raise RuntimeError("Kafka delivery verification failed.")

    expected_weather = summary["expected_weather_records"]
    expected_air = summary["expected_air_quality_records"]

    if expected_weather != EXPECTED_RECORDS_PER_TYPE:
        raise RuntimeError(
            f"Unexpected weather count: {expected_weather}"
        )

    if expected_air != EXPECTED_RECORDS_PER_TYPE:
        raise RuntimeError(
            f"Unexpected air quality count: {expected_air}"
        )

    print("Kafka delivery verified.", flush=True)

# ============================================================
# 6. TASK: WAIT FOR SPARK AND VERIFY POSTGRESQL
# ============================================================

def verify_postgres_ingestion(**context):

    summary = context["ti"].xcom_pull(
        task_ids="run_producer"
    )

    if not summary:
        raise RuntimeError("Producer summary is missing.")

    collection_started_at = datetime.fromisoformat(
        summary["collection_started_at_utc"]
    )

    expected_weather = summary["expected_weather_records"]
    expected_air = summary["expected_air_quality_records"]

    timeout_seconds = 600
    polling_interval = 20

    start_time = time.time()

    print(
        "Waiting for Spark to write records into PostgreSQL...",
        flush=True,
    )

    while time.time() - start_time < timeout_seconds:

        connection = None

        try:
            connection = psycopg2.connect(**DB_CONFIG)

            with connection.cursor() as cursor:

                cursor.execute(
                    """
                    SELECT
                        COUNT(*) FILTER (
                            WHERE weather_ingested_at_utc >= %s
                        ) AS weather_records,

                        COUNT(*) FILTER (
                            WHERE air_quality_ingested_at_utc >= %s
                        ) AS air_quality_records,

                        COUNT(DISTINCT city) FILTER (
                            WHERE weather_ingested_at_utc >= %s
                               OR air_quality_ingested_at_utc >= %s
                        ) AS distinct_cities

                    FROM environmental_measurements;
                    """,
                    (
                        collection_started_at,
                        collection_started_at,
                        collection_started_at,
                        collection_started_at,
                    ),
                )

                result = cursor.fetchone()

            weather_count = result[0] or 0
            air_count = result[1] or 0
            city_count = result[2] or 0

            print(
                f"Weather: {weather_count}/{expected_weather} | "
                f"Air Quality: {air_count}/{expected_air} | "
                f"Cities: {city_count}/{EXPECTED_CITIES}",
                flush=True,
            )

            if (
                weather_count >= expected_weather
                and air_count >= expected_air
                and city_count == EXPECTED_CITIES
            ):

                print(
                    "Spark ingestion verified successfully.",
                    flush=True,
                )

                return

        except Exception as error:

            print(
                f"PostgreSQL verification attempt failed: {error}",
                flush=True,
            )

        finally:
            if connection:
                connection.close()

        time.sleep(polling_interval)

    raise TimeoutError(
        "Spark did not finish ingesting all expected records "
        "within 10 minutes."
    )

# ============================================================
# 7. TASK: DATA QUALITY CHECK
# ============================================================

def check_data_quality():

    print("Running final data quality checks...", flush=True)

    connection = psycopg2.connect(**DB_CONFIG)

    try:
        with connection.cursor() as cursor:

            cursor.execute(
                """
                SELECT
                    COUNT(*) AS total_records,
                    COUNT(DISTINCT city) AS cities,

                    COUNT(*) FILTER (
                        WHERE temperature_2m IS NOT NULL
                    ) AS temperature_records,

                    COUNT(*) FILTER (
                        WHERE pm2_5 IS NOT NULL
                    ) AS pm25_records,

                    COUNT(*) FILTER (
                        WHERE us_aqi IS NOT NULL
                    ) AS aqi_records,

                    MAX(updated_at) AS latest_update

                FROM environmental_measurements;
                """
            )

            result = cursor.fetchone()

        total_records = result[0]
        cities = result[1]
        temperature_records = result[2]
        pm25_records = result[3]
        aqi_records = result[4]
        latest_update = result[5]

        print(f"Total records: {total_records}", flush=True)
        print(f"Distinct cities: {cities}", flush=True)
        print(f"Temperature records: {temperature_records}", flush=True)
        print(f"PM2.5 records: {pm25_records}", flush=True)
        print(f"US AQI records: {aqi_records}", flush=True)
        print(f"Latest update: {latest_update}", flush=True)

        if total_records == 0:
            raise RuntimeError("Database contains no records.")

        if cities != EXPECTED_CITIES:
            raise RuntimeError(
                f"Expected {EXPECTED_CITIES} cities, found {cities}."
            )

        if temperature_records == 0:
            raise RuntimeError("Temperature data is missing.")

        if pm25_records == 0:
            raise RuntimeError("PM2.5 data is missing.")

        if aqi_records == 0:
            raise RuntimeError("US AQI data is missing.")

        print("Data quality checks passed.", flush=True)

    finally:
        connection.close()

# ============================================================
# 8. DAG DEFINITION
# ============================================================

default_args = {
    "owner": "eem",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="eem_pipeline_monitor",
    default_args=default_args,
    description="Orchestrate Open-Meteo to Kafka, Spark and PostgreSQL",
    schedule_interval="0 * * * *",
    start_date=datetime(2026, 12, 7, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["Egypt Environmental Monitor", "Kafka", "Spark", "PostgreSQL"],
) as dag:

    kafka_check_task = PythonOperator(
        task_id="check_kafka",
        python_callable=check_kafka,
    )

    producer_task = PythonOperator(
        task_id="run_producer",
        python_callable=run_producer,
    )

    kafka_delivery_task = PythonOperator(
        task_id="verify_kafka_delivery",
        python_callable=verify_kafka_delivery,
    )

    postgres_ingestion_task = PythonOperator(
        task_id="verify_postgres_ingestion",
        python_callable=verify_postgres_ingestion,
        execution_timeout=timedelta(minutes=12),
    )

    data_quality_task = PythonOperator(
        task_id="check_data_quality",
        python_callable=check_data_quality,
    )

    (
        kafka_check_task
        >> producer_task
        >> kafka_delivery_task
        >> postgres_ingestion_task
        >> data_quality_task
    )