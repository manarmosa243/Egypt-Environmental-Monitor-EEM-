
# -*- coding: utf-8 -*-
"""
Egypt Environmental Monitor
Open-Meteo APIs -> Kafka Producer

This producer runs ONE collection per execution.
Airflow will control when it runs.
"""

import json
import time
from datetime import datetime, timezone

import requests
from confluent_kafka import Producer


# ============================================================
# 1. CONFIGURATION
# ============================================================

KAFKA_BOOTSTRAP_SERVERS = "broker:29092"
KAFKA_TOPIC = "raw-environmental-data"

WEATHER_API_URL = "https://api.open-meteo.com/v1/forecast"
AIR_QUALITY_API_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"

CITIES = [
    {
        "city": "Cairo",
        "latitude": 30.0444,
        "longitude": 31.2357,
    },
    {
        "city": "Giza",
        "latitude": 30.0131,
        "longitude": 31.2089,
    },
    {
        "city": "Alexandria",
        "latitude": 31.2001,
        "longitude": 29.9187,
    },
    {
        "city": "Mansoura",
        "latitude": 31.0409,
        "longitude": 31.3785,
    },
    {
        "city": "Aswan",
        "latitude": 24.0889,
        "longitude": 32.8998,
    },
    {
        "city": "Sharm El-Sheikh",
        "latitude": 27.9158,
        "longitude": 34.3299,
    },
]

WEATHER_VARIABLES = [
    "temperature_2m",
    "apparent_temperature",
    "dew_point_2m",
    "relative_humidity_2m",
    "wind_speed_10m",
    "wind_direction_10m",
    "surface_pressure",
    "pressure_msl",
    "visibility",
    "uv_index",
    "precipitation",
]

AIR_QUALITY_VARIABLES = [
    "pm2_5",
    "pm10",
    "nitrogen_dioxide",
    "ozone",
    "sulphur_dioxide",
    "carbon_monoxide",
    "us_aqi",
    "european_aqi",
]


# ============================================================
# 2. API REQUEST PARAMETERS
# ============================================================

def build_api_params(variables):
    return {
        "latitude": [city["latitude"] for city in CITIES],
        "longitude": [city["longitude"] for city in CITIES],
        "hourly": ",".join(variables),
        "timezone": "UTC",
        "past_days": 1,
        "forecast_days": 1,
    }


# ============================================================
# 3. FETCH DATA FROM OPEN-METEO
# ============================================================

def fetch_api_data(session, url, variables):
    params = build_api_params(variables)

    response = session.get(
        url,
        params=params,
        timeout=60,
    )

    response.raise_for_status()

    data = response.json()

    # Open-Meteo returns a list for multi-location requests.
    # A single-location response is a dictionary.
    if isinstance(data, dict):
        data = [data]

    if len(data) != len(CITIES):
        raise RuntimeError(
            f"Expected {len(CITIES)} city responses, "
            f"but received {len(data)}"
        )

    for index, city_data in enumerate(data):
        if "hourly" not in city_data:
            raise RuntimeError(
                f"Missing hourly data for {CITIES[index]['city']}"
            )

        hourly = city_data["hourly"]

        if "time" not in hourly:
            raise RuntimeError(
                f"Missing timestamps for {CITIES[index]['city']}"
            )

        for variable in variables:
            if variable not in hourly:
                raise RuntimeError(
                    f"Missing variable {variable} "
                    f"for {CITIES[index]['city']}"
                )

            if len(hourly[variable]) != len(hourly["time"]):
                raise RuntimeError(
                    f"Different array lengths for {variable} "
                    f"in {CITIES[index]['city']}"
                )

    return data


# ============================================================
# 4. BUILD KAFKA MESSAGES
# ============================================================

def build_messages(api_data, record_type, variables):
    messages = []

    for city_index, city in enumerate(CITIES):
        hourly_data = api_data[city_index]["hourly"]

        timestamps = hourly_data["time"]

        for index, timestamp in enumerate(timestamps):

            metrics = {
                variable: hourly_data[variable][index]
                for variable in variables
            }

            record = {
                "record_type": record_type,
                "city": city["city"],
                "latitude": city["latitude"],
                "longitude": city["longitude"],
                "timestamp_utc": timestamp,
                "source": "Open-Meteo",
                "ingested_at_utc": datetime.now(
                    timezone.utc
                ).isoformat(),
                "metrics": metrics,
            }

            messages.append(record)

    return messages


# ============================================================
# 5. KAFKA DELIVERY CALLBACK
# ============================================================

def create_delivery_callback(delivery_stats):

    def delivery_report(error, message):

        if error is not None:
            delivery_stats["failed"] += 1

            print(
                f"Delivery failed: {error}",
                flush=True,
            )

        else:
            delivery_stats["delivered"] += 1

    return delivery_report


# ============================================================
# 6. SEND MESSAGES TO KAFKA
# ============================================================

def send_to_kafka(producer, messages, delivery_callback):
    attempted = 0

    for record in messages:

        key = (
            f"{record['city']}|"
            f"{record['timestamp_utc']}|"
            f"{record['record_type']}"
        )

        value = json.dumps(record)

        # Retry locally if Kafka's producer queue is full.
        while True:
            try:
                producer.produce(
                    topic=KAFKA_TOPIC,
                    key=key,
                    value=value,
                    callback=delivery_callback,
                )

                attempted += 1
                break

            except BufferError:
                producer.poll(1)

        # Allow delivery callbacks to execute.
        producer.poll(0)

    return attempted


# ============================================================
# 7. MAIN COLLECTION FUNCTION
# ============================================================

def fetch_and_produce():

    collection_started_at = datetime.now(
        timezone.utc
    ).isoformat()

    print("=" * 60, flush=True)
    print("Egypt Environmental Monitor - Collection Started", flush=True)
    print(f"Started at: {collection_started_at}", flush=True)
    print("=" * 60, flush=True)

    delivery_stats = {
        "delivered": 0,
        "failed": 0,
    }

    producer = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "client.id": "eem-airflow-producer",
    })

    try:
        with requests.Session() as session:

            print("Fetching weather data...", flush=True)

            weather_data = fetch_api_data(
                session,
                WEATHER_API_URL,
                WEATHER_VARIABLES,
            )

            print("Fetching air quality data...", flush=True)

            air_quality_data = fetch_api_data(
                session,
                AIR_QUALITY_API_URL,
                AIR_QUALITY_VARIABLES,
            )

        print("Building Kafka messages...", flush=True)

        weather_messages = build_messages(
            weather_data,
            "weather",
            WEATHER_VARIABLES,
        )

        air_quality_messages = build_messages(
            air_quality_data,
            "air_quality",
            AIR_QUALITY_VARIABLES,
        )

        all_messages = weather_messages + air_quality_messages

        print(
            f"Weather records: {len(weather_messages)}",
            flush=True,
        )

        print(
            f"Air quality records: {len(air_quality_messages)}",
            flush=True,
        )

        print(
            f"Total messages to send: {len(all_messages)}",
            flush=True,
        )

        delivery_callback = create_delivery_callback(
            delivery_stats
        )

        attempted = send_to_kafka(
            producer,
            all_messages,
            delivery_callback,
        )

        print("Waiting for Kafka delivery confirmations...", flush=True)

        remaining = producer.flush(60)

        delivered = delivery_stats["delivered"]
        failed = delivery_stats["failed"]

        summary = {
            "collection_started_at_utc": collection_started_at,
            "total_messages": attempted,
            "delivered_messages": delivered,
            "failed_messages": failed,
            "remaining_messages": remaining,
            "weather_records": len(weather_messages),
            "air_quality_records": len(air_quality_messages),
            "cities": len(CITIES),
            "expected_weather_records": len(weather_messages),
            "expected_air_quality_records": len(air_quality_messages),
        }

        print("=" * 60, flush=True)
        print("KAFKA DELIVERY SUMMARY", flush=True)
        print(json.dumps(summary, indent=4), flush=True)
        print("=" * 60, flush=True)

        if remaining != 0 or failed != 0 or delivered != attempted:
            raise RuntimeError(
                "Kafka delivery was incomplete. "
                f"Attempted={attempted}, "
                f"Delivered={delivered}, "
                f"Failed={failed}, "
                f"Remaining={remaining}"
            )

        print("Collection completed successfully.", flush=True)

        return summary

    finally:
        # Flush any outstanding messages before exiting.
        producer.flush(10)


# ============================================================
# 8. SCRIPT ENTRY POINT
# ============================================================

if __name__ == "__main__":

    try:
        fetch_and_produce()

    except Exception as error:
        print(
            f"PRODUCER FAILED: {error}",
            flush=True,
        )

        raise
