
# ============================================================
# Egypt Environmental Monitor
# Kafka -> Spark Structured Streaming -> PostgreSQL
# ============================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    to_timestamp,
    when,
    lit
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType
)

import psycopg2


# ============================================================
# 1. Configuration
# ============================================================

KAFKA_BOOTSTRAP_SERVERS = "broker:29092"
KAFKA_TOPIC = "raw-environmental-data"

POSTGRES_CONFIG = {
    "host": "postgres",
    "port": 5432,
    "database": "weather_engine",
    "user": "admin",
    "password": "adminpassword"
}

CHECKPOINT_LOCATION = "/opt/spark-data/checkpoint"


# ============================================================
# 2. Environmental Data Schema
# ============================================================

metrics_schema = StructType([

    # Weather
    StructField("temperature_2m", DoubleType(), True),
    StructField("apparent_temperature", DoubleType(), True),
    StructField("dew_point_2m", DoubleType(), True),
    StructField("relative_humidity_2m", DoubleType(), True),
    StructField("wind_speed_10m", DoubleType(), True),
    StructField("wind_direction_10m", DoubleType(), True),
    StructField("surface_pressure", DoubleType(), True),
    StructField("pressure_msl", DoubleType(), True),
    StructField("visibility", DoubleType(), True),
    StructField("uv_index", DoubleType(), True),
    StructField("precipitation", DoubleType(), True),

    # Air Quality
    StructField("pm2_5", DoubleType(), True),
    StructField("pm10", DoubleType(), True),
    StructField("nitrogen_dioxide", DoubleType(), True),
    StructField("ozone", DoubleType(), True),
    StructField("sulphur_dioxide", DoubleType(), True),
    StructField("carbon_monoxide", DoubleType(), True),
    StructField("us_aqi", DoubleType(), True),
    StructField("european_aqi", DoubleType(), True)
])


message_schema = StructType([

    StructField("record_type", StringType(), True),
    StructField("city", StringType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("timestamp_utc", StringType(), True),
    StructField("source", StringType(), True),
    StructField("ingested_at_utc", StringType(), True),
    StructField("metrics", metrics_schema, True)

])


# ============================================================
# 3. PostgreSQL UPSERT Query
# ============================================================

INSERT_QUERY = """
INSERT INTO environmental_measurements (

    city,
    latitude,
    longitude,
    timestamp_utc,
    source,

    temperature_2m,
    apparent_temperature,
    dew_point_2m,
    relative_humidity_2m,
    wind_speed_10m,
    wind_direction_10m,
    surface_pressure,
    pressure_msl,
    visibility,
    uv_index,
    precipitation,

    pm2_5,
    pm10,
    nitrogen_dioxide,
    ozone,
    sulphur_dioxide,
    carbon_monoxide,
    us_aqi,
    european_aqi,

    weather_ingested_at_utc,
    air_quality_ingested_at_utc

)
VALUES (
    %s, %s, %s, %s, %s,
    %s, %s, %s, %s, %s, %s,
    %s, %s, %s, %s, %s,
    %s, %s, %s, %s, %s, %s, %s, %s,
    %s, %s
)

ON CONFLICT (city, timestamp_utc)
DO UPDATE SET

    latitude = COALESCE(
        EXCLUDED.latitude,
        environmental_measurements.latitude
    ),

    longitude = COALESCE(
        EXCLUDED.longitude,
        environmental_measurements.longitude
    ),

    source = COALESCE(
        EXCLUDED.source,
        environmental_measurements.source
    ),

    temperature_2m = COALESCE(
        EXCLUDED.temperature_2m,
        environmental_measurements.temperature_2m
    ),

    apparent_temperature = COALESCE(
        EXCLUDED.apparent_temperature,
        environmental_measurements.apparent_temperature
    ),

    dew_point_2m = COALESCE(
        EXCLUDED.dew_point_2m,
        environmental_measurements.dew_point_2m
    ),

    relative_humidity_2m = COALESCE(
        EXCLUDED.relative_humidity_2m,
        environmental_measurements.relative_humidity_2m
    ),

    wind_speed_10m = COALESCE(
        EXCLUDED.wind_speed_10m,
        environmental_measurements.wind_speed_10m
    ),

    wind_direction_10m = COALESCE(
        EXCLUDED.wind_direction_10m,
        environmental_measurements.wind_direction_10m
    ),

    surface_pressure = COALESCE(
        EXCLUDED.surface_pressure,
        environmental_measurements.surface_pressure
    ),

    pressure_msl = COALESCE(
        EXCLUDED.pressure_msl,
        environmental_measurements.pressure_msl
    ),

    visibility = COALESCE(
        EXCLUDED.visibility,
        environmental_measurements.visibility
    ),

    uv_index = COALESCE(
        EXCLUDED.uv_index,
        environmental_measurements.uv_index
    ),

    precipitation = COALESCE(
        EXCLUDED.precipitation,
        environmental_measurements.precipitation
    ),

    pm2_5 = COALESCE(
        EXCLUDED.pm2_5,
        environmental_measurements.pm2_5
    ),

    pm10 = COALESCE(
        EXCLUDED.pm10,
        environmental_measurements.pm10
    ),

    nitrogen_dioxide = COALESCE(
        EXCLUDED.nitrogen_dioxide,
        environmental_measurements.nitrogen_dioxide
    ),

    ozone = COALESCE(
        EXCLUDED.ozone,
        environmental_measurements.ozone
    ),

    sulphur_dioxide = COALESCE(
        EXCLUDED.sulphur_dioxide,
        environmental_measurements.sulphur_dioxide
    ),

    carbon_monoxide = COALESCE(
        EXCLUDED.carbon_monoxide,
        environmental_measurements.carbon_monoxide
    ),

    us_aqi = COALESCE(
        EXCLUDED.us_aqi,
        environmental_measurements.us_aqi
    ),

    european_aqi = COALESCE(
        EXCLUDED.european_aqi,
        environmental_measurements.european_aqi
    ),

    weather_ingested_at_utc = COALESCE(
        EXCLUDED.weather_ingested_at_utc,
        environmental_measurements.weather_ingested_at_utc
    ),

    air_quality_ingested_at_utc = COALESCE(
        EXCLUDED.air_quality_ingested_at_utc,
        environmental_measurements.air_quality_ingested_at_utc
    ),

    updated_at = CURRENT_TIMESTAMP
"""


# ============================================================
# 4. Write Data to PostgreSQL
# ============================================================

def write_to_postgres(rows):

    connection = None
    cursor = None

    try:

        connection = psycopg2.connect(**POSTGRES_CONFIG)
        cursor = connection.cursor()

        for row in rows:

            cursor.execute(
                INSERT_QUERY,
                (
                    row.city,
                    row.latitude,
                    row.longitude,
                    row.timestamp_utc,
                    row.source,

                    row.temperature_2m,
                    row.apparent_temperature,
                    row.dew_point_2m,
                    row.relative_humidity_2m,
                    row.wind_speed_10m,
                    row.wind_direction_10m,
                    row.surface_pressure,
                    row.pressure_msl,
                    row.visibility,
                    row.uv_index,
                    row.precipitation,

                    row.pm2_5,
                    row.pm10,
                    row.nitrogen_dioxide,
                    row.ozone,
                    row.sulphur_dioxide,
                    row.carbon_monoxide,
                    row.us_aqi,
                    row.european_aqi,

                    row.weather_ingested_at_utc,
                    row.air_quality_ingested_at_utc
                )
            )

        connection.commit()

    except Exception as error:

        if connection:
            connection.rollback()

        raise error

    finally:

        if cursor:
            cursor.close()

        if connection:
            connection.close()


# ============================================================
# 5. Process Each Micro-batch
# ============================================================

def process_batch(batch_df, batch_id):

    print(f"Processing batch: {batch_id}")

    if batch_df.isEmpty():
        return

    # Parse Kafka JSON messages
    parsed_df = batch_df.select(
        from_json(
            col("value").cast("string"),
            message_schema
        ).alias("data")
    )

    records_df = parsed_df.select("data.*")

    # Keep only valid record types and required identifiers
    records_df = records_df.filter(
        col("city").isNotNull()
        & col("timestamp_utc").isNotNull()
        & col("record_type").isin("weather", "air_quality")
    )

    # Convert timestamps and extract metrics
    transformed_df = records_df.select(

        col("city"),
        col("latitude"),
        col("longitude"),

        to_timestamp(
            col("timestamp_utc")
        ).alias("timestamp_utc"),

        col("source"),

        col("metrics.temperature_2m").alias("temperature_2m"),
        col("metrics.apparent_temperature").alias("apparent_temperature"),
        col("metrics.dew_point_2m").alias("dew_point_2m"),
        col("metrics.relative_humidity_2m").alias("relative_humidity_2m"),
        col("metrics.wind_speed_10m").alias("wind_speed_10m"),
        col("metrics.wind_direction_10m").alias("wind_direction_10m"),
        col("metrics.surface_pressure").alias("surface_pressure"),
        col("metrics.pressure_msl").alias("pressure_msl"),
        col("metrics.visibility").alias("visibility"),
        col("metrics.uv_index").alias("uv_index"),
        col("metrics.precipitation").alias("precipitation"),

        col("metrics.pm2_5").alias("pm2_5"),
        col("metrics.pm10").alias("pm10"),
        col("metrics.nitrogen_dioxide").alias("nitrogen_dioxide"),
        col("metrics.ozone").alias("ozone"),
        col("metrics.sulphur_dioxide").alias("sulphur_dioxide"),
        col("metrics.carbon_monoxide").alias("carbon_monoxide"),
        col("metrics.us_aqi").alias("us_aqi"),
        col("metrics.european_aqi").alias("european_aqi"),

        when(
            col("record_type") == "weather",
            to_timestamp(col("ingested_at_utc"))
        ).otherwise(
            lit(None).cast("timestamp")
        ).alias("weather_ingested_at_utc"),

        when(
            col("record_type") == "air_quality",
            to_timestamp(col("ingested_at_utc"))
        ).otherwise(
            lit(None).cast("timestamp")
        ).alias("air_quality_ingested_at_utc")

    )

    # Drop records with invalid timestamps
    transformed_df = transformed_df.filter(
        col("timestamp_utc").isNotNull()
    )

    # Send records to PostgreSQL.
    # One partition avoids concurrent writes for the same city/hour.
    transformed_df.coalesce(1).foreachPartition(
        write_to_postgres
    )

    print(f"Batch {batch_id} completed.")


# ============================================================
# 6. Main Spark Streaming Application
# ============================================================

def main():

    spark = (
    SparkSession.builder
    .appName("EgyptEnvironmentalMonitor")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"
    )
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

    spark.sparkContext.setLogLevel("WARN")

    print("Starting Egypt Environmental Monitor Spark Streaming...")

    # Read messages from Kafka
    kafka_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )

    # Process incoming data in micro-batches
    query = (
        kafka_stream.writeStream
        .foreachBatch(process_batch)
        .option("checkpointLocation", CHECKPOINT_LOCATION)
        .trigger(processingTime="10 seconds")
        .start()
    )

    print("Spark Streaming is running.")

    query.awaitTermination()


# ============================================================
# 7. Application Entry Point
# ============================================================

if __name__ == "__main__":
    main()
