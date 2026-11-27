
import os
import logging

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    get_json_object,
    from_json,
    explode,
)
from pyspark.sql.types import (
    ArrayType,
    StructType,
    StructField,
    StringType,
    DoubleType,
    IntegerType,
)


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)

logger = logging.getLogger("scadaponics.bronze-to-silver")

CHECKPOINT_PATH = os.getenv(
    "SILVER_CHECKPOINT_PATH",
    "/opt/scadaponics/checkpoints/silver",
)

# Earliest retained Bronze snapshot: 2026-11-26 14:51:12.432 UTC
STREAM_FROM_TIMESTAMP_MS = os.getenv(
    "STREAM_FROM_TIMESTAMP_MS",
    "1795704672432",
)

PLANT_SCHEMA = ArrayType(
    StructType([
        StructField("plant_id", StringType()),
        StructField("age_days", DoubleType()),
        StructField("height_cm", DoubleType()),
        StructField("leaf_count", IntegerType()),
        StructField("biomass_g", DoubleType()),
        StructField("health_pct", DoubleType()),
    ])
)


def json(path, data_type=None):
    expression = get_json_object(col("payload"), path)
    if data_type:
        expression = expression.cast(data_type)
    return expression.alias(path.split(".")[-1])


def common_columns():
    return [
        json("$.device_id").alias("device_id"),
        json("$.timestamp", "timestamp").alias("event_timestamp"),
        json("$.sequence", "bigint").alias("sequence"),
        json("$.schema_version", "int").alias("schema_version"),
    ]


def metadata_columns():
    return [
        json("$.topic").alias("topic"),
        json("$.received_at", "timestamp").alias("received_at"),
        json("$.processing.processed_at", "timestamp")
            .alias("processing_timestamp"),
        json("$.processing.processor").alias("processor"),
        json("$.processing.processor_version").alias("processor_version"),

        json("$.source.topic").alias("source_topic"),
        json("$.source.partition", "int").alias("source_partition"),
        json("$.source.offset", "bigint").alias("source_offset"),

        col("kafka_timestamp"),
        col("ingested_at"),
        col("kafka_topic"),
        col("kafka_partition"),
        col("kafka_offset"),
        col("kafka_key"),
    ]


def event_batch(batch, event_type):
    return batch.filter(
        get_json_object(col("payload"), "$.event_type") == event_type
    )


def merge_into(spark, dataframe, table, keys, view_name):
    # Original Kafka coordinates must exist for idempotent merging.
    invalid_keys = dataframe.filter(
        col("source_topic").isNull()
        | col("source_partition").isNull()
        | col("source_offset").isNull()
    )

    if invalid_keys.limit(1).count() > 0:
        raise ValueError(
            f"Missing source identity in records destined for {table}"
        )

    dataframe.createOrReplaceTempView(view_name)

    columns = dataframe.columns

    condition = " AND ".join(
        [f"t.`{key}` = s.`{key}`" for key in keys]
    )

    insert_columns = ", ".join(
        [f"`{name}`" for name in columns]
    )

    insert_values = ", ".join(
        [f"s.`{name}`" for name in columns]
    )

    statement = f"""
        MERGE INTO {table} t
        USING {view_name} s
        ON {condition}
        WHEN NOT MATCHED THEN
            INSERT ({insert_columns})
            VALUES ({insert_values})
    """

    spark.sql(statement)

    logger.info("Merged batch into %s", table)


def process_batch(batch, batch_id):
    if batch.isEmpty():
        logger.info("Batch %s is empty", batch_id)
        return

    logger.info("Processing Silver micro-batch %s", batch_id)

    metadata = metadata_columns()

    # 1. Sensors
    sensors = event_batch(batch, "sensors").select(
        *common_columns(),

        json("$.sensors.air_temperature_c", "double"),
        json("$.sensors.relative_humidity_pct", "double"),
        json("$.sensors.relative_light_pct", "double"),
        json("$.sensors.ph", "double"),
        json("$.sensors.tds_ppm", "double"),
        json("$.sensors.water_temperature_c", "double"),
        json("$.sensors.low_water", "boolean"),
        json("$.tds_conversion_factor", "double"),

        *metadata,
    )

    merge_into(
        batch.sparkSession,
        sensors,
        "scadaponics.silver.sensors",
        ["source_topic", "source_partition", "source_offset"],
        "batch_sensors",
    )

    # 2. Plants: one row per plant observation
    plants = (
        event_batch(batch, "plants")
        .withColumn(
            "plant",
            explode(
                from_json(
                    get_json_object(col("payload"), "$.plants"),
                    PLANT_SCHEMA,
                )
            ),
        )
        .select(
            *common_columns(),
            json("$.plant_count", "int").alias("plant_count"),

            col("plant.plant_id").alias("plant_id"),
            col("plant.age_days").alias("age_days"),
            col("plant.height_cm").alias("height_cm"),
            col("plant.leaf_count").alias("leaf_count"),
            col("plant.biomass_g").alias("biomass_g"),
            col("plant.health_pct").alias("health_pct"),

            *metadata,
        )
    )

    merge_into(
        batch.sparkSession,
        plants,
        "scadaponics.silver.plants",
        ["source_topic", "source_partition", "source_offset", "plant_id"],
        "batch_plants",
    )

    # 3. Reservoir
    reservoir = event_batch(batch, "reservoir").select(
        *common_columns(),

        json("$.reservoir.volume_l", "double"),
        json("$.reservoir.ph", "double"),
        json("$.reservoir.ec_ms_cm", "double"),
        json("$.reservoir.tds_ppm_derived", "double"),
        json("$.reservoir.water_temperature_c", "double"),
        json("$.reservoir.dissolved_oxygen_mg_l", "double"),
        json("$.reservoir.nutrient_availability_pct", "double"),
        json("$.reservoir.low_water", "boolean"),
        json("$.reservoir.low_water_threshold_l", "double"),

        *metadata,
    )

    merge_into(
        batch.sparkSession,
        reservoir,
        "scadaponics.silver.reservoir",
        ["source_topic", "source_partition", "source_offset"],
        "batch_reservoir",
    )

    # 4. Actuators
    actuators = event_batch(batch, "actuators").select(
        *common_columns(),

        json("$.actuators.grow_light"),
        json("$.actuators.aeration"),

        json("$.actuators.pumps.nutrient_a.active", "boolean").alias("nutrient_a_active"),
        json("$.actuators.pumps.nutrient_a.remaining_seconds", "double").alias("nutrient_a_remaining_seconds"),
        json("$.actuators.pumps.nutrient_a.flow_ml_min", "double").alias("nutrient_a_flow_ml_min"),

        json("$.actuators.pumps.nutrient_b.active", "boolean").alias("nutrient_b_active"),
        json("$.actuators.pumps.nutrient_b.remaining_seconds", "double").alias("nutrient_b_remaining_seconds"),
        json("$.actuators.pumps.nutrient_b.flow_ml_min", "double").alias("nutrient_b_flow_ml_min"),

        json("$.actuators.pumps.ph_up.active", "boolean").alias("ph_up_active"),
        json("$.actuators.pumps.ph_up.remaining_seconds", "double").alias("ph_up_remaining_seconds"),
        json("$.actuators.pumps.ph_up.flow_ml_min", "double").alias("ph_up_flow_ml_min"),

        json("$.actuators.pumps.ph_down.active", "boolean").alias("ph_down_active"),
        json("$.actuators.pumps.ph_down.remaining_seconds", "double").alias("ph_down_remaining_seconds"),
        json("$.actuators.pumps.ph_down.flow_ml_min", "double").alias("ph_down_flow_ml_min"),

        *metadata,
    )

    merge_into(
        batch.sparkSession,
        actuators,
        "scadaponics.silver.actuators",
        ["source_topic", "source_partition", "source_offset"],
        "batch_actuators",
    )

    # 5. Device
    device = event_batch(batch, "device").select(
        *common_columns(),

        json("$.status.mqtt_connected", "boolean"),
        json("$.status.uptime_seconds", "double"),
        json("$.status.simulated_time_hours", "double"),
        json("$.status.simulation_speed", "double"),
        json("$.status.low_water", "boolean"),
        json("$.status.aeration"),

        *metadata,
    )

    merge_into(
        batch.sparkSession,
        device,
        "scadaponics.silver.device",
        ["source_topic", "source_partition", "source_offset"],
        "batch_device",
    )

    logger.info("Completed Silver micro-batch %s", batch_id)


def main():
    spark = (
        SparkSession.builder
        .appName("Scadaponics-Bronze-to-Silver")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        logger.info("Initialising Bronze Iceberg streaming source")

        stream = (
            spark.readStream
            .format("iceberg")
            .option(
                "stream-from-timestamp",
                STREAM_FROM_TIMESTAMP_MS,
            )
            .load("scadaponics.bronze.telemetry_processed")
        )

        logger.info("Starting Silver processing pipeline")

        query = (
            stream.writeStream
            .foreachBatch(process_batch)
            .option("checkpointLocation", CHECKPOINT_PATH)
            .trigger(processingTime="30 seconds")
            .start()
        )

        query.awaitTermination()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
