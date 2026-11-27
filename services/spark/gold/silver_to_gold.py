
import logging
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# ---------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------

LOOKBACK_HOURS = int(os.getenv("GOLD_LOOKBACK_HOURS", "48"))

SOURCE_TABLE = "scadaponics.silver.reservoir"
TARGET_TABLE = "scadaponics.gold.reservoir_metrics"

logger = logging.getLogger("scadaponics.gold")


# ---------------------------------------------------------------------
# Gold transformation
# ---------------------------------------------------------------------

def build_reservoir_metrics(spark):
    """
    Recalculate hourly reservoir metrics from the recent Silver data.
    """

    logger.info(
        "Reading reservoir observations from the last %s hours",
        LOOKBACK_HOURS,
    )

    source = (
        spark.table(SOURCE_TABLE)
        .where(
            F.col("event_timestamp")
            >= F.current_timestamp() - F.expr(
                f"INTERVAL {LOOKBACK_HOURS} HOURS"
            )
        )
    )

    hourly = (
        source
        .groupBy(
            "device_id",
            F.date_trunc("HOUR", "event_timestamp").alias("hour_start"),
        )
        .agg(
            F.avg("ph").alias("avg_ph"),
            F.min("ph").alias("min_ph"),
            F.max("ph").alias("max_ph"),

            F.avg("ec_ms_cm").alias("avg_ec"),
            F.min("ec_ms_cm").alias("min_ec"),
            F.max("ec_ms_cm").alias("max_ec"),

            F.avg("tds_ppm_derived").alias("avg_tds"),
            F.avg("water_temperature_c").alias(
                "avg_water_temperature"
            ),
            F.avg("dissolved_oxygen_mg_l").alias(
                "avg_dissolved_oxygen"
            ),
            F.avg("nutrient_availability_pct").alias(
                "avg_nutrient_availability"
            ),
            F.avg("volume_l").alias("avg_volume"),

            F.sum(
                F.when(F.col("low_water") == True, 1)
                .otherwise(0)
            ).cast("long").alias("low_water_count"),

            (
                F.sum(
                    F.when(F.col("low_water") == True, 1.0)
                    .otherwise(0.0)
                )
                * 100.0
                / F.count("*")
            ).alias("low_water_pct"),

            F.count("*").cast("long").alias("observation_count"),
        )
        .withColumn("window_start", F.col("hour_start"))
        .withColumn(
            "window_end",
            F.col("hour_start") + F.expr("INTERVAL 1 HOUR"),
        )
    )

    return hourly


# ---------------------------------------------------------------------
# Iceberg MERGE
# ---------------------------------------------------------------------

def merge_reservoir_metrics(spark, hourly):
    """
    Upsert hourly aggregates into the Gold Iceberg table.
    """

    hourly.createOrReplaceTempView("hourly_reservoir_metrics")

    logger.info("Merging hourly metrics into Gold")

    spark.sql(f"""
        MERGE INTO {TARGET_TABLE} AS target
        USING hourly_reservoir_metrics AS source

        ON target.device_id = source.device_id
        AND target.hour_start = source.hour_start

        WHEN MATCHED THEN UPDATE SET *

        WHEN NOT MATCHED THEN INSERT *
    """)

    logger.info("Gold reservoir metrics merge completed")


# ---------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------

def main():
    spark = (
        SparkSession.builder
        .appName("Scadaponics-Silver-to-Gold")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        logger.info("Starting Silver-to-Gold batch")

        hourly = build_reservoir_metrics(spark)

        if hourly.limit(1).count() == 0:
            logger.info("No recent reservoir observations found")
            return

        merge_reservoir_metrics(spark, hourly)

        logger.info("Silver-to-Gold batch completed successfully")

    finally:
        spark.stop()


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    main()
